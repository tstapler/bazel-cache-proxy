//! Process-wide cache statistics for CI logs: hit rates, bytes, flush and restore timings.
//!
//! Counters are plain atomics so recording costs a relaxed add. [`StatsSnapshot`] is the
//! stable, documented serialisation (`docs/reference/stats.md`); only ever add fields.

use crate::{
    backend::{FlushReport, StorageBackend},
    entry_kind::EntryKind,
    error::CacheError,
};
use async_trait::async_trait;
use pin_project_lite::pin_project;
use serde::Serialize;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Instant;
use tokio::io::{AsyncRead, ReadBuf};

/// Bumped only on a breaking change to [`StatsSnapshot`]'s fields.
pub const SCHEMA_VERSION: u32 = 1;

#[derive(Default)]
struct Pair {
    hit: AtomicU64,
    miss: AtomicU64,
}

impl Pair {
    fn record(&self, hit: bool) {
        let c = if hit { &self.hit } else { &self.miss };
        c.fetch_add(1, Relaxed);
    }
    fn snapshot(&self) -> HitMiss {
        let (hit, miss) = (self.hit.load(Relaxed), self.miss.load(Relaxed));
        HitMiss {
            hit,
            miss,
            hit_rate: (hit + miss > 0).then(|| hit as f64 / (hit + miss) as f64),
        }
    }
}

#[derive(Default)]
pub struct CacheStats {
    ac_get: Pair,
    cas_get: Pair,
    ac_contains: Pair,
    cas_contains: Pair,
    ac_puts: AtomicU64,
    cas_puts: AtomicU64,
    bytes_stored: AtomicU64,
    bytes_served: AtomicU64,
    errors: AtomicU64,
    flushes: AtomicU64,
    flush_failures: AtomicU64,
    flush_ms: AtomicU64,
    flush_packs_uploaded: AtomicU64,
    flush_blobs_uploaded: AtomicU64,
    flush_bytes_uploaded: AtomicU64,
    flush_partial: AtomicU64,
    dangling_ac_dropped: AtomicU64,
    blobs_quarantined: AtomicU64,
    compactions: AtomicU64,
    restore_ms: AtomicU64,
    restore_packs: AtomicU64,
    restore_packs_dropped: AtomicU64,
    restore_blobs: AtomicU64,
    restore_bytes: AtomicU64,
    restore_degraded: AtomicU64,
}

/// `hit_rate` is `null` until the first lookup so "no traffic" is not read as "0% hits".
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct HitMiss {
    pub hit: u64,
    pub miss: u64,
    pub hit_rate: Option<f64>,
}

#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct StatsSnapshot {
    pub schema: u32,
    /// Reads of a cache entry (HTTP GET, gRPC GetActionResult / BatchRead / ByteStream Read).
    pub ac_get: HitMiss,
    pub cas_get: HitMiss,
    /// Existence checks (HTTP HEAD, gRPC FindMissingBlobs). A hit means "already stored".
    pub ac_contains: HitMiss,
    pub cas_contains: HitMiss,
    pub ac_puts: u64,
    pub cas_puts: u64,
    pub bytes_stored: u64,
    pub bytes_served: u64,
    /// Backend errors (not misses).
    pub errors: u64,
    pub flushes: u64,
    pub flush_failures: u64,
    pub flush_ms: u64,
    pub flush_packs_uploaded: u64,
    pub flush_blobs_uploaded: u64,
    pub flush_bytes_uploaded: u64,
    /// Flushes that published only part of what was pending (see `FlushReport::partial`).
    pub flush_partial: u64,
    /// Action results hidden (once per entry version) because an output blob is not in the local store.
    pub dangling_ac_dropped: u64,
    /// Blobs taken out of publishing after repeated permanent upload failures of their own pack.
    pub blobs_quarantined: u64,
    /// Flushes that rewrote the whole cache instead of appending packs.
    pub compactions: u64,
    pub restore_ms: u64,
    pub restore_packs: u64,
    pub restore_packs_dropped: u64,
    pub restore_blobs: u64,
    pub restore_bytes: u64,
    /// Restores that had to discard or rebuild something.
    pub restore_degraded: u64,
}

/// What a GHA pack restore found; recorded once at startup.
#[derive(Debug, Clone, Copy, Default)]
pub struct RestoreOutcome {
    pub packs: u64,
    pub dropped: u64,
    pub blobs: u64,
    pub bytes: u64,
    pub degraded: bool,
    pub elapsed_ms: u64,
}

impl CacheStats {
    fn pair(&self, kind: EntryKind, contains: bool) -> &Pair {
        match (kind, contains) {
            (EntryKind::AC, false) => &self.ac_get,
            (EntryKind::CAS, false) => &self.cas_get,
            (EntryKind::AC, true) => &self.ac_contains,
            (EntryKind::CAS, true) => &self.cas_contains,
        }
    }

    /// An action result was withheld because an output blob is missing locally.
    pub fn record_dangling_ac_dropped(&self) {
        self.dangling_ac_dropped.fetch_add(1, Relaxed);
    }

    /// A blob was quarantined.
    pub fn record_blob_quarantined(&self) {
        self.blobs_quarantined.fetch_add(1, Relaxed);
    }

    pub fn record_restore(&self, r: RestoreOutcome) {
        self.restore_ms.fetch_add(r.elapsed_ms, Relaxed);
        self.restore_packs.fetch_add(r.packs, Relaxed);
        self.restore_packs_dropped.fetch_add(r.dropped, Relaxed);
        self.restore_blobs.fetch_add(r.blobs, Relaxed);
        self.restore_bytes.fetch_add(r.bytes, Relaxed);
        self.restore_degraded.fetch_add(r.degraded as u64, Relaxed);
    }

    fn record_flush(&self, elapsed_ms: u64, result: &Result<FlushReport, CacheError>) {
        self.flushes.fetch_add(1, Relaxed);
        self.flush_ms.fetch_add(elapsed_ms, Relaxed);
        match result {
            Ok(r) => {
                self.flush_packs_uploaded
                    .fetch_add(r.packs_uploaded, Relaxed);
                self.flush_blobs_uploaded
                    .fetch_add(r.blobs_uploaded, Relaxed);
                self.flush_bytes_uploaded
                    .fetch_add(r.bytes_uploaded, Relaxed);
                self.compactions.fetch_add(r.compacted as u64, Relaxed);
                self.flush_partial.fetch_add(r.partial as u64, Relaxed);
            }
            Err(_) => {
                self.flush_failures.fetch_add(1, Relaxed);
            }
        }
    }

    pub fn snapshot(&self) -> StatsSnapshot {
        StatsSnapshot {
            schema: SCHEMA_VERSION,
            ac_get: self.ac_get.snapshot(),
            cas_get: self.cas_get.snapshot(),
            ac_contains: self.ac_contains.snapshot(),
            cas_contains: self.cas_contains.snapshot(),
            ac_puts: self.ac_puts.load(Relaxed),
            cas_puts: self.cas_puts.load(Relaxed),
            bytes_stored: self.bytes_stored.load(Relaxed),
            bytes_served: self.bytes_served.load(Relaxed),
            errors: self.errors.load(Relaxed),
            flushes: self.flushes.load(Relaxed),
            flush_failures: self.flush_failures.load(Relaxed),
            flush_ms: self.flush_ms.load(Relaxed),
            flush_packs_uploaded: self.flush_packs_uploaded.load(Relaxed),
            flush_blobs_uploaded: self.flush_blobs_uploaded.load(Relaxed),
            flush_bytes_uploaded: self.flush_bytes_uploaded.load(Relaxed),
            flush_partial: self.flush_partial.load(Relaxed),
            dangling_ac_dropped: self.dangling_ac_dropped.load(Relaxed),
            blobs_quarantined: self.blobs_quarantined.load(Relaxed),
            compactions: self.compactions.load(Relaxed),
            restore_ms: self.restore_ms.load(Relaxed),
            restore_packs: self.restore_packs.load(Relaxed),
            restore_packs_dropped: self.restore_packs_dropped.load(Relaxed),
            restore_blobs: self.restore_blobs.load(Relaxed),
            restore_bytes: self.restore_bytes.load(Relaxed),
            restore_degraded: self.restore_degraded.load(Relaxed),
        }
    }

    /// One log line, `bazel-cache-proxy stats: <json>`; CI can grep the prefix and parse the rest.
    pub fn log_line(&self) -> String {
        let json = serde_json::to_string(&self.snapshot()).unwrap_or_default();
        format!("{LOG_PREFIX} {json}")
    }
}

/// Stable prefix of [`CacheStats::log_line`].
pub const LOG_PREFIX: &str = "bazel-cache-proxy stats:";

/// The process-wide counters shared by [`InstrumentedBackend`] and backends that restore state.
pub fn global() -> &'static CacheStats {
    static STATS: OnceLock<CacheStats> = OnceLock::new();
    STATS.get_or_init(CacheStats::default)
}

pin_project! {
    struct CountingReader {
        #[pin]
        inner: Box<dyn AsyncRead + Send + Unpin>,
        stats: &'static CacheStats,
    }
}

impl AsyncRead for CountingReader {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        let this = self.project();
        let before = buf.filled().len();
        let r = this.inner.poll_read(cx, buf);
        if let Poll::Ready(Ok(())) = &r {
            this.stats
                .bytes_served
                .fetch_add((buf.filled().len() - before) as u64, Relaxed);
        }
        r
    }
}

/// Wraps a backend and counts client-facing traffic into [`global`].
pub struct InstrumentedBackend {
    inner: Arc<dyn StorageBackend>,
    stats: &'static CacheStats,
}

impl InstrumentedBackend {
    pub fn new(inner: Arc<dyn StorageBackend>) -> Self {
        Self {
            inner,
            stats: global(),
        }
    }

    fn note<T>(&self, r: &Result<Option<T>, CacheError>, kind: EntryKind, contains: bool) {
        match r {
            Ok(v) => self.stats.pair(kind, contains).record(v.is_some()),
            Err(_) => {
                self.stats.errors.fetch_add(1, Relaxed);
            }
        }
    }
}

#[async_trait]
impl StorageBackend for InstrumentedBackend {
    async fn contains(
        &self,
        kind: EntryKind,
        hash: &str,
        size: i64,
    ) -> Result<Option<i64>, CacheError> {
        let r = self.inner.contains(kind, hash, size).await;
        self.note(&r, kind, true);
        r
    }

    async fn get(
        &self,
        kind: EntryKind,
        hash: &str,
        size: i64,
    ) -> Result<Option<Box<dyn AsyncRead + Send + Unpin>>, CacheError> {
        let r = self.inner.get(kind, hash, size).await;
        self.note(&r, kind, false);
        r.map(|o| {
            o.map(|inner| {
                Box::new(CountingReader {
                    inner,
                    stats: self.stats,
                }) as Box<dyn AsyncRead + Send + Unpin>
            })
        })
    }

    async fn put(
        &self,
        kind: EntryKind,
        hash: &str,
        logical_size: i64,
        data: Box<dyn AsyncRead + Send + Unpin>,
    ) -> Result<(), CacheError> {
        let r = self.inner.put(kind, hash, logical_size, data).await;
        match &r {
            Ok(()) => {
                let n = match kind {
                    EntryKind::AC => &self.stats.ac_puts,
                    EntryKind::CAS => &self.stats.cas_puts,
                };
                n.fetch_add(1, Relaxed);
                self.stats
                    .bytes_stored
                    .fetch_add(logical_size.max(0) as u64, Relaxed);
            }
            Err(_) => {
                self.stats.errors.fetch_add(1, Relaxed);
            }
        }
        r
    }

    async fn delete(&self, kind: EntryKind, hash: &str) -> Result<(), CacheError> {
        self.inner.delete(kind, hash).await
    }

    async fn flush(&self) -> Result<FlushReport, CacheError> {
        self.flush_by(None).await
    }

    async fn flush_by(
        &self,
        cutoff: Option<tokio::time::Instant>,
    ) -> Result<FlushReport, CacheError> {
        // A flush abandoned by the caller's timeout drops this future; count it as a failure.
        struct Abandoned<'a>(&'a CacheStats, Instant, bool);
        impl Drop for Abandoned<'_> {
            fn drop(&mut self) {
                if !self.2 {
                    let err = Err(CacheError::Internal("flush abandoned".into()));
                    self.0
                        .record_flush(self.1.elapsed().as_millis() as u64, &err);
                }
            }
        }
        let mut guard = Abandoned(self.stats, Instant::now(), false);
        let r = self.inner.flush_by(cutoff).await;
        guard.2 = true;
        self.stats
            .record_flush(guard.1.elapsed().as_millis() as u64, &r);
        r
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::testing::InMemoryBackend;
    use sha2::{Digest, Sha256};
    use tokio::io::AsyncReadExt;

    /// The global is shared by every test in the binary, so assert on deltas of a private
    /// instance's view via a wrapper pointing at a leaked local `CacheStats`.
    fn instrumented() -> (InstrumentedBackend, &'static CacheStats) {
        let stats: &'static CacheStats = Box::leak(Box::default());
        let b = InstrumentedBackend {
            inner: Arc::new(InMemoryBackend::new()),
            stats,
        };
        (b, stats)
    }

    #[tokio::test]
    async fn counts_hits_misses_bytes_and_puts() {
        let (b, stats) = instrumented();
        let data = b"hello stats".to_vec();
        let hash = format!("{:x}", Sha256::digest(&data));
        let n = data.len() as i64;

        assert!(b.get(EntryKind::CAS, &hash, n).await.unwrap().is_none());
        assert!(b
            .contains(EntryKind::CAS, &hash, n)
            .await
            .unwrap()
            .is_none());
        b.put(
            EntryKind::CAS,
            &hash,
            n,
            Box::new(std::io::Cursor::new(data)),
        )
        .await
        .unwrap();
        assert!(b
            .contains(EntryKind::CAS, &hash, n)
            .await
            .unwrap()
            .is_some());
        let mut r = b.get(EntryKind::CAS, &hash, n).await.unwrap().unwrap();
        let mut out = Vec::new();
        r.read_to_end(&mut out).await.unwrap();

        let s = stats.snapshot();
        assert_eq!((s.cas_get.hit, s.cas_get.miss), (1, 1));
        assert_eq!((s.cas_contains.hit, s.cas_contains.miss), (1, 1));
        assert_eq!(s.cas_get.hit_rate, Some(0.5));
        assert_eq!(s.ac_get.hit_rate, None);
        assert_eq!((s.cas_puts, s.ac_puts), (1, 0));
        assert_eq!((s.bytes_stored, s.bytes_served), (n as u64, n as u64));
        assert_eq!(s.schema, SCHEMA_VERSION);
    }

    #[tokio::test]
    async fn an_abandoned_flush_is_counted_as_a_failure() {
        struct Hang;
        #[async_trait]
        impl StorageBackend for Hang {
            async fn contains(
                &self,
                _: EntryKind,
                _: &str,
                _: i64,
            ) -> Result<Option<i64>, CacheError> {
                Ok(None)
            }
            async fn get(
                &self,
                _: EntryKind,
                _: &str,
                _: i64,
            ) -> Result<Option<Box<dyn AsyncRead + Send + Unpin>>, CacheError> {
                Ok(None)
            }
            async fn put(
                &self,
                _: EntryKind,
                _: &str,
                _: i64,
                _: Box<dyn AsyncRead + Send + Unpin>,
            ) -> Result<(), CacheError> {
                Ok(())
            }
            async fn delete(&self, _: EntryKind, _: &str) -> Result<(), CacheError> {
                Ok(())
            }
            async fn flush(&self) -> Result<FlushReport, CacheError> {
                std::future::pending().await
            }
        }
        let stats: &'static CacheStats = Box::leak(Box::default());
        let b = InstrumentedBackend {
            inner: Arc::new(Hang),
            stats,
        };
        let r = tokio::time::timeout(std::time::Duration::from_millis(20), b.flush()).await;
        assert!(r.is_err());
        let s = stats.snapshot();
        assert_eq!((s.flushes, s.flush_failures), (1, 1));
    }

    #[test]
    fn restore_and_flush_are_recorded() {
        let stats = CacheStats::default();
        stats.record_restore(RestoreOutcome {
            packs: 3,
            dropped: 1,
            blobs: 10,
            bytes: 99,
            degraded: true,
            elapsed_ms: 42,
        });
        stats.record_flush(
            7,
            &Ok(FlushReport {
                packs_uploaded: 2,
                blobs_uploaded: 5,
                bytes_uploaded: 50,
                compacted: true,
                ..Default::default()
            }),
        );
        stats.record_flush(3, &Err(CacheError::Internal("x".into())));
        let s = stats.snapshot();
        assert_eq!(
            (s.restore_packs, s.restore_packs_dropped, s.restore_degraded),
            (3, 1, 1)
        );
        assert_eq!((s.flushes, s.flush_failures, s.flush_ms), (2, 1, 10));
        assert_eq!((s.flush_packs_uploaded, s.compactions), (2, 1));
    }

    #[test]
    fn partial_flushes_and_dangling_action_results_are_counted() {
        let stats = CacheStats::default();
        stats.record_flush(
            1,
            &Ok(FlushReport {
                partial: true,
                ..Default::default()
            }),
        );
        stats.record_flush(1, &Ok(FlushReport::default()));
        stats.record_dangling_ac_dropped();
        stats.record_dangling_ac_dropped();
        let s = stats.snapshot();
        assert_eq!((s.flush_partial, s.dangling_ac_dropped), (1, 2));
        assert_eq!(s.flush_failures, 0, "a partial flush is not a failure");
    }

    /// Pins the documented field names: renaming one breaks CI consumers.
    #[test]
    fn snapshot_json_keys_are_stable() {
        let v: serde_json::Value =
            serde_json::from_str(&CacheStats::default().log_line()[LOG_PREFIX.len()..]).unwrap();
        let mut keys: Vec<_> = v.as_object().unwrap().keys().cloned().collect();
        keys.sort();
        assert_eq!(
            keys.join(","),
            "ac_contains,ac_get,ac_puts,blobs_quarantined,bytes_served,bytes_stored,cas_contains,cas_get,cas_puts,\
             compactions,dangling_ac_dropped,errors,flush_blobs_uploaded,flush_bytes_uploaded,\
             flush_failures,flush_ms,flush_packs_uploaded,flush_partial,flushes,restore_blobs,restore_bytes,restore_degraded,restore_ms,\
             restore_packs,restore_packs_dropped,schema"
        );
        assert!(v["ac_get"]["hit_rate"].is_null());
    }
}
