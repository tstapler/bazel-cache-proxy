//! Pack/manifest persistence of a local disk cache in the GitHub Actions cache.
//!
//! * pack     `{prefix}-pack-{run}-{n}`  — tar+zstd of `ac/<hash>` and `cas/<hash>` files
//! * manifest `{prefix}-manifest-{run}`  — JSON list of the packs that make up the cache
//!
//! GitHub entries are immutable, so each run publishes only its *new* blobs as extra packs
//! and a new manifest that lists old + new packs. When the pack list grows past
//! `max_packs` (or a listed pack was evicted) the whole local cache is rewritten as fresh
//! packs. The manifest is uploaded last, and only after every pack it lists was seen to exist,
//! so it never references a pack that failed to upload.
//!
//! Healing: packs the service evicted are dropped from the chain on restore (the next flush
//! republishes the manifest without them; surviving packs are kept, not rewritten). Concurrent
//! runs each start from the manifest they restored, so a flush first merges in any packs a
//! newer manifest lists that this run does not know about.

use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use async_trait::async_trait;
use bazel_cache_proxy_core::{
    backend::{FlushReport, StorageBackend},
    entry_kind::EntryKind,
    error::CacheError,
    proto::reapi::{ActionResult, Digest as CasDigest},
};
use bazel_cache_proxy_disk::DiskBackend;
use futures::{stream, StreamExt};
use prost::Message;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::Read;
use tokio::io::AsyncRead;
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::transport::{CacheTransport, SaveOutcome};

const MANIFEST_SCHEMA: u32 = 1;
const RESTORE_CONCURRENCY: usize = 4;

#[derive(Debug, Clone)]
pub struct PackConfig {
    /// Key prefix; include anything that should partition caches (OS, workflow, job).
    pub prefix: String,
    /// Local disk cache directory.
    pub root: PathBuf,
    pub max_local_bytes: u64,
    /// Uncompressed bytes per pack; each pack is held in memory while built and uploaded.
    pub max_pack_bytes: u64,
    /// Largest single blob that is persisted, as a pack of its own when it exceeds
    /// `max_pack_bytes`. 0 means `max_pack_bytes` (bigger blobs are never persisted).
    pub max_blob_bytes: u64,
    /// Rewrite everything into fresh packs once the manifest would list more than this.
    pub max_packs: usize,
    /// When false the cache is restored but never published (e.g. pull requests).
    pub upload: bool,
    /// Unique per workflow run attempt; becomes part of every key written.
    pub run_id: String,
}

impl PackConfig {
    fn validate(&self) -> Result<(), CacheError> {
        let bad_prefix = self.prefix.is_empty()
            || self.prefix.len() > 128
            || !self
                .prefix
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
        if bad_prefix {
            return Err(CacheError::Configuration(
                "prefix must be 1-128 characters of [A-Za-z0-9._-]".into(),
            ));
        }
        if self.max_packs == 0 || self.max_pack_bytes < (1 << 20) {
            return Err(CacheError::Configuration(
                "max_packs must be >= 1 and max_pack_bytes >= 1 MiB (packs are the unit of the \
                 200 uploads/minute budget)"
                    .into(),
            ));
        }
        Ok(())
    }

    /// The effective per-blob persistence limit.
    fn blob_limit(&self) -> u64 {
        self.max_blob_bytes.max(self.max_pack_bytes)
    }

    pub fn default_run_id() -> String {
        match (
            std::env::var("GITHUB_RUN_ID"),
            std::env::var("GITHUB_RUN_ATTEMPT"),
        ) {
            // The nonce keeps concurrent jobs of one run (matrix legs) from colliding on keys.
            (Ok(id), Ok(attempt)) if !id.is_empty() => {
                format!(
                    "{id}-{attempt}-{}",
                    &uuid::Uuid::new_v4().simple().to_string()[..8]
                )
            }
            _ => uuid::Uuid::new_v4().to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
struct PackRef {
    key: String,
    bytes: u64,
    blobs: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct Manifest {
    schema: u32,
    packs: Vec<PackRef>,
}

#[derive(Default)]
struct State {
    packs: Vec<PackRef>,
    new_blobs: HashSet<(EntryKind, String)>,
    /// The restored manifest listed packs that are gone or corrupt; they were dropped from
    /// `packs`, and the manifest must be republished even if nothing new was written.
    degraded: bool,
    /// An unpack failed part-way, so some local blobs belong to no pack: rewrite everything.
    force_compact: bool,
    /// Packs dropped on restore; a concurrent manifest must not resurrect them.
    dropped: HashSet<String>,
    /// The restore hit a transient error, so the chain may be longer than what was loaded.
    /// Publishing a manifest now would hide the packs we failed to see.
    restore_unsafe: bool,
    /// Distinguishes successive flushes of this process in key names.
    flush_seq: u64,
}

struct Restored {
    packs: Vec<PackRef>,
    /// Blobs unpacked from packs that were then dropped; they need a pack of their own.
    orphaned: Vec<(EntryKind, String)>,
    dropped: HashSet<String>,
    degraded: bool,
    force_compact: bool,
    transient_error: bool,
    blobs: u64,
    bytes: u64,
}

pub struct PackBackend {
    local: DiskBackend,
    transport: Arc<dyn CacheTransport>,
    cfg: PackConfig,
    state: Mutex<State>,
    /// Serialises flushes without holding `state` (which `put` needs) across network I/O.
    flush_lock: Mutex<()>,
}

impl PackBackend {
    /// Restores the newest manifest's packs into `cfg.root`, then opens the local cache.
    /// Restore failures degrade to a cold cache rather than failing the build.
    pub async fn open(
        cfg: PackConfig,
        transport: Arc<dyn CacheTransport>,
    ) -> Result<Self, CacheError> {
        cfg.validate()?;
        tokio::fs::create_dir_all(&cfg.root)
            .await
            .map_err(|e| CacheError::Io(e.to_string()))?;
        if cfg.max_local_bytes / cfg.max_pack_bytes.max(1) > cfg.max_packs as u64 {
            warn!(
                "max_local_bytes / max_pack_bytes exceeds max_packs: a full cache will be \
                 republished on every run; raise max_packs or max_pack_bytes"
            );
        }
        let started = std::time::Instant::now();
        let mut state = State::default();
        match Self::restore(&cfg, transport.as_ref()).await {
            Ok(Some(r)) => {
                info!(
                    packs = r.packs.len(),
                    blobs = r.blobs,
                    bytes = r.bytes,
                    degraded = r.degraded,
                    transient_error = r.transient_error,
                    elapsed_ms = started.elapsed().as_millis() as u64,
                    "restored cache packs"
                );
                state.packs = r.packs;
                state.new_blobs.extend(r.orphaned);
                state.degraded = r.degraded;
                state.force_compact = r.force_compact;
                state.dropped = r.dropped;
                state.restore_unsafe = r.transient_error;
            }
            Ok(None) => info!("no cache manifest found; starting cold"),
            Err(e) => {
                warn!("cache restore failed ({e}); serving cold and not publishing this run");
                state.restore_unsafe = true;
            }
        }
        let local = DiskBackend::new(cfg.root.clone(), cfg.max_local_bytes).await?;
        Ok(Self {
            local,
            transport,
            cfg,
            state: Mutex::new(state),
            flush_lock: Mutex::new(()),
        })
    }

    fn manifest_key(cfg: &PackConfig, seq: u64) -> String {
        format!("{}-manifest-{}-f{seq}", cfg.prefix, cfg.run_id)
    }

    async fn restore(
        cfg: &PackConfig,
        transport: &dyn CacheTransport,
    ) -> Result<Option<Restored>, CacheError> {
        let prefixes = [format!("{}-manifest-", cfg.prefix)];
        let Some(entry) = transport
            .restore(&Self::manifest_key(cfg, 0), &prefixes)
            .await?
        else {
            return Ok(None);
        };
        let manifest: Manifest = serde_json::from_slice(&entry.data).map_err(|e| {
            CacheError::Internal(format!("bad manifest {}: {e}", entry.matched_key))
        })?;
        if manifest.schema != MANIFEST_SCHEMA {
            return Err(CacheError::Internal(format!(
                "unsupported manifest schema {}",
                manifest.schema
            )));
        }
        let results: Vec<_> = stream::iter(manifest.packs.iter().cloned())
            .map(|pack| async move {
                let fetched = transport.restore(&pack.key, &[]).await;
                (pack, fetched)
            })
            // Ordered: packs are applied oldest first so a later AC rewrite wins.
            .buffered(RESTORE_CONCURRENCY)
            .collect()
            .await;

        let mut r = Restored {
            packs: Vec::new(),
            orphaned: Vec::new(),
            dropped: HashSet::new(),
            degraded: false,
            force_compact: false,
            transient_error: false,
            blobs: 0,
            bytes: 0,
        };
        for (pack, fetched) in results {
            match fetched {
                Ok(Some(e)) => {
                    let root = cfg.root.clone();
                    let n = tokio::task::spawn_blocking(move || unpack(&root, &e.data))
                        .await
                        .map_err(|e| CacheError::Internal(e.to_string()))?;
                    match n {
                        Ok(stats) => {
                            r.blobs += stats.written.len() as u64;
                            if stats.rejected > 0 {
                                warn!(pack = %pack.key, rejected = stats.rejected, "rejected invalid pack entries; dropping the pack");
                                r.degraded = true;
                                r.dropped.insert(pack.key.clone());
                                r.orphaned.extend(stats.written);
                            } else {
                                r.bytes += pack.bytes;
                                r.packs.push(pack);
                            }
                        }
                        Err(e) => {
                            warn!(pack = %pack.key, "unpack failed: {e}");
                            r.dropped.insert(pack.key.clone());
                            r.degraded = true;
                            r.force_compact = true;
                        }
                    }
                }
                Ok(None) => {
                    warn!(pack = %pack.key, "pack listed in manifest is gone (evicted?)");
                    r.dropped.insert(pack.key.clone());
                    r.degraded = true;
                }
                Err(e) => {
                    warn!(pack = %pack.key, "pack download failed: {e}");
                    r.transient_error = true;
                }
            }
        }
        Ok(Some(r))
    }

    fn list_local(root: &Path) -> Vec<(EntryKind, String)> {
        let mut out = Vec::new();
        for kind in [EntryKind::AC, EntryKind::CAS] {
            if let Ok(rd) = std::fs::read_dir(root.join(kind.path_segment())) {
                for e in rd.flatten() {
                    let name = e.file_name().to_string_lossy().into_owned();
                    if is_hash(&name) {
                        out.push((kind, name));
                    }
                }
            }
        }
        out.sort_by(|a, b| a.1.cmp(&b.1));
        out
    }
}

fn is_hash(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[derive(Default, Debug)]
struct UnpackStats {
    written: Vec<(EntryKind, String)>,
    rejected: u64,
}

/// Unpacks a pack into `root`. Only `ac/<hash>` and `cas/<hash>` regular files are accepted
/// (no path from the archive is ever joined verbatim) and CAS content must match its name.
fn unpack(root: &Path, data: &[u8]) -> std::io::Result<UnpackStats> {
    let decoder = zstd::stream::read::Decoder::new(data)?;
    let mut archive = tar::Archive::new(decoder);
    let mut stats = UnpackStats::default();
    for entry in archive.entries()? {
        let mut entry = entry?;
        let path = entry.path()?.to_string_lossy().into_owned();
        let parsed =
            path.split_once('/')
                .and_then(|(k, h)| match (k.parse::<EntryKind>(), is_hash(h)) {
                    (Ok(kind), true) if entry.header().entry_type().is_file() => {
                        Some((kind, h.to_string()))
                    }
                    _ => None,
                });
        let Some((kind, hash)) = parsed else {
            stats.rejected += 1;
            continue;
        };
        let mut content = Vec::new();
        entry.read_to_end(&mut content)?;
        if kind == EntryKind::CAS && format!("{:x}", Sha256::digest(&content)) != hash {
            stats.rejected += 1;
            continue;
        }
        let dir = root.join(kind.path_segment());
        std::fs::create_dir_all(&dir)?;
        let tmp = dir.join(format!("{hash}.tmp"));
        std::fs::write(&tmp, &content)?;
        std::fs::rename(&tmp, dir.join(&hash))?;
        stats.written.push((kind, hash));
    }
    Ok(stats)
}

/// Builds one pack from `blobs`; returns (bytes, number of blobs actually packed).
fn build_pack(root: &Path, blobs: &[(EntryKind, String)]) -> std::io::Result<(Vec<u8>, u64)> {
    let encoder = zstd::stream::write::Encoder::new(Vec::new(), 3)?;
    let mut builder = tar::Builder::new(encoder);
    let mut packed = 0;
    for (kind, hash) in blobs {
        let path = root.join(kind.path_segment()).join(hash);
        let Ok(content) = std::fs::read(&path) else {
            continue;
        }; // evicted since listing
        let mut header = tar::Header::new_gnu();
        header.set_size(content.len() as u64);
        header.set_mode(0o644);
        header.set_mtime(0);
        builder.append_data(&mut header, format!("{kind}/{hash}"), content.as_slice())?;
        packed += 1;
    }
    let bytes = builder.into_inner()?.finish()?;
    Ok((bytes, packed))
}

/// Splits `blobs` into packs of at most `max_pack` bytes. A blob bigger than that but within
/// `max_blob` gets a pack of its own; anything bigger is skipped (an unbounded pack that fails
/// to upload would block every later flush).
fn chunk_by_size(
    root: &Path,
    blobs: Vec<(EntryKind, String)>,
    max_pack: u64,
    max_blob: u64,
) -> Vec<Vec<(EntryKind, String)>> {
    let (mut chunks, mut cur, mut cur_bytes) = (Vec::new(), Vec::new(), 0u64);
    for b in blobs {
        let size = std::fs::metadata(root.join(b.0.path_segment()).join(&b.1))
            .map(|m| m.len())
            .unwrap_or(0);
        if size > max_blob {
            warn!(blob = %b.1, size, max_blob, "blob exceeds max_blob_bytes; it will not be persisted");
            continue;
        }
        if size > max_pack {
            if !cur.is_empty() {
                chunks.push(std::mem::take(&mut cur));
                cur_bytes = 0;
            }
            chunks.push(vec![b]);
            continue;
        }
        if !cur.is_empty() && cur_bytes + size > max_pack {
            chunks.push(std::mem::take(&mut cur));
            cur_bytes = 0;
        }
        cur_bytes += size;
        cur.push(b);
    }
    if !cur.is_empty() {
        chunks.push(cur);
    }
    chunks
}

/// Whether the local copy of CAS blob `d` will be present in a persisted pack.
fn cas_persistable(root: &Path, d: &Option<CasDigest>, max_blob: u64) -> bool {
    let Some(d) = d else { return true };
    if d.size_bytes == 0 {
        return true; // the empty blob is never stored
    }
    std::fs::metadata(root.join(EntryKind::CAS.path_segment()).join(&d.hash))
        .is_ok_and(|m| m.len() <= max_blob)
}

/// Drops AC entries whose outputs would not be persisted with them. Persisting such an entry
/// makes a later run hit the action cache, fail the output download and re-run the action.
fn drop_unservable_ac(
    root: &Path,
    blobs: Vec<(EntryKind, String)>,
    max_blob: u64,
) -> Vec<(EntryKind, String)> {
    let mut dropped = 0u64;
    let kept = blobs
        .into_iter()
        .filter(|(kind, hash)| {
            if *kind != EntryKind::AC {
                return true;
            }
            let Ok(bytes) = std::fs::read(root.join(kind.path_segment()).join(hash)) else {
                return false;
            };
            let Ok(r) = ActionResult::decode(bytes.as_slice()) else {
                return true; // not ours to judge
            };
            let ok = r
                .output_files
                .iter()
                .all(|f| cas_persistable(root, &f.digest, max_blob))
                && r.output_directories
                    .iter()
                    .all(|d| cas_persistable(root, &d.tree_digest, max_blob))
                && cas_persistable(root, &r.stdout_digest, max_blob)
                && cas_persistable(root, &r.stderr_digest, max_blob);
            if !ok {
                dropped += 1;
            }
            ok
        })
        .collect();
    if dropped > 0 {
        warn!(
            dropped,
            "not persisting action results whose outputs are missing or too large"
        );
    }
    kept
}

#[async_trait]
impl StorageBackend for PackBackend {
    async fn contains(
        &self,
        kind: EntryKind,
        hash: &str,
        size: i64,
    ) -> Result<Option<i64>, CacheError> {
        self.local.contains(kind, hash, size).await
    }

    async fn get(
        &self,
        kind: EntryKind,
        hash: &str,
        size: i64,
    ) -> Result<Option<Box<dyn AsyncRead + Send + Unpin>>, CacheError> {
        self.local.get(kind, hash, size).await
    }

    async fn put(
        &self,
        kind: EntryKind,
        hash: &str,
        logical_size: i64,
        data: Box<dyn AsyncRead + Send + Unpin>,
    ) -> Result<(), CacheError> {
        // An existing CAS blob is identical by construction; an AC entry may be rewritten.
        let existed =
            kind == EntryKind::CAS && self.local.contains(kind, hash, -1).await?.is_some();
        self.local.put(kind, hash, logical_size, data).await?;
        if !existed {
            self.state
                .lock()
                .await
                .new_blobs
                .insert((kind, hash.to_string()));
        }
        Ok(())
    }

    async fn delete(&self, kind: EntryKind, hash: &str) -> Result<(), CacheError> {
        self.local.delete(kind, hash).await
    }

    async fn flush(&self) -> Result<FlushReport, CacheError> {
        let skipped = |why: &str| {
            Ok(FlushReport {
                skipped_reason: Some(why.into()),
                ..Default::default()
            })
        };
        if !self.cfg.upload {
            return skipped("upload disabled");
        }
        let _flushing = self.flush_lock.lock().await;

        // Take the pending set so concurrent `put`s are never blocked by network I/O below.
        let (taken, packs, force_compact, dropped, seq) = {
            let mut st = self.state.lock().await;
            if st.restore_unsafe {
                warn!("not publishing: an earlier restore error means a new manifest could hide existing packs");
                return skipped("restore failed earlier; publishing would hide existing packs");
            }
            if st.new_blobs.is_empty() && !st.degraded && !st.force_compact {
                return skipped("no new blobs");
            }
            st.flush_seq += 1;
            (
                std::mem::take(&mut st.new_blobs),
                st.packs.clone(),
                st.force_compact,
                st.dropped.clone(),
                st.flush_seq,
            )
        };
        match self
            .publish(&taken, packs, force_compact, &dropped, seq)
            .await
        {
            Ok((report, keep)) => {
                let mut st = self.state.lock().await;
                st.packs = keep;
                st.degraded = false;
                st.force_compact = false;
                Ok(report)
            }
            Err(e) => {
                self.state.lock().await.new_blobs.extend(taken);
                Err(e)
            }
        }
    }
}

impl PackBackend {
    /// Packs listed by the newest manifest that `known` does not contain, verified to exist.
    /// A concurrent run published them after our restore; dropping them would orphan its work.
    async fn foreign_packs(
        &self,
        known: &[PackRef],
        dropped: &HashSet<String>,
    ) -> Result<Vec<PackRef>, CacheError> {
        let prefixes = [format!("{}-manifest-", self.cfg.prefix)];
        let Some(entry) = self
            .transport
            .restore(&Self::manifest_key(&self.cfg, 0), &prefixes)
            .await?
        else {
            return Ok(Vec::new());
        };
        let Ok(m) = serde_json::from_slice::<Manifest>(&entry.data) else {
            return Ok(Vec::new());
        };
        if m.schema != MANIFEST_SCHEMA {
            return Ok(Vec::new());
        }
        let mut out = Vec::new();
        for p in m.packs {
            if dropped.contains(&p.key) || known.iter().any(|k| k.key == p.key) {
                continue;
            }
            if self.transport.exists(&p.key).await? {
                out.push(p);
            } else {
                warn!(pack = %p.key, "pack listed by a newer manifest is gone; not merging it");
            }
        }
        if !out.is_empty() {
            info!(
                merged = out.len(),
                from = %entry.matched_key,
                "merging packs published by a concurrent run"
            );
        }
        Ok(out)
    }

    async fn publish(
        &self,
        taken: &HashSet<(EntryKind, String)>,
        packs: Vec<PackRef>,
        force_compact: bool,
        dropped: &HashSet<String>,
        seq: u64,
    ) -> Result<(FlushReport, Vec<PackRef>), CacheError> {
        let root = self.cfg.root.clone();
        let (max_pack, max_blob, max_packs) = (
            self.cfg.max_pack_bytes,
            self.cfg.blob_limit(),
            self.cfg.max_packs,
        );
        // Manifest order is application order on restore: packs published after our restore
        // are newer than the ones we restored.
        let foreign = self.foreign_packs(&packs, dropped).await?;
        let mut existing = packs;
        existing.extend(foreign.iter().cloned());
        let mut new: Vec<_> = taken.iter().cloned().collect();
        new.sort_by(|a, b| a.1.cmp(&b.1));
        let plan_root = root.clone();
        let n_existing = existing.len();
        let (chunks, compact) = tokio::task::spawn_blocking(move || {
            let new = drop_unservable_ac(&plan_root, new, max_blob);
            let new_chunks = chunk_by_size(&plan_root, new, max_pack, max_blob);
            if force_compact || n_existing + new_chunks.len() > max_packs {
                let all = drop_unservable_ac(&plan_root, Self::list_local(&plan_root), max_blob);
                (chunk_by_size(&plan_root, all, max_pack, max_blob), true)
            } else {
                (new_chunks, false)
            }
        })
        .await
        .map_err(|e| CacheError::Internal(e.to_string()))?;

        // Foreign packs were never unpacked here, so a rewrite from local files must keep them.
        let mut keep = if compact { foreign } else { existing };
        let mut report = FlushReport {
            compacted: compact,
            ..Default::default()
        };
        for (i, chunk) in chunks.into_iter().enumerate() {
            let key = format!("{}-pack-{}-f{seq}-{i}", self.cfg.prefix, self.cfg.run_id);
            let r = root.clone();
            let (bytes, blobs) = tokio::task::spawn_blocking(move || build_pack(&r, &chunk))
                .await
                .map_err(|e| CacheError::Internal(e.to_string()))?
                .map_err(|e| CacheError::Io(e.to_string()))?;
            if blobs == 0 {
                continue; // every blob was evicted locally since it was written
            }
            let len = bytes.len() as u64;
            // Keys are unique per process and flush; a collision would silently drop data.
            if self.transport.save(&key, bytes).await? == SaveOutcome::AlreadyExists {
                return Err(CacheError::Internal(format!(
                    "pack key {key} already exists"
                )));
            }
            // The manifest must never name a pack the service does not serve back.
            if !self.transport.exists(&key).await? {
                return Err(CacheError::BackendUnavailable(format!(
                    "pack {key} was saved but is not visible; not publishing a manifest for it"
                )));
            }
            report.packs_uploaded += 1;
            report.blobs_uploaded += blobs;
            report.bytes_uploaded += len;
            keep.push(PackRef {
                key,
                bytes: len,
                blobs,
            });
        }

        let manifest = Manifest {
            schema: MANIFEST_SCHEMA,
            packs: keep.clone(),
        };
        let body =
            serde_json::to_vec(&manifest).map_err(|e| CacheError::Internal(e.to_string()))?;
        let key = Self::manifest_key(&self.cfg, seq);
        if self.transport.save(&key, body).await? == SaveOutcome::AlreadyExists {
            return Err(CacheError::Internal(format!(
                "manifest key {key} already exists"
            )));
        }
        report.manifest_key = Some(key);
        Ok((report, keep))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex as StdMutex;

    use tempfile::TempDir;

    use super::*;
    use crate::transport::RestoredEntry;

    /// In-memory stand-in: immutable keys, newest-prefix-match restore.
    #[derive(Default)]
    struct FakeTransport {
        entries: StdMutex<Vec<(String, Vec<u8>)>>,
        fail_restore: bool,
        /// Fail restores of pack entries only (the manifest lookup succeeds).
        fail_pack_restore: bool,
        /// Delay restores of keys containing this text, to force out-of-order completion.
        slow_key: Option<&'static str>,
        /// Saves of keys containing this text report success but are silently lost.
        lose_saves: Option<&'static str>,
    }

    impl FakeTransport {
        fn count(&self) -> usize {
            self.entries.lock().unwrap().len()
        }
    }

    #[async_trait]
    impl CacheTransport for FakeTransport {
        async fn restore(
            &self,
            key: &str,
            prefixes: &[String],
        ) -> Result<Option<RestoredEntry>, CacheError> {
            if self.fail_restore || (self.fail_pack_restore && key.contains("-pack-")) {
                return Err(CacheError::BackendUnavailable("down".into()));
            }
            if self.slow_key.is_some_and(|s| key.contains(s)) {
                tokio::time::sleep(std::time::Duration::from_millis(80)).await;
            }
            let e = self.entries.lock().unwrap();
            let found = e.iter().find(|(k, _)| k == key).or_else(|| {
                prefixes
                    .iter()
                    .find_map(|p| e.iter().rev().find(|(k, _)| k.starts_with(p.as_str())))
            });
            Ok(found.map(|(k, d)| RestoredEntry {
                matched_key: k.clone(),
                data: d.clone(),
            }))
        }

        async fn save(&self, key: &str, data: Vec<u8>) -> Result<SaveOutcome, CacheError> {
            let mut e = self.entries.lock().unwrap();
            if e.iter().any(|(k, _)| k == key) {
                return Ok(SaveOutcome::AlreadyExists);
            }
            if self.lose_saves.is_some_and(|s| key.contains(s)) {
                return Ok(SaveOutcome::Saved);
            }
            e.push((key.to_string(), data));
            Ok(SaveOutcome::Saved)
        }
    }

    fn cfg(dir: &TempDir, run: &str) -> PackConfig {
        PackConfig {
            prefix: "t".into(),
            root: dir.path().to_path_buf(),
            max_local_bytes: 1 << 30,
            max_pack_bytes: 1 << 20,
            max_blob_bytes: 0,
            max_packs: 8,
            upload: true,
            run_id: run.into(),
        }
    }

    async fn put(b: &PackBackend, kind: EntryKind, data: &[u8]) -> String {
        let hash = match kind {
            EntryKind::CAS => format!("{:x}", Sha256::digest(data)),
            EntryKind::AC => format!("{:x}", Sha256::digest([b"ac:", data].concat())),
        };
        b.put(
            kind,
            &hash,
            data.len() as i64,
            Box::new(std::io::Cursor::new(data.to_vec())),
        )
        .await
        .unwrap();
        hash
    }

    async fn read(b: &PackBackend, kind: EntryKind, hash: &str) -> Option<Vec<u8>> {
        let mut r = b.get(kind, hash, -1).await.unwrap()?;
        let mut v = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut r, &mut v)
            .await
            .unwrap();
        Some(v)
    }

    #[tokio::test]
    async fn blobs_survive_across_runs_and_manifests_chain() {
        let t = Arc::new(FakeTransport::default());
        let (d1, d2, d3) = (
            TempDir::new().unwrap(),
            TempDir::new().unwrap(),
            TempDir::new().unwrap(),
        );

        let run1 = PackBackend::open(cfg(&d1, "1-1"), t.clone()).await.unwrap();
        let cas1 = put(&run1, EntryKind::CAS, b"first").await;
        let ac1 = put(&run1, EntryKind::AC, b"result-one").await;
        let report = run1.flush().await.unwrap();
        assert_eq!((report.packs_uploaded, report.blobs_uploaded), (1, 2));

        let run2 = PackBackend::open(cfg(&d2, "2-1"), t.clone()).await.unwrap();
        assert_eq!(read(&run2, EntryKind::CAS, &cas1).await.unwrap(), b"first");
        let cas2 = put(&run2, EntryKind::CAS, b"second").await;
        put(&run2, EntryKind::CAS, b"first").await; // already restored: must not be re-uploaded
        assert_eq!(run2.flush().await.unwrap().blobs_uploaded, 1);

        let run3 = PackBackend::open(cfg(&d3, "3-1"), t.clone()).await.unwrap();
        assert_eq!(read(&run3, EntryKind::CAS, &cas1).await.unwrap(), b"first");
        assert_eq!(read(&run3, EntryKind::CAS, &cas2).await.unwrap(), b"second");
        assert_eq!(
            read(&run3, EntryKind::AC, &ac1).await.unwrap(),
            b"result-one"
        );
    }

    #[tokio::test]
    async fn flush_without_new_blobs_uploads_nothing() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let r = b.flush().await.unwrap();
        assert_eq!(r.skipped_reason.as_deref(), Some("no new blobs"));
        assert_eq!(t.count(), 0);
    }

    #[tokio::test]
    async fn upload_disabled_never_saves() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        c.upload = false;
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        put(&b, EntryKind::CAS, b"x").await;
        b.flush().await.unwrap();
        assert_eq!(t.count(), 0);
    }

    #[tokio::test]
    async fn pack_list_is_compacted_past_max_packs() {
        let t = Arc::new(FakeTransport::default());
        let mut hashes = Vec::new();
        for run in 1..=4 {
            let d = TempDir::new().unwrap();
            let mut c = cfg(&d, &format!("{run}-1"));
            c.max_packs = 2;
            let b = PackBackend::open(c, t.clone()).await.unwrap();
            hashes.push(put(&b, EntryKind::CAS, format!("blob{run}").as_bytes()).await);
            b.flush().await.unwrap();
        }
        let d = TempDir::new().unwrap();
        let last = PackBackend::open(cfg(&d, "5-1"), t.clone()).await.unwrap();
        for (i, h) in hashes.iter().enumerate() {
            assert_eq!(
                read(&last, EntryKind::CAS, h).await.unwrap(),
                format!("blob{}", i + 1).as_bytes()
            );
        }
        assert!(last.state.lock().await.packs.len() <= 2);
    }

    #[tokio::test]
    async fn dropped_pack_is_pruned_from_the_manifest_and_the_next_flush_heals_the_chain() {
        let t = Arc::new(FakeTransport::default());
        let dirs: Vec<_> = (0..5).map(|_| TempDir::new().unwrap()).collect();
        let a = PackBackend::open(cfg(&dirs[0], "1-1"), t.clone())
            .await
            .unwrap();
        let h1 = put(&a, EntryKind::CAS, b"one").await;
        a.flush().await.unwrap();
        let b = PackBackend::open(cfg(&dirs[1], "2-1"), t.clone())
            .await
            .unwrap();
        let h2 = put(&b, EntryKind::CAS, b"two").await;
        b.flush().await.unwrap();

        t.entries
            .lock()
            .unwrap()
            .retain(|(k, _)| k != "t-pack-1-1-f1-0"); // the service evicts run 1's pack

        // Nothing new is written, yet the flush must still republish a manifest without it.
        let c = PackBackend::open(cfg(&dirs[2], "3-1"), t.clone())
            .await
            .unwrap();
        assert!(read(&c, EntryKind::CAS, &h1).await.is_none());
        assert!(read(&c, EntryKind::CAS, &h2).await.is_some());
        let r = c.flush().await.unwrap();
        assert!(!r.compacted, "healing must not rewrite surviving packs");
        assert_eq!((r.packs_uploaded, r.blobs_uploaded), (0, 0));
        assert!(r.manifest_key.is_some());

        // The next run restores a clean chain: no dead refs, so no republish needed.
        let d = PackBackend::open(cfg(&dirs[3], "4-1"), t.clone())
            .await
            .unwrap();
        assert!(!d.state.lock().await.degraded);
        assert_eq!(d.state.lock().await.packs.len(), 1);
        assert!(read(&d, EntryKind::CAS, &h2).await.is_some());
        assert_eq!(
            d.flush().await.unwrap().skipped_reason.as_deref(),
            Some("no new blobs")
        );
    }

    #[tokio::test]
    async fn concurrent_runs_merge_their_packs_instead_of_orphaning_each_other() {
        let t = Arc::new(FakeTransport::default());
        let dirs: Vec<_> = (0..3).map(|_| TempDir::new().unwrap()).collect();
        // Both runs restore the same (empty) state, then flush one after the other.
        let a = PackBackend::open(cfg(&dirs[0], "1-1"), t.clone())
            .await
            .unwrap();
        let b = PackBackend::open(cfg(&dirs[1], "2-1"), t.clone())
            .await
            .unwrap();
        let ha = put(&a, EntryKind::CAS, b"from a").await;
        let hb = put(&b, EntryKind::CAS, b"from b").await;
        a.flush().await.unwrap();
        b.flush().await.unwrap();

        let c = PackBackend::open(cfg(&dirs[2], "3-1"), t.clone())
            .await
            .unwrap();
        assert_eq!(read(&c, EntryKind::CAS, &ha).await.unwrap(), b"from a");
        assert_eq!(read(&c, EntryKind::CAS, &hb).await.unwrap(), b"from b");
    }

    #[tokio::test]
    async fn compaction_keeps_packs_merged_from_a_concurrent_run() {
        let t = Arc::new(FakeTransport::default());
        let dirs: Vec<_> = (0..3).map(|_| TempDir::new().unwrap()).collect();
        let mut c = cfg(&dirs[0], "1-1");
        c.max_packs = 1;
        let a = PackBackend::open(c, t.clone()).await.unwrap();
        let b = PackBackend::open(cfg(&dirs[1], "2-1"), t.clone())
            .await
            .unwrap();
        let ha = put(&a, EntryKind::CAS, b"from a").await;
        let hb = put(&b, EntryKind::CAS, b"from b").await;
        b.flush().await.unwrap();
        assert!(a.flush().await.unwrap().compacted);
        let c = PackBackend::open(cfg(&dirs[2], "3-1"), t.clone())
            .await
            .unwrap();
        assert!(read(&c, EntryKind::CAS, &ha).await.is_some());
        assert!(read(&c, EntryKind::CAS, &hb).await.is_some());
    }

    #[tokio::test]
    async fn a_pack_the_service_does_not_serve_back_never_reaches_a_manifest() {
        let t = Arc::new(FakeTransport {
            lose_saves: Some("-pack-"),
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        put(&b, EntryKind::CAS, b"x").await;
        assert!(b.flush().await.is_err());
        assert_eq!(t.count(), 0, "no manifest may be written");
        assert_eq!(
            b.state.lock().await.new_blobs.len(),
            1,
            "blob is retried later"
        );
    }

    #[tokio::test]
    async fn blob_above_pack_size_is_persisted_when_max_blob_bytes_allows_it() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        c.max_blob_bytes = 4 << 20;
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        let big: Vec<u8> = (0..(2u32 << 20))
            .map(|i| (i.wrapping_mul(2654435761) >> 24) as u8)
            .collect();
        let h = put(&b, EntryKind::CAS, &big).await;
        put(&b, EntryKind::CAS, b"small").await;
        assert_eq!(b.flush().await.unwrap().blobs_uploaded, 2);
        let d2 = TempDir::new().unwrap();
        let again = PackBackend::open(cfg(&d2, "2-1"), t).await.unwrap();
        assert_eq!(
            read(&again, EntryKind::CAS, &h).await.unwrap().len(),
            big.len()
        );
    }

    pub(crate) fn output_file(h: &str, n: i64) -> bazel_cache_proxy_core::proto::reapi::OutputFile {
        bazel_cache_proxy_core::proto::reapi::OutputFile {
            path: "o".into(),
            digest: Some(CasDigest {
                hash: h.into(),
                size_bytes: n,
            }),
        }
    }

    fn action_result(outputs: &[(&str, i64)]) -> Vec<u8> {
        ActionResult {
            output_files: outputs
                .iter()
                .map(|(h, n)| crate::pack::tests::output_file(h, *n))
                .collect(),
            ..Default::default()
        }
        .encode_to_vec()
    }

    #[tokio::test]
    async fn action_result_is_not_persisted_without_its_outputs() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        c.max_blob_bytes = 2 << 20; // blobs above 2 MiB are never persisted
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        let big: Vec<u8> = (0..(3u32 << 20))
            .map(|i| (i.wrapping_mul(2654435761) >> 24) as u8)
            .collect();
        let big_h = put(&b, EntryKind::CAS, &big).await;
        let small_h = put(&b, EntryKind::CAS, b"small output").await;
        let ac_big = put_raw(
            &b,
            EntryKind::AC,
            "a1",
            action_result(&[(&big_h, big.len() as i64)]),
        )
        .await;
        let ac_ok = put_raw(&b, EntryKind::AC, "a2", action_result(&[(&small_h, 12)])).await;
        let ac_missing = put_raw(
            &b,
            EntryKind::AC,
            "a3",
            action_result(&[(&"e".repeat(64), 5)]),
        )
        .await;
        b.flush().await.unwrap();

        let d2 = TempDir::new().unwrap();
        let again = PackBackend::open(cfg(&d2, "2-1"), t).await.unwrap();
        assert!(read(&again, EntryKind::AC, &ac_ok).await.is_some());
        assert!(read(&again, EntryKind::AC, &ac_big).await.is_none());
        assert!(read(&again, EntryKind::AC, &ac_missing).await.is_none());
    }

    async fn put_raw(b: &PackBackend, kind: EntryKind, seed: &str, data: Vec<u8>) -> String {
        let hash = format!("{:x}", Sha256::digest(seed.as_bytes()));
        b.put(
            kind,
            &hash,
            data.len() as i64,
            Box::new(std::io::Cursor::new(data)),
        )
        .await
        .unwrap();
        hash
    }

    #[tokio::test]
    async fn restore_failure_starts_cold() {
        let t = Arc::new(FakeTransport {
            fail_restore: true,
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        put(&b, EntryKind::CAS, b"x").await;
        assert!(b.flush().await.unwrap().skipped_reason.is_some());
        assert_eq!(t.count(), 0);
    }

    fn tar_zst(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut b = tar::Builder::new(zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap());
        for (name, data) in entries {
            let mut h = tar::Header::new_gnu();
            h.set_size(data.len() as u64);
            h.set_mode(0o644);
            b.append_data(&mut h, name, *data).unwrap();
        }
        b.into_inner().unwrap().finish().unwrap()
    }

    #[test]
    fn unpack_rejects_unexpected_names_and_poisoned_cas() {
        let dir = TempDir::new().unwrap();
        let good = format!("{:x}", Sha256::digest(b"ok"));
        let bad_name = "b".repeat(64);
        let pack = tar_zst(&[
            (&format!("cas/{good}"), b"ok"),
            (&format!("cas/{bad_name}"), b"does not hash to name"),
            ("etc/passwd", b"x"),
            ("cas/short", b"x"),
            (&format!("ac/{bad_name}"), b"action result"),
        ]);
        let stats = unpack(dir.path(), &pack).unwrap();
        assert_eq!((stats.written.len(), stats.rejected), (2, 3));
        assert!(dir.path().join("CAS").join(&good).exists());
        assert!(!dir.path().join("CAS").join(&bad_name).exists());
        assert!(dir.path().join("AC").join(&bad_name).exists());
        assert!(!dir.path().join("etc").exists());
    }

    #[tokio::test]
    async fn repeated_flush_in_one_process_keeps_every_blob() {
        let t = Arc::new(FakeTransport::default());
        let (d1, d2) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = PackBackend::open(cfg(&d1, "1-1"), t.clone()).await.unwrap();
        let h1 = put(&a, EntryKind::CAS, b"before-flush").await;
        a.flush().await.unwrap();
        let h2 = put(&a, EntryKind::CAS, b"after-flush").await;
        let r = a.flush().await.unwrap();
        assert_eq!(r.blobs_uploaded, 1);

        let b = PackBackend::open(cfg(&d2, "2-1"), t.clone()).await.unwrap();
        assert!(read(&b, EntryKind::CAS, &h1).await.is_some());
        assert!(read(&b, EntryKind::CAS, &h2).await.is_some());
    }

    #[tokio::test]
    async fn key_collision_is_an_error_not_silent_loss() {
        let t = Arc::new(FakeTransport::default());
        let (d1, d2) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = PackBackend::open(cfg(&d1, "same"), t.clone())
            .await
            .unwrap();
        let b = PackBackend::open(cfg(&d2, "same"), t.clone())
            .await
            .unwrap();
        put(&a, EntryKind::CAS, b"a").await;
        put(&b, EntryKind::CAS, b"b").await;
        a.flush().await.unwrap();
        assert!(b.flush().await.is_err());
        // The failed flush keeps its blobs pending for a retry.
        assert_eq!(b.state.lock().await.new_blobs.len(), 1);
    }

    #[tokio::test]
    async fn newer_ac_entry_wins_across_packs() {
        let t = Arc::new(FakeTransport::default());
        let key = "c".repeat(64);
        for (run, body) in [("1-1", "old"), ("2-1", "new")] {
            let d = TempDir::new().unwrap();
            let b = PackBackend::open(cfg(&d, run), t.clone()).await.unwrap();
            b.put(
                EntryKind::AC,
                &key,
                body.len() as i64,
                Box::new(std::io::Cursor::new(body.as_bytes().to_vec())),
            )
            .await
            .unwrap();
            b.flush().await.unwrap();
        }
        for _ in 0..5 {
            let d = TempDir::new().unwrap();
            let b = PackBackend::open(cfg(&d, "9-1"), t.clone()).await.unwrap();
            assert_eq!(read(&b, EntryKind::AC, &key).await.unwrap(), b"new");
        }
    }

    #[tokio::test]
    async fn failed_restore_never_publishes_a_chain_that_hides_old_packs() {
        let healthy = Arc::new(FakeTransport::default());
        let d0 = TempDir::new().unwrap();
        let seed = PackBackend::open(cfg(&d0, "1-1"), healthy.clone())
            .await
            .unwrap();
        put(&seed, EntryKind::CAS, b"precious").await;
        seed.flush().await.unwrap();

        let flaky = Arc::new(FakeTransport {
            entries: StdMutex::new(healthy.entries.lock().unwrap().clone()),
            fail_restore: true,
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "2-1"), flaky.clone())
            .await
            .unwrap();
        put(&b, EntryKind::CAS, b"new work").await;
        let r = b.flush().await.unwrap();
        assert!(r.skipped_reason.is_some());
        assert_eq!(flaky.count(), healthy.count(), "nothing may be published");
    }

    #[tokio::test]
    async fn packs_are_applied_in_manifest_order_even_when_downloads_finish_out_of_order() {
        let t = Arc::new(FakeTransport::default());
        let key = "d".repeat(64);
        for (run, body) in [("1-1", "v1"), ("2-1", "v2"), ("3-1", "v3")] {
            let d = TempDir::new().unwrap();
            let b = PackBackend::open(cfg(&d, run), t.clone()).await.unwrap();
            b.put(
                EntryKind::AC,
                &key,
                2,
                Box::new(std::io::Cursor::new(body.as_bytes().to_vec())),
            )
            .await
            .unwrap();
            b.flush().await.unwrap();
        }
        let slow = Arc::new(FakeTransport {
            entries: StdMutex::new(t.entries.lock().unwrap().clone()),
            slow_key: Some("-pack-1-1-"),
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "4-1"), slow).await.unwrap();
        assert_eq!(read(&b, EntryKind::AC, &key).await.unwrap(), b"v3");
    }

    #[tokio::test]
    async fn transient_pack_download_error_blocks_publishing() {
        let healthy = Arc::new(FakeTransport::default());
        let d0 = TempDir::new().unwrap();
        let seed = PackBackend::open(cfg(&d0, "1-1"), healthy.clone())
            .await
            .unwrap();
        put(&seed, EntryKind::CAS, b"precious").await;
        seed.flush().await.unwrap();

        let flaky = Arc::new(FakeTransport {
            entries: StdMutex::new(healthy.entries.lock().unwrap().clone()),
            fail_pack_restore: true,
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "2-1"), flaky.clone())
            .await
            .unwrap();
        put(&b, EntryKind::CAS, b"new work").await;
        assert!(b.flush().await.unwrap().skipped_reason.is_some());
        assert_eq!(flaky.count(), healthy.count());
    }

    #[tokio::test]
    async fn a_second_flush_after_healing_has_nothing_to_do() {
        let t = Arc::new(FakeTransport::default());
        let (d1, d2) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = PackBackend::open(cfg(&d1, "1-1"), t.clone()).await.unwrap();
        put(&a, EntryKind::CAS, b"one").await;
        a.flush().await.unwrap();
        t.entries
            .lock()
            .unwrap()
            .retain(|(k, _)| !k.contains("-pack-"));
        let b = PackBackend::open(cfg(&d2, "2-1"), t.clone()).await.unwrap();
        put(&b, EntryKind::CAS, b"two").await;
        let healed = b.flush().await.unwrap();
        assert!(!healed.compacted);
        assert_eq!(healed.blobs_uploaded, 1);
        let again = b.flush().await.unwrap();
        assert_eq!(again.skipped_reason.as_deref(), Some("no new blobs"));
    }

    #[tokio::test]
    async fn blobs_larger_than_max_pack_bytes_are_not_published_and_do_not_block_others() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        c.max_pack_bytes = 1 << 20;
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        // Random-looking data so the size check, not compression, is what is exercised.
        let big: Vec<u8> = (0..(2u32 << 20))
            .map(|i| (i.wrapping_mul(2654435761) >> 24) as u8)
            .collect();
        put(&b, EntryKind::CAS, &big).await;
        let small = put(&b, EntryKind::CAS, b"small").await;
        let r = b.flush().await.unwrap();
        assert_eq!(r.blobs_uploaded, 1);
        let d2 = TempDir::new().unwrap();
        let again = PackBackend::open(cfg(&d2, "2-1"), t).await.unwrap();
        assert!(read(&again, EntryKind::CAS, &small).await.is_some());
    }

    #[tokio::test]
    async fn invalid_config_is_rejected() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        for mutate in [
            (|c: &mut PackConfig| c.prefix = "a,b".into()) as fn(&mut PackConfig),
            |c| c.prefix = String::new(),
            |c| c.max_packs = 0,
            |c| c.max_pack_bytes = 0,
        ] {
            let mut c = cfg(&d, "1-1");
            mutate(&mut c);
            assert!(PackBackend::open(c, t.clone()).await.is_err());
        }
    }
}
