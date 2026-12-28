//! Pack/manifest persistence of a local disk cache in the GitHub Actions cache.
//!
//! * pack     `{prefix}-pack-{run}-{n}`  — tar+zstd of `ac/<hash>` and `cas/<hash>` files
//! * manifest `{prefix}-manifest-{run}`  — JSON list of the packs that make up the cache;
//!   ends in `-full` when it lists only packs of the flush that wrote it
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

use futures::stream::{FuturesOrdered, StreamExt};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::SystemTime;

use async_trait::async_trait;
use bazel_cache_proxy_core::{
    backend::{FlushReport, StorageBackend},
    entry_kind::EntryKind,
    error::CacheError,
    proto::reapi::{ActionResult, Digest as CasDigest},
};
use bazel_cache_proxy_disk::DiskBackend;
use prost::Message;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::Read;
use tokio::io::AsyncRead;
use tokio::sync::Mutex;
use tracing::{info, warn};

use crate::transport::{CacheTransport, RestoredEntry, SaveOutcome};

/// Packs compressed and uploaded at once (no more than the cores). Compression dominates a flush.
const UPLOAD_CONCURRENCY: usize = 4;
const MANIFEST_SCHEMA: u32 = 1;
/// Ends the key of a manifest that lists only packs uploaded by the flush that wrote it.
/// Pruners may delete a chain's earlier entries on the strength of it, so never add it on a guess.
const FULL_MANIFEST_SUFFIX: &str = "-full";
const RESTORE_CONCURRENCY: usize = 4;
/// Restore starts another download only while the packs in flight total at most this many
/// (compressed, as `PackRef::bytes`) bytes, bounding scratch disk; one pack is always allowed.
const RESTORE_WINDOW_BYTES: u64 = 1 << 30;
/// Packs are built into and uploaded from a temp file in blocks, and restored the same way, so
/// memory no longer scales with the blob; this bounds the temp disk and the upload time.
const MAX_BLOB_BYTES_CAP: u64 = 2 << 30;
/// Scratch directory under the cache root for packs being built or downloaded.
const TMP_DIR: &str = ".pack-tmp";
/// Waits before each visibility probe of a just-saved entry. The service can lag several
/// seconds between a finalized save and a lookup that finds it (stapler-squad run 51246328439
/// lost a pack to a ~1.85s window); each pass over a flush's packs is bounded by `Budget`.
const VISIBILITY_BACKOFF_MS: [u64; 7] = [0, 100, 250, 500, 1000, 2000, 4000];
/// Probes of packs already published (restored or base chain), as before: an evicted one is
/// simply gone, so it must not burn the long wait.
const EXISTING_PACK_BACKOFF_MS: [u64; 5] = [0, 100, 250, 500, 1000];
/// Total time one verification pass (all packs saved by one upload step) may spend waiting, so a
/// service that has lost entries cannot stall shutdown; the cutoff bounds it further.
const VISIBILITY_BUDGET: std::time::Duration = std::time::Duration::from_secs(15);
/// Tree blobs above this are not read to vet an action result; it is not persisted.
pub(crate) const TREE_READ_CAP: u64 = 64 << 20;
/// A deferred action result is retried this many flushes, then forgotten.
const MAX_DEFERRED_FLUSHES: u32 = 3;
/// Fresh-key attempts after the service reports a key as already existing.
const MAX_KEY_SUFFIXES: u32 = 2;
/// Extra manifest publications when a concurrent run's manifest hides ours.
const MAX_REPUBLISH: u32 = 3;
/// A flush stops uploading after this many packs in a row fail (the service is refusing us,
/// e.g. quota or rate limits) and publishes what already made it.
const MAX_CONSECUTIVE_PACK_FAILURES: u32 = 3;
/// A blob whose own single-blob pack fails this many uploads is no longer offered for publishing,
/// until `QUARANTINE_TTL` has passed.
const MAX_BLOB_FAILURES: u32 = 3;
const QUARANTINE_TTL: std::time::Duration = std::time::Duration::from_secs(600);
/// How long a verdict on an action result's outputs is reused (outputs rarely change in seconds).
const AC_VERDICT_TTL_MS: u64 = 5_000;
const AC_VERDICT_MAX_ENTRIES: usize = 8192;
/// The action-result pack is skipped when less than this is left before the hard cutoff.
/// With a hard cutoff, CAS uploads stop this long before it (at most a quarter of what is left).
const CUTOFF_RESERVE: std::time::Duration = std::time::Duration::from_secs(30);
const AC_PACK_MIN_REMAINING: std::time::Duration = std::time::Duration::from_secs(5);
/// Tree blobs above this are not read when deciding whether to serve an action result.
const SERVE_TREE_READ_CAP: u64 = 1 << 20;

#[derive(Debug, Clone)]
pub struct PackConfig {
    /// Key prefix; include anything that should partition caches (OS, workflow, job).
    pub prefix: String,
    /// Local disk cache directory.
    pub root: PathBuf,
    pub max_local_bytes: u64,
    /// How the local store (and a restore that overflows it) picks what to drop.
    pub eviction_policy: bazel_cache_proxy_disk::EvictionPolicy,
    /// Uncompressed bytes per pack (built into a temp file, uploaded in blocks).
    pub max_pack_bytes: u64,
    /// Largest single blob that is persisted, as a pack of its own when it exceeds
    /// `max_pack_bytes`. 0 means `max_pack_bytes` (bigger blobs are never persisted).
    pub max_blob_bytes: u64,
    /// Rewrite everything into fresh packs once the manifest would list more than this.
    pub max_packs: usize,
    /// When false the cache is restored but never published (e.g. pull requests).
    pub upload: bool,
    /// On a rewrite, leave out restored CAS blobs no action result reaches (see `sweep`).
    pub sweep_unreachable: bool,
    /// Longest one flush spends uploading packs; the rest stays pending for the next flush.
    /// Zero means no limit.
    pub flush_deadline: std::time::Duration,
    /// Unique per workflow run attempt; becomes part of every key written.
    pub run_id: String,
    /// zstd level for packs written from now on (1-22). Packs already published, at any level,
    /// are read as before.
    pub compression_level: i32,
    /// log2 of the zstd window (long-distance matching) for new packs; 0 keeps zstd's default
    /// for the level. At most [`MAX_WINDOW_LOG`], the largest window every release can read.
    pub compression_window_log: u32,
}

/// zstd decoders accept windows up to 2^27 bytes (128 MiB) unless told otherwise, so a pack
/// within that is readable by releases that do not know this setting.
pub const MAX_WINDOW_LOG: u32 = 27;
/// Level 3 (no long window) was the only setting before these were configurable. On a sample of
/// Go and Bazel outputs, 9 with a 2^27 window gives packs 17% smaller for about 3x the compress
/// time, and the same decompress time (see docs/reference/configuration.md).
pub const DEFAULT_COMPRESSION_LEVEL: i32 = 9;
pub const DEFAULT_COMPRESSION_WINDOW_LOG: u32 = MAX_WINDOW_LOG;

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
        if self.max_packs < 2 || self.max_pack_bytes < (1 << 20) {
            return Err(CacheError::Configuration(
                "max_packs must be >= 2 (one pack for blobs, one for action results) and max_pack_bytes >= 1 MiB (packs are the unit of the \
                 200 uploads/minute budget)"
                    .into(),
            ));
        }
        if !(1..=22).contains(&self.compression_level) {
            return Err(CacheError::Configuration(
                "compression_level must be 1..=22".into(),
            ));
        }
        if self.compression_window_log != 0
            && !(10..=MAX_WINDOW_LOG).contains(&self.compression_window_log)
        {
            return Err(CacheError::Configuration(format!(
                "compression_window_log must be 0 (default) or 10..={MAX_WINDOW_LOG}"
            )));
        }
        if self.max_blob_bytes > MAX_BLOB_BYTES_CAP {
            return Err(CacheError::Configuration(format!(
                "max_blob_bytes must be at most {MAX_BLOB_BYTES_CAP} (2 GiB)"
            )));
        }
        Ok(())
    }

    /// Blobs between `max_local_bytes` and `blob_limit()` are rejected with 413 on upload (the
    /// local store cannot hold them), so the larger limit never takes effect.
    fn blob_limit_warning(&self) -> Option<String> {
        (self.blob_limit() > self.max_local_bytes).then(|| {
            format!(
                "max_blob_bytes/max_pack_bytes allow blobs of {} bytes but max_local_bytes is {}: \
                 larger blobs are rejected with HTTP 413 and never persisted",
                self.blob_limit(),
                self.max_local_bytes
            )
        })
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
    /// Counts blobs added by clients.
    writes: u64,
    /// `writes` as of the last flush that left nothing a retry could publish. While it still
    /// matches, the flush at shutdown has nothing to do.
    settled_at: Option<u64>,
    /// What the running flush took from `new_blobs`; still here at the next one if it was
    /// cancelled.
    in_flight: HashSet<(EntryKind, String)>,
    /// Distinguishes successive flushes of this process in key names.
    flush_seq: u64,
    /// CAS hashes inside packs of the current chain; they stay servable if evicted locally.
    persisted: HashSet<String>,
    /// CAS blobs dropped at open because no action result reaches them; reported by the next flush.
    swept: u64,
    /// How many flushes in a row each action result has been held back.
    deferred_age: HashMap<(EntryKind, String), u32>,
    /// Consecutive failed uploads of a blob that had a pack to itself.
    blob_failures: HashMap<(EntryKind, String), u32>,
    quarantine_ttl: std::time::Duration,
    /// Blobs that failed `MAX_BLOB_FAILURES` solo uploads: served locally, never published.
    quarantined: HashMap<(EntryKind, String), std::time::Instant>,
}

impl State {
    /// Blobs currently kept out of publishing. Expired entries go back to the pending set. A
    /// blob already in the chain is never hidden from a rewrite, or the rewrite would drop it.
    fn quarantine_set(&mut self) -> HashSet<(EntryKind, String)> {
        let ttl = self.quarantine_ttl;
        let expired: Vec<_> = self
            .quarantined
            .iter()
            .filter(|(_, t)| t.elapsed() >= ttl)
            .map(|(b, _)| b.clone())
            .collect();
        for b in expired {
            self.quarantined.remove(&b);
            self.new_blobs.insert(b);
        }
        self.quarantined
            .keys()
            .filter(|b| !self.persisted.contains(&b.1))
            .cloned()
            .collect()
    }
}

struct Restored {
    packs: Vec<PackRef>,
    /// Blobs unpacked from packs that were then dropped; they need a pack of their own.
    orphaned: Vec<(EntryKind, String)>,
    dropped: HashSet<String>,
    degraded: bool,
    force_compact: bool,
    transient_error: bool,
    persisted: HashSet<String>,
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
    /// Recent verdicts on action results: hash -> (file mtime, when decided, dangling, counted).
    ac_verdicts: std::sync::Mutex<HashMap<String, AcVerdictEntry>>,
    ac_verdict_ttl_ms: std::sync::atomic::AtomicU64,
}

#[derive(Clone, Copy)]
struct AcVerdictEntry {
    mtime: std::time::SystemTime,
    decided: std::time::Instant,
    dangling: bool,
    counted: bool,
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
        // Leftovers of a crashed run.
        let _ = tokio::fs::remove_dir_all(cfg.root.join(TMP_DIR)).await;
        if cfg.max_local_bytes / cfg.max_pack_bytes.max(1) >= cfg.max_packs as u64 {
            warn!(
                "max_packs leaves no room above max_local_bytes / max_pack_bytes: a full cache \
                 will be republished on every run and may not fit; raise max_packs"
            );
        }
        if let Some(w) = cfg.blob_limit_warning() {
            warn!("{w}");
        }
        let started = std::time::Instant::now();
        let mut state = State {
            quarantine_ttl: QUARANTINE_TTL,
            ..State::default()
        };
        match Self::restore(&cfg, transport.clone()).await {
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
                bazel_cache_proxy_core::stats::global().record_restore(
                    bazel_cache_proxy_core::stats::RestoreOutcome {
                        packs: r.packs.len() as u64,
                        dropped: r.dropped.len() as u64,
                        blobs: r.blobs,
                        bytes: r.bytes,
                        degraded: r.degraded,
                        elapsed_ms: started.elapsed().as_millis() as u64,
                    },
                );
                state.packs = r.packs;
                state.new_blobs.extend(r.orphaned);
                state.degraded = r.degraded;
                state.force_compact = r.force_compact;
                state.dropped = r.dropped;
                state.restore_unsafe = r.transient_error;
                state.persisted = r.persisted;
            }
            Ok(None) => info!("no cache manifest found; starting cold"),
            Err(e) => {
                warn!("cache restore failed ({e}); serving cold and not publishing this run");
                state.restore_unsafe = true;
            }
        }
        // The packs were unpacked beside the LRU, so the store may exceed its limit; shrink it by
        // whole actions rather than let eviction pick blobs one at a time.
        {
            let (root, max, policy) = (cfg.root.clone(), cfg.max_local_bytes, cfg.eviction_policy);
            let protect: HashSet<String> = state.new_blobs.iter().map(|b| b.1.clone()).collect();
            tokio::task::spawn_blocking(move || {
                crate::trim::trim_to_budget(&root, max, &protect, policy)
            })
            .await
            .map_err(|e| CacheError::Internal(e.to_string()))?;
        }
        if cfg.sweep_unreachable && cfg.upload && !state.restore_unsafe && !state.degraded {
            let root = cfg.root.clone();
            let swept = tokio::task::spawn_blocking(move || crate::sweep::sweep(&root))
                .await
                .map_err(|e| CacheError::Internal(e.to_string()))?;
            state.persisted.retain(|h| !swept.contains(h));
            state.swept = swept.len() as u64;
        }
        let local =
            DiskBackend::with_policy(cfg.root.clone(), cfg.max_local_bytes, cfg.eviction_policy)
                .await?;
        Ok(Self {
            local,
            transport,
            cfg,
            state: Mutex::new(state),
            flush_lock: Mutex::new(()),
            ac_verdicts: Default::default(),
            // Tests assert on fresh verdicts; the cache has its own test.
            ac_verdict_ttl_ms: std::sync::atomic::AtomicU64::new(if cfg!(test) {
                0
            } else {
                AC_VERDICT_TTL_MS
            }),
        })
    }

    /// `attempt` is 0 for the first manifest of a flush; republications get a suffix.
    fn manifest_key(cfg: &PackConfig, seq: u64, attempt: u32) -> String {
        match attempt {
            0 => format!("{}-manifest-{}-f{seq}", cfg.prefix, cfg.run_id),
            n => format!("{}-manifest-{}-f{seq}r{n}", cfg.prefix, cfg.run_id),
        }
    }

    async fn restore(
        cfg: &PackConfig,
        transport: Arc<dyn CacheTransport>,
    ) -> Result<Option<Restored>, CacheError> {
        let prefixes = [format!("{}-manifest-", cfg.prefix)];
        let Some(entry) = transport
            .restore(&Self::manifest_key(cfg, 0, 0), &prefixes)
            .await?
        else {
            return Ok(None);
        };
        let manifest = match classify_manifest(entry) {
            Newest::Valid(_, m) => m,
            Newest::Corrupt(key) => {
                warn!(manifest = %key, "newest manifest is unreadable; starting cold and republishing a fresh one");
                return Ok(Some(Restored {
                    packs: Vec::new(),
                    orphaned: Vec::new(),
                    dropped: HashSet::new(),
                    degraded: true,
                    force_compact: true,
                    transient_error: false,
                    persisted: HashSet::new(),
                    blobs: 0,
                    bytes: 0,
                }));
            }
            Newest::Unsupported(key, schema) => {
                return Err(CacheError::Internal(format!(
                    "unsupported manifest schema {schema} in {key}"
                )))
            }
            Newest::Absent => return Ok(None),
        };
        let mut r = Restored {
            packs: Vec::new(),
            orphaned: Vec::new(),
            dropped: HashSet::new(),
            degraded: false,
            force_compact: false,
            transient_error: false,
            persisted: HashSet::new(),
            blobs: 0,
            bytes: 0,
        };
        // Downloads run in spawned tasks ahead of the unpacker, which applies packs in manifest
        // order (oldest first, so a later AC rewrite wins). The window is bounded by count and
        // by pack size so scratch disk stays small; nothing is held in memory.
        let mut unpacked = 0u64;
        let mut todo = manifest.packs.iter().cloned().peekable();
        let mut pending: VecDeque<(PackRef, AbortOnDrop<FetchResult>)> = VecDeque::new();
        loop {
            Self::fill_fetch_window(&mut pending, &mut todo, &transport, &cfg.root);
            let Some((pack, mut handle)) = pending.pop_front() else {
                break;
            };
            // Refill before unpacking so the network works while the disk does.
            Self::fill_fetch_window(&mut pending, &mut todo, &transport, &cfg.root);
            let fetched = match (&mut handle.0).await {
                Ok(f) => f,
                Err(e) => Err(CacheError::Internal(e.to_string())),
            };
            match fetched {
                Ok(Some(tmp)) => {
                    let root = cfg.root.clone();
                    let stamp = legacy_stamp(unpacked);
                    unpacked += 1;
                    let n =
                        tokio::task::spawn_blocking(move || unpack_file(&root, tmp.path(), stamp))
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
                                r.persisted.extend(
                                    stats
                                        .written
                                        .iter()
                                        .filter(|(k, _)| *k == EntryKind::CAS)
                                        .map(|(_, h)| h.clone()),
                                );
                                r.bytes += pack.bytes;
                                r.packs.push(pack);
                            }
                        }
                        Err(UnpackError::Corrupt(e)) => {
                            warn!(pack = %pack.key, "unpack failed: {e}");
                            r.dropped.insert(pack.key.clone());
                            r.degraded = true;
                            r.force_compact = true;
                        }
                        Err(e @ UnpackError::Local(_)) => {
                            // Not the pack's fault: keep it listed and block publishing, as for
                            // a failed download.
                            warn!(pack = %pack.key, "unpack hit a local error, keeping the pack: {e}");
                            r.transient_error = true;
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

    fn fill_fetch_window(
        pending: &mut VecDeque<(PackRef, AbortOnDrop<FetchResult>)>,
        todo: &mut std::iter::Peekable<impl Iterator<Item = PackRef>>,
        transport: &Arc<dyn CacheTransport>,
        root: &Path,
    ) {
        while pending.len() < RESTORE_CONCURRENCY {
            let queued: u64 = pending.iter().map(|(p, _)| p.bytes).sum();
            match todo.peek() {
                Some(next) if pending.is_empty() || queued + next.bytes <= RESTORE_WINDOW_BYTES => {
                }
                _ => return,
            }
            let Some(pack) = todo.next() else { return };
            let (t, root, key) = (transport.clone(), root.to_path_buf(), pack.key.clone());
            let handle = tokio::spawn(async move { fetch_pack(t.as_ref(), &root, &key).await });
            pending.push_back((pack, AbortOnDrop(handle)));
        }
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

/// The newest manifest as found.
enum Newest {
    Absent,
    Valid(String, Manifest),
    /// Not parseable: nothing can be learned from it, and it must not block publishing.
    Corrupt(String),
    /// Parseable but written by a schema this build does not know: its packs are unknown, so
    /// publishing over it could hide them.
    Unsupported(String, u32),
}

fn classify_manifest(entry: RestoredEntry) -> Newest {
    #[derive(Deserialize)]
    struct Probe {
        schema: u32,
    }
    let key = entry.matched_key;
    match serde_json::from_slice::<Probe>(&entry.data) {
        Err(_) => Newest::Corrupt(key),
        Ok(p) if p.schema != MANIFEST_SCHEMA => Newest::Unsupported(key, p.schema),
        Ok(_) => match serde_json::from_slice::<Manifest>(&entry.data) {
            Ok(m) => Newest::Valid(key, m),
            Err(_) => Newest::Corrupt(key),
        },
    }
}

pub(crate) fn is_hash(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[derive(Default, Debug)]
struct UnpackStats {
    written: Vec<(EntryKind, String)>,
    rejected: u64,
}

/// Why an unpack stopped. Only `Corrupt` says anything about the pack itself; a `Local` failure
/// (disk full, permissions, descriptors) must never get a good pack dropped from the chain.
#[derive(Debug)]
enum UnpackError {
    Corrupt(std::io::Error),
    Local(std::io::Error),
}

impl std::fmt::Display for UnpackError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            UnpackError::Corrupt(e) => write!(f, "corrupt pack: {e}"),
            UnpackError::Local(e) => write!(f, "local I/O error: {e}"),
        }
    }
}

/// Unpacks a pack into `root`. Only `ac/<hash>` and `cas/<hash>` regular files are accepted
/// (no path from the archive is ever joined verbatim), CAS content must match its name, an AC
/// entry must decode as an `ActionResult`, and no entry may exceed its size cap.
fn unpack_file(
    root: &Path,
    file: &Path,
    undated_at: SystemTime,
) -> Result<UnpackStats, UnpackError> {
    unpack_file_skipping(root, file, &HashSet::new(), undated_at)
}

/// The date for entries of the `n`th pack applied when it predates recorded mtimes: near the
/// epoch so they rank older than every dated entry, later packs of one restore or absorb newer.
fn legacy_stamp(n: u64) -> SystemTime {
    std::time::UNIX_EPOCH + std::time::Duration::from_secs(1 + n)
}

fn unpack_file_skipping(
    root: &Path,
    file: &Path,
    keep_local_ac: &HashSet<String>,
    undated_at: SystemTime,
) -> Result<UnpackStats, UnpackError> {
    let f = std::fs::File::open(file).map_err(UnpackError::Local)?;
    let data = std::io::BufReader::new(f);
    unpack_skipping(root, data, keep_local_ac, undated_at)
}

/// Like [`unpack_file`], but leaves local `ac/<hash>` files named in `keep_local_ac` untouched
/// (a value written by this run is newer than the one in a concurrently published pack).
fn unpack_skipping<R: Read>(
    root: &Path,
    data: R,
    keep_local_ac: &HashSet<String>,
    undated_at: SystemTime,
) -> Result<UnpackStats, UnpackError> {
    let mut staged: Vec<(PathBuf, PathBuf)> = Vec::new();
    // Staged under the scratch dir (swept on open) with one file per entry, so a repeated
    // entry name or an early error leaves nothing among the cache's own files.
    let stage = root
        .join(TMP_DIR)
        .join(format!("u-{}", uuid::Uuid::new_v4().simple()));
    std::fs::create_dir_all(&stage).map_err(UnpackError::Local)?;
    let result = unpack_staged(root, &stage, data, keep_local_ac, undated_at, &mut staged);
    // Entries become visible only once the whole stream (checksum included) verified.
    let result = result.and_then(|stats| {
        for (tmp, dest) in &staged {
            std::fs::rename(tmp, dest).map_err(UnpackError::Local)?;
        }
        Ok(stats)
    });
    let _ = std::fs::remove_dir_all(&stage);
    result
}

fn unpack_staged<R: Read>(
    root: &Path,
    stage: &Path,
    data: R,
    keep_local_ac: &HashSet<String>,
    undated_at: SystemTime,
    staged: &mut Vec<(PathBuf, PathBuf)>,
) -> Result<UnpackStats, UnpackError> {
    use UnpackError::{Corrupt, Local};
    let decoder = zstd::stream::read::Decoder::new(data).map_err(Corrupt)?;
    let mut archive = tar::Archive::new(decoder);
    let mut stats = UnpackStats::default();
    for entry in archive.entries().map_err(Corrupt)? {
        let mut entry = entry.map_err(Corrupt)?;
        let path = entry
            .path()
            .map_err(Corrupt)?
            .to_string_lossy()
            .into_owned();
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
        if kind == EntryKind::AC && keep_local_ac.contains(&hash) {
            continue;
        }
        let cap = if kind == EntryKind::AC {
            TREE_READ_CAP
        } else {
            MAX_BLOB_BYTES_CAP
        };
        if entry.size() > cap {
            stats.rejected += 1;
            continue;
        }
        let dir = root.join(kind.path_segment());
        std::fs::create_dir_all(&dir).map_err(Local)?;
        let tmp = stage.join(staged.len().to_string());
        // Streamed through a fixed buffer: an entry can be a gigabyte.
        let digest = match copy_hashed(&mut entry, &tmp) {
            Ok(d) => d,
            Err(e) => {
                let _ = std::fs::remove_file(&tmp);
                return Err(e);
            }
        };
        let valid = match kind {
            EntryKind::CAS => format!("{digest:x}") == hash,
            // Capped above, so reading it back is bounded.
            EntryKind::AC => std::fs::read(&tmp)
                .map(|b| ActionResult::decode(b.as_slice()).is_ok())
                .map_err(Local)?,
        };
        if !valid {
            let _ = std::fs::remove_file(&tmp);
            stats.rejected += 1;
            continue;
        }
        let secs = entry.header().mtime().map_err(Corrupt)?;
        // 0 is what older writers stored; a value `SystemTime` cannot hold is ignored too.
        let age = std::time::UNIX_EPOCH.checked_add(std::time::Duration::from_secs(secs));
        let dest = dir.join(&hash);
        let at = match age.filter(|_| secs != 0) {
            // Clamped so a writer with a fast clock cannot outrank later work.
            Some(at) => at.min(SystemTime::now()),
            // No recorded age: a local copy's date is better evidence than the stand-in,
            // unless that date is itself an earlier stand-in.
            None => std::fs::metadata(&dest)
                .and_then(|m| m.modified())
                .map_or(undated_at, |local| local.max(undated_at)),
        };
        std::fs::File::options()
            .write(true)
            .open(&tmp)
            .and_then(|f| f.set_modified(at))
            .map_err(Local)?;
        staged.push((tmp, dest));
        stats.written.push((kind, hash));
    }
    // tar stops at its end marker; the zstd checksum sits after it and is verified only when
    // the frame is read to its end.
    std::io::copy(&mut archive.into_inner(), &mut std::io::sink()).map_err(Corrupt)?;
    Ok(stats)
}

/// Copies `src` to `dest` through a fixed buffer, returning the SHA-256 of what was copied. A
/// read failure is the archive's fault, a write failure is the local disk's.
fn copy_hashed(
    src: &mut impl Read,
    dest: &Path,
) -> Result<sha2::digest::Output<Sha256>, UnpackError> {
    use std::io::Write;
    let mut out = std::io::BufWriter::new(std::fs::File::create(dest).map_err(UnpackError::Local)?);
    let (mut hasher, mut buf) = (Sha256::new(), vec![0u8; 64 << 10]);
    loop {
        let n = src.read(&mut buf).map_err(UnpackError::Corrupt)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        out.write_all(&buf[..n]).map_err(UnpackError::Local)?;
    }
    out.flush().map_err(UnpackError::Local)?;
    Ok(hasher.finalize())
}

enum Payload<'a> {
    File(&'a Path),
    Bytes(&'a [u8]),
}

type FetchResult = Result<Option<TempFile>, CacheError>;

/// Aborts the task when dropped, so an abandoned restore stops downloading; the task's scratch
/// file is removed by its own drop.
struct AbortOnDrop<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// A scratch file under the cache root that is removed when dropped.
struct TempFile(PathBuf);

impl TempFile {
    fn new(root: &Path) -> std::io::Result<Self> {
        let dir = root.join(TMP_DIR);
        std::fs::create_dir_all(&dir)?;
        Ok(Self(
            dir.join(format!("{}.tmp", uuid::Uuid::new_v4().simple())),
        ))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Downloads pack `key` into a scratch file; `None` when the service no longer has it.
async fn fetch_pack(
    transport: &dyn CacheTransport,
    root: &Path,
    key: &str,
) -> Result<Option<TempFile>, CacheError> {
    let tmp = TempFile::new(root).map_err(|e| CacheError::Io(e.to_string()))?;
    Ok(transport
        .restore_to_file(key, &[], tmp.path())
        .await?
        .map(|_| tmp))
}

/// Builds one pack from `blobs` into the file `out`, streaming each blob through tar and zstd so
/// memory stays constant; returns (compressed bytes, number of blobs actually packed).
fn build_pack(
    root: &Path,
    blobs: &[(EntryKind, String)],
    out: &Path,
    compression: (i32, u32),
) -> std::io::Result<(u64, u64)> {
    use std::io::Write;
    let sink = std::io::BufWriter::new(std::fs::File::create(out)?);
    let mut encoder = zstd::stream::write::Encoder::new(sink, compression.0)?;
    if compression.1 != 0 {
        encoder.long_distance_matching(true)?;
        encoder.window_log(compression.1)?;
    }
    // Detects a bit flip anywhere in the compressed stream; the decoder verifies it.
    encoder.include_checksum(true)?;
    let mut builder = tar::Builder::new(encoder);
    let mut packed = 0;
    for (kind, hash) in blobs {
        let path = root.join(kind.path_segment()).join(hash);
        let Ok(file) = std::fs::File::open(&path) else {
            continue;
        }; // evicted since listing
        let mut header = tar::Header::new_gnu();
        let meta = file.metadata()?;
        header.set_size(meta.len());
        header.set_mode(0o644);
        // Carries the entry's age across restores: eviction, trim and compaction order by it.
        let age = meta.modified()?.duration_since(std::time::UNIX_EPOCH);
        header.set_mtime(age.map_or(0, |d| d.as_secs()));
        builder.append_data(
            &mut header,
            format!("{kind}/{hash}"),
            std::io::BufReader::new(file),
        )?;
        packed += 1;
    }
    let mut sink = builder.into_inner()?.finish()?;
    sink.flush()?;
    Ok((std::fs::metadata(out)?.len(), packed))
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

/// Where one CAS digest referenced by an action result stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CasState {
    /// Servable: a local copy small enough to persist, in a persisted pack, or the empty blob.
    Present,
    /// Not local and in no known pack (yet): it may still arrive.
    Missing,
    /// Present but too large to persist, or not a valid CAS name.
    Unservable,
}

impl CasState {
    /// `Unservable` beats `Missing` beats `Present`.
    fn worse(self, other: CasState) -> CasState {
        use CasState::*;
        match (self, other) {
            (Unservable, _) | (_, Unservable) => Unservable,
            (Missing, _) | (_, Missing) => Missing,
            _ => Present,
        }
    }
}

/// What to do with a candidate action result.
#[derive(Debug, PartialEq, Eq)]
enum AcVerdict {
    Persist,
    /// An output is not local yet; try again on a later flush.
    Defer,
    /// An output can never be persisted.
    Drop,
}

/// The REAPI `Tree` message (not part of the vendored proto subset): an output directory's
/// root `Directory` plus every nested one; all file digests live in these.
#[derive(Clone, PartialEq, prost::Message)]
pub(crate) struct Tree {
    #[prost(message, optional, tag = "1")]
    pub(crate) root: Option<bazel_cache_proxy_core::proto::reapi::Directory>,
    #[prost(message, repeated, tag = "2")]
    pub(crate) children: Vec<bazel_cache_proxy_core::proto::reapi::Directory>,
}

/// Decides which action results may be persisted, from what is on local disk and what the
/// restored/uploaded packs are known to hold.
struct Judge<'a> {
    root: &'a Path,
    max_blob: u64,
    /// Larger Tree blobs are not read into memory; the action result is not persisted.
    tree_cap: u64,
    /// CAS hashes known to be inside a pack that stays in the chain (even if evicted locally).
    persisted: &'a HashSet<String>,
    /// Verdicts per Tree hash, so many action results sharing one Tree read and decode it once.
    tree_cache: std::cell::RefCell<HashMap<String, CasState>>,
    /// A blob counts as present only if `persisted` lists it (used to vet action results just
    /// before they are published, when the blobs they name must already be in the chain).
    strict: bool,
}

impl Judge<'_> {
    fn cas(&self, d: &Option<CasDigest>) -> CasState {
        let Some(d) = d else {
            return CasState::Present;
        };
        if d.size_bytes == 0 {
            return CasState::Present; // the empty blob is never stored
        }
        if !is_hash(&d.hash) {
            return CasState::Unservable; // also keeps a crafted name from escaping the CAS dir
        }
        if self.strict && !self.persisted.contains(&d.hash) {
            return CasState::Missing;
        }
        match std::fs::metadata(self.root.join(EntryKind::CAS.path_segment()).join(&d.hash)) {
            Ok(m) if m.len() <= self.max_blob => CasState::Present,
            Ok(_) => CasState::Unservable,
            Err(_) if self.persisted.contains(&d.hash) => CasState::Present,
            Err(_) => CasState::Missing,
        }
    }

    /// An action result that does not decode is dropped: a schema this proxy does not know
    /// decodes as unknown fields, so a failure means a malformed message, and unpacking rejects
    /// such entries (persisting one would make every restore reject its pack).
    fn verdict(&self, bytes: &[u8]) -> AcVerdict {
        let Ok(r) = ActionResult::decode(bytes) else {
            return AcVerdict::Drop;
        };
        let mut state = CasState::Present;
        for f in &r.output_files {
            state = state.worse(self.cas(&f.digest));
        }
        state = state.worse(self.cas(&r.stdout_digest));
        state = state.worse(self.cas(&r.stderr_digest));
        for d in &r.output_directories {
            state = state.worse(self.tree(&d.tree_digest));
        }
        match state {
            CasState::Present => AcVerdict::Persist,
            CasState::Missing => AcVerdict::Defer,
            CasState::Unservable => AcVerdict::Drop,
        }
    }

    /// Whether a decodable action result names a blob that is not in the local store. Anything
    /// that cannot be checked (undecodable, tree too large to read) counts as not missing.
    fn has_missing_output(&self, bytes: &[u8]) -> bool {
        let Ok(r) = ActionResult::decode(bytes) else {
            return false;
        };
        let missing = |s: CasState| s == CasState::Missing;
        r.output_files.iter().any(|f| missing(self.cas(&f.digest)))
            || missing(self.cas(&r.stdout_digest))
            || missing(self.cas(&r.stderr_digest))
            || r.output_directories
                .iter()
                .any(|d| missing(self.tree(&d.tree_digest)))
    }

    /// The state of an output directory: its `Tree` blob and every file inside it.
    fn tree(&self, digest: &Option<CasDigest>) -> CasState {
        let Some(d) = digest.as_ref().filter(|d| d.size_bytes > 0) else {
            return self.cas(digest);
        };
        if let Some(s) = self.tree_cache.borrow().get(&d.hash) {
            return *s;
        }
        let s = self.tree_uncached(digest);
        self.tree_cache.borrow_mut().insert(d.hash.clone(), s);
        s
    }

    fn tree_uncached(&self, digest: &Option<CasDigest>) -> CasState {
        let state = self.cas(digest);
        let Some(t) = digest.as_ref().filter(|t| t.size_bytes > 0) else {
            return state;
        };
        if state != CasState::Present {
            return state;
        }
        let path = self.root.join(EntryKind::CAS.path_segment()).join(&t.hash);
        match std::fs::metadata(&path) {
            Ok(m) if m.len() > self.tree_cap => return CasState::Unservable,
            _ => {}
        }
        let Ok(raw) = std::fs::read(&path) else {
            return CasState::Missing; // not inspectable (evicted or unreadable): try again
        };
        let Ok(tree) = Tree::decode(raw.as_slice()) else {
            return CasState::Unservable; // the blob matched its hash, so this is not a transfer error
        };
        tree.root
            .iter()
            .chain(tree.children.iter())
            .flat_map(|d| d.files.iter())
            .fold(CasState::Present, |s, f| s.worse(self.cas(&f.digest)))
    }
}

type Blobs = Vec<(EntryKind, String)>;

/// Chunks to upload: CAS packs (newest first), then the packs of action results, which are
/// uploaded last and only once the blobs they name are known to be in the chain.
#[derive(Default)]
struct Plan {
    cas: Vec<Blobs>,
    ac: Vec<Blobs>,
}

impl Plan {
    fn len(&self) -> usize {
        self.cas.len() + self.ac.len()
    }
}

/// Splits `blobs` (already triaged) into a [`Plan`].
fn plan_chunks(root: &Path, mut blobs: Blobs, max_pack: u64, max_blob: u64) -> Plan {
    newest_first(root, &mut blobs);
    let (ac, cas): (Blobs, Blobs) = blobs.into_iter().partition(|b| b.0 == EntryKind::AC);
    Plan {
        cas: chunk_by_size(root, cas, max_pack, max_blob),
        ac: chunk_by_size(root, ac, max_pack, max_blob),
    }
}

/// What `upload_chunks` achieved.
#[derive(Default)]
struct Uploaded {
    uploaded: Vec<PackRef>,
    persisted: HashSet<String>,
    /// Blobs of packs that failed or were never attempted (deadline, failure streak).
    failed: Blobs,
    /// Blobs deliberately left out (over `max_packs`, or action results naming blobs that are
    /// not in the chain). The next flush offers them again.
    left: Blobs,
    /// Action results whose blobs are not in the chain (yet); aged like deferred ones.
    held: Blobs,
    /// Consecutive failed packs at the end of the upload.
    streak: u32,
}

impl Uploaded {
    fn absorb(&mut self, o: Uploaded) {
        self.uploaded.extend(o.uploaded);
        self.persisted.extend(o.persisted);
        self.failed.extend(o.failed);
        self.left.extend(o.left);
        self.held.extend(o.held);
        self.streak = o.streak;
    }
}

/// Deadlines of one flush.
#[derive(Clone, Copy, Default)]
struct Limits {
    /// Stop starting CAS packs after this.
    deadline: Option<tokio::time::Instant>,
    /// The caller's absolute cut-off: nothing may be started that cannot end before it.
    cutoff: Option<tokio::time::Instant>,
    /// How close to `cutoff` a pack of action results may still be started.
    margin: std::time::Duration,
}

impl Limits {
    fn past_cutoff(&self, margin: std::time::Duration) -> bool {
        self.cutoff
            .is_some_and(|c| tokio::time::Instant::now() + margin >= c)
    }
}

fn blob_len(root: &Path, b: &(EntryKind, String)) -> u64 {
    std::fs::metadata(root.join(b.0.path_segment()).join(&b.1)).map_or(0, |m| m.len())
}

/// Splits action results into those whose blobs are all in `in_chain` and those held back.
fn vet_acs(root: &Path, acs: Blobs, in_chain: &HashSet<String>, max_blob: u64) -> (Blobs, Blobs) {
    let judge = Judge {
        root,
        max_blob,
        tree_cap: TREE_READ_CAP,
        persisted: in_chain,
        tree_cache: Default::default(),
        strict: true,
    };
    triage_ac(&judge, acs)
}

/// Whether an upload error says something about the blob itself (rejected as malformed or too
/// large) rather than about our credentials, quota or the service: 401, 403 and 429 clear up
/// without the blob changing, and network or server errors never name the blob.
fn permanent_for_blob(e: &CacheError) -> bool {
    match e {
        CacheError::Internal(m) => ["HTTP 400", "HTTP 413", "HTTP 422"]
            .iter()
            .any(|c| m.contains(c)),
        _ => false,
    }
}

/// Orders blobs so that what is published first is what a build needs most: CAS blobs before
/// action results (so a cut-off flush does not publish results whose outputs are missing),
/// newest first within each. A blob that cannot be read sorts last.
fn newest_first(root: &Path, blobs: &mut Blobs) {
    let mtime = |b: &(EntryKind, String)| {
        std::fs::metadata(root.join(b.0.path_segment()).join(&b.1))
            .and_then(|m| m.modified())
            .unwrap_or(std::time::UNIX_EPOCH)
    };
    let mut keyed: Vec<_> = blobs.drain(..).map(|b| (mtime(&b), b)).collect();
    keyed.sort_by(|a, b| {
        let rank = |k: EntryKind| (k == EntryKind::AC) as u8;
        rank(a.1 .0)
            .cmp(&rank(b.1 .0))
            .then(b.0.cmp(&a.0))
            .then(a.1 .1.cmp(&b.1 .1))
    });
    blobs.extend(keyed.into_iter().map(|(_, b)| b));
}

/// Splits candidate blobs into those to persist now and action results to retry later.
/// Persisting an action result whose outputs are not persisted with it makes a later run hit
/// the action cache, fail the output download and re-run the action, so those are held back
/// (outputs not local yet) or dropped (an output that can never be persisted).
fn triage_ac(judge: &Judge, blobs: Blobs) -> (Blobs, Blobs) {
    let (mut kept, mut deferred, mut dropped) = (Vec::new(), Vec::new(), 0u64);
    for b in blobs {
        if b.0 != EntryKind::AC {
            kept.push(b);
            continue;
        }
        let path = judge.root.join(b.0.path_segment()).join(&b.1);
        if std::fs::metadata(&path).is_ok_and(|m| m.len() > TREE_READ_CAP) {
            dropped += 1; // unpack would reject it, so never publish it
            continue;
        }
        let Ok(bytes) = std::fs::read(&path) else {
            continue; // evicted since listing
        };
        match judge.verdict(&bytes) {
            AcVerdict::Persist => kept.push(b),
            AcVerdict::Defer => deferred.push(b),
            AcVerdict::Drop => dropped += 1,
        }
    }
    if dropped > 0 {
        warn!(
            dropped,
            "not persisting action results whose outputs are too large"
        );
    }
    (kept, deferred)
}

impl PackBackend {
    /// An action result whose outputs are not all in the local store would be an action-cache
    /// hit followed by a CAS miss, which Bazel counts against the cache. Such an entry is
    /// reported as a miss (and left in place: a plain read must not destroy data, and the
    /// output may still arrive). Only local files are consulted, so the work is bounded, and
    /// the check deliberately does not promote the outputs in the LRU. The verdict is reused
    /// for `AC_VERDICT_TTL_MS` while the entry's mtime is unchanged. When the file had to be
    /// read, its bytes come back so the caller need not read it again.
    async fn check_ac(&self, hash: &str) -> Result<AcCheck, CacheError> {
        use std::sync::atomic::Ordering::Relaxed;
        if !is_hash(hash) {
            return Ok(AcCheck::Servable(None));
        }
        let path = self.cfg.root.join(EntryKind::AC.path_segment()).join(hash);
        let Ok(mtime) = std::fs::metadata(&path).and_then(|m| m.modified()) else {
            return Ok(AcCheck::Servable(None)); // absent: the local store answers
        };
        let ttl = std::time::Duration::from_millis(self.ac_verdict_ttl_ms.load(Relaxed));
        let prior = self.ac_verdicts.lock().unwrap().get(hash).copied();
        if let Some(v) = prior.filter(|v| v.mtime == mtime && v.decided.elapsed() < ttl) {
            return Ok(if v.dangling {
                AcCheck::Dangling
            } else {
                AcCheck::Servable(None)
            });
        }
        let root = self.cfg.root.clone();
        let (bytes, dangling) = tokio::task::spawn_blocking(move || {
            let Ok(bytes) = std::fs::read(&path) else {
                return (None, false);
            };
            if bytes.len() as u64 > TREE_READ_CAP {
                return (Some(bytes), false);
            }
            let none = HashSet::new();
            let dangling = Judge {
                root: &root,
                max_blob: u64::MAX,
                tree_cap: SERVE_TREE_READ_CAP,
                persisted: &none,
                tree_cache: Default::default(),
                strict: false,
            }
            .has_missing_output(&bytes);
            (Some(bytes), dangling)
        })
        .await
        .map_err(|e| CacheError::Internal(e.to_string()))?;
        // Counted once per entry version, not once per TTL window or per request.
        let counted = prior.is_some_and(|v| v.mtime == mtime && v.counted) || dangling;
        if dangling && !prior.is_some_and(|v| v.mtime == mtime && v.counted) {
            bazel_cache_proxy_core::stats::global().record_dangling_ac_dropped();
        }
        {
            let mut cache = self.ac_verdicts.lock().unwrap();
            if cache.len() >= AC_VERDICT_MAX_ENTRIES {
                cache.clear();
            }
            cache.insert(
                hash.to_string(),
                AcVerdictEntry {
                    mtime,
                    decided: std::time::Instant::now(),
                    dangling,
                    counted,
                },
            );
        }
        Ok(if dangling {
            AcCheck::Dangling
        } else {
            AcCheck::Servable(bytes)
        })
    }
}

enum AcCheck {
    Dangling,
    /// Servable; carries the entry's bytes if the check read them.
    Servable(Option<Vec<u8>>),
}

#[async_trait]
impl StorageBackend for PackBackend {
    async fn contains(
        &self,
        kind: EntryKind,
        hash: &str,
        size: i64,
    ) -> Result<Option<i64>, CacheError> {
        if kind == EntryKind::AC && matches!(self.check_ac(hash).await?, AcCheck::Dangling) {
            return Ok(None);
        }
        self.local.contains(kind, hash, size).await
    }

    async fn get(
        &self,
        kind: EntryKind,
        hash: &str,
        size: i64,
    ) -> Result<Option<Box<dyn AsyncRead + Send + Unpin>>, CacheError> {
        if kind == EntryKind::AC {
            match self.check_ac(hash).await? {
                AcCheck::Dangling => return Ok(None),
                AcCheck::Servable(Some(bytes)) => {
                    // The bytes are already in hand; this only promotes the entry in the LRU.
                    if self.local.contains(kind, hash, size).await?.is_some() {
                        return Ok(Some(Box::new(std::io::Cursor::new(bytes))));
                    }
                }
                AcCheck::Servable(None) => {}
            }
        }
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
            let mut st = self.state.lock().await;
            st.new_blobs.insert((kind, hash.to_string()));
            st.writes += 1;
        }
        Ok(())
    }

    async fn delete(&self, kind: EntryKind, hash: &str) -> Result<(), CacheError> {
        self.local.delete(kind, hash).await
    }

    async fn flush(&self) -> Result<FlushReport, CacheError> {
        self.flush_by(None).await
    }

    async fn flush_by(
        &self,
        cutoff: Option<tokio::time::Instant>,
    ) -> Result<FlushReport, CacheError> {
        // Taken before the lock so time spent waiting for another flush counts.
        let started = tokio::time::Instant::now();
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
        let (taken, input, writes) = {
            let mut st = self.state.lock().await;
            if st.restore_unsafe {
                warn!("not publishing: an earlier restore error means a new manifest could hide existing packs");
                return skipped("restore failed earlier; publishing would hide existing packs");
            }
            let lost = std::mem::take(&mut st.in_flight);
            st.new_blobs.extend(lost);
            let q = st.quarantine_set(); // also returns expired entries to the pending set
            if st.new_blobs.iter().all(|b| q.contains(b)) && !st.degraded && !st.force_compact {
                return skipped("no new blobs");
            }
            // Retrying what did not fit would rewrite the whole cache while the process exits, and
            // a killed rewrite leaves packs no manifest lists.
            if cutoff.is_some() && st.settled_at == Some(st.writes) {
                return skipped("nothing written since the last flush");
            }
            st.settled_at = None;
            st.flush_seq += 1;
            let input = PublishInput {
                packs: st.packs.clone(),
                force_compact: st.force_compact,
                degraded: st.degraded,
                dropped: st.dropped.clone(),
                seq: st.flush_seq,
                persisted: st.persisted.clone(),
                started,
                cutoff,
            };
            let mut taken = std::mem::take(&mut st.new_blobs);
            taken.retain(|b| !q.contains(b));
            st.in_flight = taken.clone();
            (taken, input, st.writes)
        };
        match self.publish(&taken, input).await {
            Ok(p) => {
                let mut st = self.state.lock().await;
                st.in_flight.clear();
                st.settled_at = (!p.retry).then_some(writes);
                st.packs = p.keep;
                st.dropped.extend(p.dropped);
                st.persisted = p.persisted;
                let mut ages = HashMap::new();
                for b in p.deferred {
                    let n = st.deferred_age.get(&b).copied().unwrap_or(0) + 1;
                    if n <= MAX_DEFERRED_FLUSHES {
                        ages.insert(b.clone(), n);
                        st.new_blobs.insert(b);
                    } else {
                        warn!(blob = %b.1, "giving up on an action result whose outputs never arrived");
                    }
                }
                st.deferred_age = ages;
                let q = st.quarantine_set();
                st.new_blobs
                    .extend(p.requeue.into_iter().filter(|b| !q.contains(b)));
                st.degraded = false;
                st.force_compact = p.rewrite_next;
                let mut report = p.report;
                report.blobs_swept = std::mem::take(&mut st.swept);
                report.blobs_quarantined = st.quarantined.len() as u64;
                Ok(report)
            }
            Err(e) => {
                let mut st = self.state.lock().await;
                let q = st.quarantine_set();
                let keep: Vec<_> = taken.into_iter().filter(|b| !q.contains(b)).collect();
                st.in_flight.clear();
                st.new_blobs.extend(keep);
                Err(e)
            }
        }
    }
}

struct PublishInput {
    packs: Vec<PackRef>,
    force_compact: bool,
    degraded: bool,
    dropped: HashSet<String>,
    seq: u64,
    persisted: HashSet<String>,
    started: tokio::time::Instant,
    cutoff: Option<tokio::time::Instant>,
}

struct Published {
    report: FlushReport,
    /// The pack chain now in force.
    keep: Vec<PackRef>,
    /// Packs this flush superseded or found gone; a concurrent manifest must not resurrect them.
    dropped: HashSet<String>,
    /// Action results whose outputs are not local yet; retried on a later flush.
    deferred: HashSet<(EntryKind, String)>,
    /// A pack vanished or a peer kept hiding our manifest: rewrite everything next time.
    rewrite_next: bool,
    /// Blobs of packs that failed to upload; they go back to the pending set.
    requeue: Blobs,
    persisted: HashSet<String>,
    /// Something failed or was cut off, so another flush could publish more. Blobs left only
    /// for lack of room in `max_packs` do not count.
    retry: bool,
}

/// Whether the service serves an entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Visibility {
    Yes,
    No,
    /// The probe itself failed; neither proof of presence nor of absence.
    Unknown,
}

/// Bounds visibility waiting: the instants after which waiting for entries to become
/// visible must stop so the action-result pack and the manifest still fit before the cutoff.
struct Budget {
    /// Where CAS uploads stop (cutoff minus the reserve); `None` without a cutoff.
    stop: Option<tokio::time::Instant>,
    cutoff: Option<tokio::time::Instant>,
    /// Time spent sleeping for visibility so far in this flush; `VISIBILITY_BUDGET` caps it.
    spent_ms: std::sync::atomic::AtomicU64,
}

impl Budget {
    fn new(cutoff: Option<tokio::time::Instant>, stop: Option<tokio::time::Instant>) -> Self {
        Self {
            stop,
            cutoff,
            spent_ms: std::sync::atomic::AtomicU64::new(0),
        }
    }
    fn spend(&self, d: std::time::Duration) {
        self.spent_ms
            .fetch_add(d.as_millis() as u64, std::sync::atomic::Ordering::Relaxed);
    }
    /// When a pass starting now must give up. The action-result pass may use half of what lies
    /// between `stop` and the cutoff; the rest is for the manifest.
    fn until(&self, action_results: bool) -> tokio::time::Instant {
        let spent = std::time::Duration::from_millis(
            self.spent_ms.load(std::sync::atomic::Ordering::Relaxed),
        );
        let by_cap = tokio::time::Instant::now() + VISIBILITY_BUDGET.saturating_sub(spent);
        let bound = match (self.stop, self.cutoff) {
            (Some(s), Some(c)) if action_results => s + c.saturating_duration_since(s) / 2,
            (Some(s), _) => s,
            _ => return by_cap,
        };
        by_cap.min(bound)
    }
}

impl PackBackend {
    /// The newest manifest, if any.
    async fn newest_manifest(&self) -> Result<Newest, CacheError> {
        let prefixes = [format!("{}-manifest-", self.cfg.prefix)];
        let Some(entry) = self
            .transport
            .restore(&Self::manifest_key(&self.cfg, 0, 0), &prefixes)
            .await?
        else {
            return Ok(Newest::Absent);
        };
        Ok(classify_manifest(entry))
    }

    /// Packs listed by the newest manifest that `known` does not contain. With `verify` each
    /// is probed first (a peer's pack can be gone); without it nothing but the manifest read
    /// happens, so a caller can follow the read straight with its save. An unreadable newest
    /// manifest lists nothing we could keep; one of an unknown schema blocks publishing.
    async fn foreign_packs(
        &self,
        known: &[PackRef],
        dropped: &mut HashSet<String>,
        verify: bool,
    ) -> Result<Vec<PackRef>, CacheError> {
        let (matched, m) = match self.newest_manifest().await? {
            Newest::Valid(k, m) => (k, m),
            Newest::Absent => return Ok(Vec::new()),
            Newest::Corrupt(k) => {
                warn!(manifest = %k, "newest manifest is unreadable; it will be superseded");
                return Ok(Vec::new());
            }
            Newest::Unsupported(k, schema) => {
                return Err(CacheError::Internal(format!(
                    "unsupported manifest schema {schema} in {k}; not publishing over it"
                )))
            }
        };
        let mut out = Vec::new();
        for p in m.packs {
            if dropped.contains(&p.key) || known.iter().any(|k| k.key == p.key) {
                continue;
            }
            if !verify || self.transport.exists(&p.key).await.unwrap_or(true) {
                out.push(p);
            } else {
                warn!(pack = %p.key, "pack listed by a newer manifest is gone; not merging it");
                dropped.insert(p.key);
            }
        }
        if !out.is_empty() {
            info!(
                merged = out.len(),
                from = %matched,
                "merging packs published by a concurrent run"
            );
        }
        Ok(out)
    }

    /// Polls with a short bounded backoff: a just-saved entry can be briefly not visible.
    /// A failing probe is `Unknown` at once, and the shared `budget` caps the total waiting.
    async fn wait_visible(
        &self,
        key: &str,
        budget: &Budget,
        until: tokio::time::Instant,
    ) -> Visibility {
        self.wait_visible_on(key, budget, until, &VISIBILITY_BACKOFF_MS)
            .await
    }

    async fn wait_visible_on(
        &self,
        key: &str,
        budget: &Budget,
        until: tokio::time::Instant,
        schedule: &[u64],
    ) -> Visibility {
        let started = tokio::time::Instant::now();
        let mut probes = 0u32;
        for &ms in schedule {
            if ms > 0 {
                let wait = std::time::Duration::from_millis(ms)
                    .min(until.saturating_duration_since(tokio::time::Instant::now()));
                if wait.is_zero() {
                    break;
                }
                tokio::time::sleep(wait).await;
                budget.spend(wait);
            }
            probes += 1;
            match self.transport.exists(key).await {
                Ok(true) => {
                    if probes > 1 {
                        info!(%key, probes, waited_ms = started.elapsed().as_millis() as u64, "entry became visible after a lag");
                    }
                    return Visibility::Yes;
                }
                Ok(false) => {}
                Err(e) => {
                    warn!(%key, "cannot tell whether the entry is served: {e}");
                    return Visibility::Unknown;
                }
            }
        }
        // Save and lookup use the same exact key and version, so a miss here is the service
        // not serving a finalized entry (yet); the probe count and wait say how long we tried.
        warn!(%key, probes, waited_ms = started.elapsed().as_millis() as u64, "entry still not visible");
        Visibility::No
    }

    /// Splits `packs` into those not known to be gone and the keys of those that are.
    async fn split_visible(
        &self,
        packs: Vec<PackRef>,
        budget: &Budget,
    ) -> (Vec<PackRef>, Vec<String>) {
        let (mut live, mut gone) = (Vec::new(), Vec::new());
        let until = budget.until(false);
        for p in packs {
            if self
                .wait_visible_on(&p.key, budget, until, &EXISTING_PACK_BACKOFF_MS)
                .await
                == Visibility::No
            {
                gone.push(p.key);
            } else {
                live.push(p);
            }
        }
        (live, gone)
    }

    /// Unpacks `foreign` packs into the local cache so a rewrite covers them. Returns the keys
    /// that were absorbed; one that cannot be fetched or unpacked stays in the manifest.
    /// Applied oldest first so a later AC value wins, except values this run wrote itself.
    async fn absorb(
        &self,
        foreign: &[PackRef],
        keep_local_ac: &HashSet<String>,
    ) -> HashSet<String> {
        let mut absorbed = HashSet::new();
        for (i, p) in (0..).zip(foreign) {
            let tmp = match fetch_pack(self.transport.as_ref(), &self.cfg.root, &p.key).await {
                Ok(Some(t)) => t,
                other => {
                    warn!(pack = %p.key, "cannot absorb pack into the rewrite ({}); keeping it listed",
                        other.err().map_or("gone".into(), |e| e.to_string()));
                    continue;
                }
            };
            let (root, skip) = (self.cfg.root.clone(), keep_local_ac.clone());
            let done = tokio::task::spawn_blocking(move || {
                unpack_file_skipping(&root, tmp.path(), &skip, legacy_stamp(i))
            })
            .await
            .map_err(|e| e.to_string())
            .and_then(|r| r.map_err(|e| e.to_string()));
            match done {
                Ok(_) => {
                    absorbed.insert(p.key.clone());
                }
                Err(e) => {
                    warn!(pack = %p.key, "cannot unpack pack for the rewrite ({e}); keeping it listed")
                }
            }
        }
        absorbed
    }

    /// Unpacks `foreign` locally, then plans packs that rewrite the whole local cache.
    /// Returns the absorbed pack keys, the chunks, and action results held back.
    async fn rewrite_plan(
        &self,
        foreign: &[PackRef],
        keep_local_ac: &HashSet<String>,
    ) -> Result<(HashSet<String>, Plan, Blobs), CacheError> {
        let absorbed = self.absorb(foreign, keep_local_ac).await;
        let quarantined = self.state.lock().await.quarantine_set();
        let (root, max_pack, max_blob) = (
            self.cfg.root.clone(),
            self.cfg.max_pack_bytes,
            self.cfg.blob_limit(),
        );
        let (chunks, deferred) = tokio::task::spawn_blocking(move || {
            // The packs being replaced stop counting as persisted.
            let none = HashSet::new();
            let judge = Judge {
                root: &root,
                max_blob,
                tree_cap: TREE_READ_CAP,
                persisted: &none,
                tree_cache: Default::default(),
                strict: false,
            };
            let local: Blobs = Self::list_local(&root)
                .into_iter()
                .filter(|b| !quarantined.contains(b))
                .collect();
            let (all, deferred) = triage_ac(&judge, local);
            (plan_chunks(&root, all, max_pack, max_blob), deferred)
        })
        .await
        .map_err(|e| CacheError::Internal(e.to_string()))?;
        Ok((absorbed, chunks, deferred))
    }

    /// Saves under `key`, or under `key-a1`, `key-a2` when the service says it exists. Keys are
    /// unique per process and flush, so "exists" is not a peer's data: it is the service
    /// answering a retried `CreateCacheEntry` whose first reply was lost, an entry that was
    /// created but never finalized and so can never be served. Returns the key actually used.
    async fn save_unique(&self, key: &str, payload: Payload<'_>) -> Result<String, CacheError> {
        for n in 0..=MAX_KEY_SUFFIXES {
            let k = if n == 0 {
                key.to_string()
            } else {
                format!("{key}-a{n}")
            };
            let outcome = match payload {
                Payload::File(p) => self.transport.save_file(&k, p).await?,
                Payload::Bytes(b) => self.transport.save(&k, b.to_vec()).await?,
            };
            if outcome == SaveOutcome::Saved {
                return Ok(k);
            }
            warn!(key = %k, "the service reports the key as existing; retrying under a fresh key");
        }
        Err(CacheError::Internal(format!(
            "{key} and {MAX_KEY_SUFFIXES} suffixed variants already exist"
        )))
    }

    /// Builds, uploads and verifies one pack per chunk, in order. `tag` keeps the keys of a
    /// repeated upload within one flush apart from the first. A pack that fails does not abort
    /// the flush: its blobs come back in `failed` and the report says so. After
    /// `MAX_CONSECUTIVE_PACK_FAILURES` failures in a row, or past `deadline`, the remaining
    /// chunks are left unattempted.
    /// `limited` false skips the deadline and failure-streak checks (used for the small pack of
    /// action results, which must go out last even when the CAS packs used up the budget).
    #[allow(clippy::too_many_arguments)]
    async fn upload_chunks(
        &self,
        chunks: Vec<Blobs>,
        first: usize,
        streak0: u32,
        seq: u64,
        tag: &str,
        budget: &Budget,
        deadline: Option<tokio::time::Instant>,
        limited: bool,
        report: &mut FlushReport,
    ) -> Uploaded {
        let mut out = Uploaded::default();
        let mut streak = streak0;
        let mut halt: Option<String> = None;
        let mut saved: Vec<(Blobs, PackRef, u64)> = Vec::new();
        // Under a hard cutoff, one at a time: packs in flight together share the uplink and can
        // all miss it, leaving no time for the manifest.
        let concurrency = if budget.cutoff.is_some() {
            1
        } else {
            std::thread::available_parallelism()
                .map_or(1, |n| n.get())
                .min(UPLOAD_CONCURRENCY)
        };
        let mut queue = chunks.into_iter().enumerate();
        // Ordered, so packs are listed in chunk (newest-first) order whatever finishes first.
        let mut running = FuturesOrdered::new();
        loop {
            while running.len() < concurrency {
                let Some((i, chunk)) = queue.next() else {
                    break;
                };
                if limited
                    && halt.is_none()
                    && deadline.is_some_and(|d| tokio::time::Instant::now() >= d)
                {
                    halt = Some(
                        "flush deadline reached; remaining packs left for the next flush".into(),
                    );
                }
                if limited && halt.is_none() && streak >= MAX_CONSECUTIVE_PACK_FAILURES {
                    halt = Some(format!(
                        "{streak} packs failed in a row; remaining packs left for the next flush"
                    ));
                }
                if let Some(why) = &halt {
                    if !report.warnings.contains(why) {
                        report.warnings.push(why.clone());
                    }
                    out.failed.extend(chunk);
                    continue;
                }
                let key = format!(
                    "{}-pack-{}-f{seq}{tag}-{}",
                    self.cfg.prefix,
                    self.cfg.run_id,
                    first + i
                );
                running.push_back(async move {
                    let result = self.upload_chunk(&key, &chunk).await;
                    (key, chunk, result)
                });
            }
            let Some((key, chunk, result)) = running.next().await else {
                break;
            };
            match result {
                Ok(None) => {} // every blob was evicted locally since it was written
                Ok(Some((pack, blobs))) => {
                    // A pack that was in flight when the streak tripped does not undo it.
                    if halt.is_none() {
                        streak = 0;
                    }
                    saved.push((chunk, pack, blobs));
                }
                Err(e) => {
                    streak += 1;
                    self.record_pack_failure(&key, chunk, &e, &mut out, report)
                        .await;
                }
            }
        }
        // Verify only after every pack is saved: the earlier ones have had the whole upload to
        // become visible, so most cost one probe, and each pack gets its own backoff window.
        let until = budget.until(!limited);
        let (save_streak, mut verify_streak) = (streak, 0u32);
        for (chunk, pack, blobs) in saved {
            if self.wait_visible(&pack.key, budget, until).await == Visibility::No {
                verify_streak += 1;
                let e = CacheError::BackendUnavailable(format!(
                    "pack {} was saved but is not visible; not publishing a manifest for it",
                    pack.key
                ));
                self.record_pack_failure(&pack.key, chunk, &e, &mut out, report)
                    .await;
                continue;
            }
            verify_streak = 0;
            if chunk.len() == 1 {
                self.state.lock().await.blob_failures.remove(&chunk[0]);
            }
            report.packs_uploaded += 1;
            report.blobs_uploaded += blobs;
            report.bytes_uploaded += pack.bytes;
            if blobs == chunk.len() as u64 {
                out.persisted.extend(
                    chunk
                        .into_iter()
                        .filter(|(k, _)| *k == EntryKind::CAS)
                        .map(|(_, h)| h),
                );
            }
            out.uploaded.push(pack);
        }
        out.streak = save_streak.max(verify_streak);
        out
    }

    async fn record_pack_failure(
        &self,
        key: &str,
        chunk: Blobs,
        err: &CacheError,
        out: &mut Uploaded,
        report: &mut FlushReport,
    ) {
        warn!(%key, "pack upload failed, skipping it: {err}");
        report.packs_failed += 1;
        if let [blob] = chunk.as_slice() {
            self.note_solo_failure(blob, err).await;
        }
        report.warnings.push(format!(
            "pack {key} ({} blobs) not published: {err}",
            chunk.len()
        ));
        out.failed.extend(chunk);
    }

    /// A blob with a pack of its own failed to upload. A bad blob must not fail its pack on
    /// every flush forever, so after `MAX_BLOB_FAILURES` it is quarantined. (A pack of several
    /// blobs gives no way to tell which one is bad, so only solo packs count.)
    async fn note_solo_failure(&self, blob: &(EntryKind, String), err: &CacheError) {
        // Only a refusal that will not change counts; a network or disk error says nothing
        // about this blob.
        if !permanent_for_blob(err) {
            return;
        }
        let mut st = self.state.lock().await;
        if st.persisted.contains(&blob.1) {
            return; // already in the chain: a rewrite re-uploading it is not a new blob
        }
        let n = st.blob_failures.entry(blob.clone()).or_insert(0);
        *n += 1;
        if *n >= MAX_BLOB_FAILURES {
            warn!(blob = %blob.1, failures = *n, "quarantined: its own pack failed to upload repeatedly; it stays local and is not published");
            st.blob_failures.remove(blob);
            st.quarantined
                .insert(blob.clone(), std::time::Instant::now());
            bazel_cache_proxy_core::stats::global().record_blob_quarantined();
        }
    }

    /// Uploads a [`Plan`]: CAS packs first (within `cap` packs minus the slots reserved for
    /// action results), then the action results whose blobs are all in `known` or were just
    /// uploaded. Results that fit go into the last CAS pack (no extra pack per flush); the
    /// rest get a pack of their own, which ignores the deadline and failure streak (it is
    /// small, and without it a cut-off flush would publish blobs no build can find) but not
    /// the hard cutoff.
    #[allow(clippy::too_many_arguments)]
    async fn upload_plan(
        &self,
        plan: Plan,
        cap: usize,
        known: &HashSet<String>,
        seq: u64,
        tag: &str,
        budget: &Budget,
        lim: Limits,
        report: &mut FlushReport,
    ) -> Uploaded {
        let (max_pack, max_blob) = (self.cfg.max_pack_bytes, self.cfg.blob_limit());
        let Plan { mut cas, ac } = plan;
        let ac_slots = if ac.is_empty() {
            0
        } else {
            ac.len().min(cap.saturating_sub(1).max(1))
        };
        let mut out = Uploaded::default();
        let cas_cap = cap.saturating_sub(ac_slots);
        if cas.len() > cas_cap {
            let cut = cas.split_off(cas_cap);
            let n: usize = cut.iter().map(Vec::len).sum();
            report.warnings.push(format!(
                "{} packs ({n} blobs, the oldest) do not fit in max_packs={}; not published",
                cut.len(),
                self.cfg.max_packs
            ));
            out.left.extend(cut.into_iter().flatten());
        }
        let tail = cas.pop();
        let head_len = cas.len();
        let head = self
            .upload_chunks(cas, 0, 0, seq, tag, budget, lim.deadline, true, report)
            .await;
        out.absorb(head);
        let mut in_chain = known.clone();
        in_chain.extend(out.persisted.iter().cloned());
        let mut pool: Blobs = ac.into_iter().flatten().collect();

        if let Some(tail) = tail {
            let tail_cas: HashSet<String> = tail
                .iter()
                .filter(|b| b.0 == EntryKind::CAS)
                .map(|b| b.1.clone())
                .collect();
            let mut with_tail = in_chain.clone();
            with_tail.extend(tail_cas);
            let (root, taken) = (self.cfg.root.clone(), std::mem::take(&mut pool));
            let room = max_pack.saturating_sub(tail.iter().map(|b| blob_len(&root, b)).sum());
            let (fit, rest, held) = tokio::task::spawn_blocking(move || {
                let (kept, held) = vet_acs(&root, taken, &with_tail, max_blob);
                let (mut fit, mut rest, mut used) = (Vec::new(), Vec::new(), 0u64);
                for b in kept {
                    let n = blob_len(&root, &b);
                    if used + n <= room {
                        used += n;
                        fit.push(b);
                    } else {
                        rest.push(b);
                    }
                }
                (fit, rest, held)
            })
            .await
            .unwrap_or_default();
            out.held.extend(held);
            let mut merged = tail.clone();
            merged.extend(fit.iter().cloned());
            let t = self
                .upload_chunks(
                    vec![merged],
                    head_len,
                    out.streak,
                    seq,
                    tag,
                    budget,
                    lim.deadline,
                    true,
                    report,
                )
                .await;
            let tail_ok = t.failed.is_empty();
            out.absorb(t);
            if tail_ok {
                in_chain.extend(out.persisted.iter().cloned());
                pool = rest;
            } else {
                // The merged pack did not go out: its action results are candidates again, and
                // only the blobs stay requeued.
                let fitted: HashSet<_> = fit.iter().cloned().collect();
                out.failed.retain(|b| !fitted.contains(b));
                pool = fit;
                pool.extend(rest);
            }
        }

        if !pool.is_empty() {
            let (root, taken, chain) = (self.cfg.root.clone(), pool, in_chain);
            let (servable, held) = tokio::task::spawn_blocking(move || {
                let (kept, held) = vet_acs(&root, taken, &chain, max_blob);
                (chunk_by_size(&root, kept, max_pack, max_blob), held)
            })
            .await
            .unwrap_or_default();
            out.held.extend(held);
            let mut servable = servable;
            if servable.len() > ac_slots {
                out.left
                    .extend(servable.split_off(ac_slots).into_iter().flatten());
            }
            if lim.past_cutoff(lim.margin) {
                out.left.extend(servable.into_iter().flatten());
                servable = Vec::new();
            }
            let acs = self
                .upload_chunks(
                    servable,
                    0,
                    0,
                    seq,
                    &format!("{tag}a"),
                    budget,
                    lim.deadline,
                    false,
                    report,
                )
                .await;
            out.absorb(acs);
        }
        if !out.left.is_empty() || !out.held.is_empty() {
            report.warnings.push(format!(
                "{} blobs left unpublished (over max_packs, or action results whose outputs are not in the cache); the next flush retries them",
                out.left.len() + out.held.len()
            ));
        }
        out
    }

    /// Builds and uploads one pack. `None` when none of its blobs is still on disk.
    async fn upload_chunk(
        &self,
        key: &str,
        chunk: &Blobs,
    ) -> Result<Option<(PackRef, u64)>, CacheError> {
        let tmp = TempFile::new(&self.cfg.root).map_err(|e| CacheError::Io(e.to_string()))?;
        let comp = (self.cfg.compression_level, self.cfg.compression_window_log);
        let (r, listed, out) = (
            self.cfg.root.clone(),
            chunk.clone(),
            tmp.path().to_path_buf(),
        );
        let (len, blobs) = tokio::task::spawn_blocking(move || build_pack(&r, &listed, &out, comp))
            .await
            .map_err(|e| CacheError::Internal(e.to_string()))?
            .map_err(|e| CacheError::Io(e.to_string()))?;
        if blobs == 0 {
            return Ok(None);
        }
        let key = self.save_unique(key, Payload::File(tmp.path())).await?;
        Ok(Some((
            PackRef {
                key,
                bytes: len,
                blobs,
            },
            blobs,
        )))
    }

    /// Publishes `taken` plus everything else this process holds.
    ///
    /// GitHub entries have no compare-and-set, so a peer that saves its manifest between our
    /// last read and our save can still be hidden. The window is narrowed to the save itself
    /// (every probe and download happens before the last read), and a manifest that turns out
    /// to hide ours afterwards is republished over.
    async fn publish(
        &self,
        taken: &HashSet<(EntryKind, String)>,
        input: PublishInput,
    ) -> Result<Published, CacheError> {
        let PublishInput {
            packs,
            force_compact,
            degraded,
            mut dropped,
            seq,
            mut persisted,
            started,
            cutoff,
        } = input;
        let (max_pack, max_blob, max_packs) = (
            self.cfg.max_pack_bytes,
            self.cfg.blob_limit(),
            self.cfg.max_packs,
        );
        let mut stop = None;
        let mut deadline =
            (!self.cfg.flush_deadline.is_zero()).then(|| started + self.cfg.flush_deadline);
        if let Some(c) = cutoff {
            // Keep room before the hard cutoff for the action-result pack and the manifest.
            let left = c.saturating_duration_since(tokio::time::Instant::now());
            let s = c - CUTOFF_RESERVE.min(left / 4);
            stop = Some(s);
            deadline = Some(deadline.map_or(s, |d| d.min(s)));
        }
        let budget = Budget::new(cutoff, stop);
        let margin = cutoff.map_or(AC_PACK_MIN_REMAINING, |c| {
            AC_PACK_MIN_REMAINING.min(c.saturating_duration_since(tokio::time::Instant::now()) / 8)
        });
        let lim = Limits {
            deadline,
            cutoff,
            margin,
        };
        let mut requeue: Blobs = Vec::new();
        let mut retry = false;
        let mut partial_rewrite = false;
        let mut unchanged = false;

        // A restored pack can be evicted while the build runs. The blobs it held are still on
        // local disk, so rewrite them instead of publishing a chain with a hole.
        let (packs, gone) = self.split_visible(packs, &budget).await;
        let had_gone = !gone.is_empty();
        let mut force = force_compact;
        if !gone.is_empty() {
            warn!(
                gone = gone.len(),
                "restored packs were evicted since restore; rewriting the cache"
            );
            dropped.extend(gone);
            force = true;
        }

        // Manifest order is application order on restore: packs published after our restore
        // are newer than the ones we restored, and our own new packs come after those.
        let foreign = self.foreign_packs(&packs, &mut dropped, true).await?;
        let mut base = packs;
        base.extend(foreign.iter().cloned());

        let quarantined = self.state.lock().await.quarantine_set();
        let new: Vec<_> = taken
            .iter()
            .filter(|b| !quarantined.contains(*b))
            .cloned()
            .collect();
        let (plan_root, plan_persisted) = (self.cfg.root.clone(), persisted.clone());
        let (new_plan, mut deferred) = tokio::task::spawn_blocking(move || {
            let judge = Judge {
                root: &plan_root,
                max_blob,
                tree_cap: TREE_READ_CAP,
                persisted: &plan_persisted,
                tree_cache: Default::default(),
                strict: false,
            };
            let (new, deferred) = triage_ac(&judge, new);
            (plan_chunks(&plan_root, new, max_pack, max_blob), deferred)
        })
        .await
        .map_err(|e| CacheError::Internal(e.to_string()))?;

        // A rewrite supersedes every pack it covers, so foreign packs must be unpacked locally
        // first (else the chain keeps them and grows past max_packs, and our stale AC values
        // would be written after their newer ones).
        let mut compact = force || base.len() + new_plan.len() > max_packs;
        let keep_ac: HashSet<String> = taken
            .iter()
            .filter(|(k, _)| *k == EntryKind::AC)
            .map(|(_, h)| h.clone())
            .collect();
        let mut report = FlushReport {
            compacted: compact,
            ..Default::default()
        };
        let mut uploaded: Vec<PackRef>;
        if compact {
            let (absorbed, plan, d) = self.rewrite_plan(&foreign, &keep_ac).await?;
            deferred.extend(d);
            // The chain may not list more than max_packs; packs are newest-first, so the
            // oldest blobs are the ones left out.
            let none = HashSet::new();
            let up = self
                .upload_plan(plan, max_packs, &none, seq, "", &budget, lim, &mut report)
                .await;
            retry |= !up.failed.is_empty();
            requeue.extend(up.left.iter().cloned());
            deferred.extend(up.held.iter().cloned());
            if up.uploaded.is_empty() && up.failed.is_empty() {
                // Nothing came out of the rewrite (e.g. every action result was held and no
                // blob fit): replacing the chain with it would wipe the published cache.
                compact = false;
                report.compacted = false;
                // With nothing lost or changed there is nothing to republish, and no reason
                // to ask for another rewrite: it would find the same nothing.
                unchanged = !degraded && !had_gone;
                partial_rewrite = !unchanged;
                report
                    .warnings
                    .push("the rewrite produced no packs; kept the existing chain".into());
                uploaded = Vec::new();
            } else if up.failed.is_empty() {
                dropped.extend(
                    base.iter()
                        .map(|p| p.key.clone())
                        .filter(|k| !foreign.iter().any(|f| f.key == *k) || absorbed.contains(k)),
                );
                base.retain(|p| !dropped.contains(&p.key));
                (uploaded, persisted) = (up.uploaded, up.persisted);
            } else if up.uploaded.is_empty() {
                return Err(CacheError::BackendUnavailable(format!(
                    "no pack could be published: {}",
                    report.warnings.join("; ")
                )));
            } else {
                // Some packs of the rewrite are missing, so the packs it would replace must
                // stay in the chain. If it then overflows max_packs, dropping the oldest packs
                // would lose whatever only they held (the failed packs' blobs, and the action
                // results naming them), so keep the old chain whole and rewrite next flush.
                compact = false;
                report.compacted = false;
                partial_rewrite = true;
                if base.len() + up.uploaded.len() > max_packs {
                    report.warnings.push(
                        "the rewrite is incomplete and does not fit beside the existing packs; kept the existing chain"
                            .into(),
                    );
                    uploaded = Vec::new();
                    // Nothing of this run was published; rewrite_next re-lists local disk.
                } else {
                    uploaded = up.uploaded;
                    persisted.extend(up.persisted);
                }
            }
        } else {
            let up = self
                .upload_plan(
                    new_plan,
                    max_packs.saturating_sub(base.len()),
                    &persisted,
                    seq,
                    "",
                    &budget,
                    lim,
                    &mut report,
                )
                .await;
            if !up.failed.is_empty() && up.uploaded.is_empty() {
                return Err(CacheError::BackendUnavailable(format!(
                    "no pack could be published: {}",
                    report.warnings.join("; ")
                )));
            }
            retry |= !up.failed.is_empty();
            requeue = up.failed;
            requeue.extend(up.left);
            deferred.extend(up.held);
            persisted.extend(up.persisted);
            uploaded = up.uploaded;
        }
        let deferred: HashSet<_> = deferred.into_iter().collect();

        if uploaded.is_empty() && !compact && !degraded && (!force || unchanged) {
            // Nothing of ours to publish (e.g. only action results waiting for their outputs).
            report.blobs_pending = requeue.len() as u64;
            report.partial = report.packs_failed > 0 || !report.warnings.is_empty();
            return Ok(Published {
                requeue,
                report,
                keep: base,
                retry: retry || partial_rewrite,
                dropped,
                deferred,
                rewrite_next: partial_rewrite,
                persisted,
            });
        }

        let mut rewrite_next = false;
        // Anything not served any more must be found before the last read below.
        let (live, gone) = self.split_visible(std::mem::take(&mut base), &budget).await;
        base = live;
        if !gone.is_empty() {
            rewrite_next = true;
            report.incomplete =
                Some("a pack vanished during the flush; the next flush rewrites the cache".into());
        }
        dropped.extend(gone);

        // Packs peers published after our plan are newer than ours, so they are listed last.
        let mut late: Vec<PackRef> = Vec::new();
        let (mut attempt, mut rewrites) = (0u32, 0u32);
        let mut deferred = deferred;
        let written = loop {
            let listed: Vec<PackRef> = [&base, &uploaded, &late]
                .into_iter()
                .flatten()
                .cloned()
                .collect();
            let seen = self.foreign_packs(&listed, &mut dropped, true).await?;
            let overflows = listed.len() + seen.len() > max_packs;
            if (compact || overflows)
                && !seen.is_empty()
                && rewrites < MAX_REPUBLISH
                && !lim.past_cutoff(lim.margin * 2)
            {
                // A peer's pack must not outlive our rewrite (nor push the chain past
                // max_packs): fold it in and upload again.
                rewrites += 1;
                let to_absorb: Vec<PackRef> = if compact {
                    seen.clone()
                } else {
                    // Switching to a rewrite: the packs merged at plan time were never unpacked.
                    foreign.iter().chain(seen.iter()).cloned().collect()
                };
                let (absorbed, plan, d) = self.rewrite_plan(&to_absorb, &keep_ac).await?;
                deferred.extend(d);
                if !compact {
                    compact = true;
                    report.compacted = true;
                    dropped.extend(
                        base.iter()
                            .map(|p| p.key.clone())
                            .filter(|k| !foreign.iter().any(|f| f.key == *k)),
                    );
                }
                dropped.extend(absorbed.iter().cloned());
                base.retain(|p| !dropped.contains(&p.key));
                late.extend(seen.into_iter().filter(|p| !absorbed.contains(&p.key)));
                let tag = format!("c{rewrites}");
                let none = HashSet::new();
                let up = self
                    .upload_plan(plan, max_packs, &none, seq, &tag, &budget, lim, &mut report)
                    .await;
                requeue.extend(up.left.iter().cloned());
                deferred.extend(up.held.iter().cloned());
                if !up.failed.is_empty() || up.uploaded.is_empty() {
                    return Err(CacheError::BackendUnavailable(format!(
                        "rewrite after a concurrent publish failed: {}",
                        report.warnings.join("; ")
                    )));
                }
                (uploaded, persisted) = (up.uploaded, up.persisted);
                continue;
            }
            late.extend(seen);
            // The last read: nothing but the save may follow it.
            if let Newest::Valid(_, m) = self.newest_manifest().await? {
                for p in m.packs {
                    let known = [&base, &uploaded, &late]
                        .into_iter()
                        .flatten()
                        .any(|k| k.key == p.key);
                    if !known && !dropped.contains(&p.key) {
                        late.push(p);
                    }
                }
            }
            let listed: Vec<PackRef> = [&base, &uploaded, &late]
                .into_iter()
                .flatten()
                .cloned()
                .collect();
            let body = serde_json::to_vec(&Manifest {
                schema: MANIFEST_SCHEMA,
                packs: listed.clone(),
            })
            .map_err(|e| CacheError::Internal(e.to_string()))?;
            let mut key = Self::manifest_key(&self.cfg, seq, attempt);
            // Tells a pruner that every earlier pack is unreferenced by this manifest.
            if !uploaded.is_empty()
                && listed
                    .iter()
                    .all(|p| uploaded.iter().any(|u| u.key == p.key))
            {
                key.push_str(FULL_MANIFEST_SUFFIX);
            }
            let key = self.save_unique(&key, Payload::Bytes(&body)).await?;
            report.manifest_key = Some(key.clone());

            // A run that published between our read and our save can leave its manifest the
            // newest, hiding our packs: publish again, merged, a bounded number of times.
            let hidden = match self.newest_manifest().await? {
                Newest::Valid(matched, m) if matched != key => !listed
                    .iter()
                    .all(|p| m.packs.iter().any(|q| q.key == p.key)),
                _ => false,
            };
            if !hidden {
                break listed;
            }
            attempt += 1;
            if attempt > MAX_REPUBLISH || lim.past_cutoff(std::time::Duration::ZERO) {
                warn!(
                    "a concurrent run keeps hiding our manifest; rewriting everything next flush"
                );
                report.incomplete =
                    Some("a concurrent run kept publishing a manifest that hides ours".into());
                rewrite_next = true;
                break listed;
            }
        };
        let rewrite_next = rewrite_next || partial_rewrite;
        let requeue: Blobs = requeue
            .into_iter()
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        report.blobs_pending = requeue.len() as u64;
        report.partial = report.packs_failed > 0 || !report.warnings.is_empty();
        let report_incomplete = report.incomplete.is_some();
        Ok(Published {
            requeue,
            report,
            keep: written,
            retry: retry || rewrite_next || report_incomplete,
            dropped,
            deferred,
            rewrite_next,
            persisted,
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex as StdMutex;

    use tempfile::TempDir;

    use super::*;

    type FailPredicate = fn(&str) -> bool;

    /// In-memory stand-in: immutable keys, newest-prefix-match restore.
    #[derive(Default)]
    struct FakeTransport {
        entries: StdMutex<Vec<(String, Vec<u8>)>>,
        fail_restore: bool,
        /// Fail restores of pack entries only (the manifest lookup succeeds).
        fail_pack_restore: bool,
        /// Delay restores of keys containing this text, to force out-of-order completion.
        slow_key: Option<&'static str>,
        /// Delay every pack restore, on top of `slow_key`'s.
        restore_delay: Option<std::time::Duration>,
        /// Pack restores running now, and the most that ran at once.
        restoring: std::sync::atomic::AtomicUsize,
        most_restoring: std::sync::atomic::AtomicUsize,
        /// Saves of keys containing this text report success but are silently lost.
        lose_saves: Option<&'static str>,
        /// The next N `exists` probes of pack keys answer false, as a lagging service would.
        exists_misses: std::sync::atomic::AtomicUsize,
        /// Pack entries are served only this long after they were saved, as a lagging read
        /// side would (needs paused tokio time and a `save_delay` for time to pass).
        visible_after: Option<std::time::Duration>,
        /// Keys this selects are never served, though saved.
        never_visible: Option<fn(&str) -> bool>,
        saved_at: StdMutex<HashMap<String, tokio::time::Instant>>,
        /// The next N saves answer "already exists" without storing anything, as a retried
        /// `CreateCacheEntry` does after its first reply was lost.
        ghost_exists: std::sync::atomic::AtomicUsize,
        /// Saves of keys containing this text fail permanently, as a service refusing us would.
        fail_saves: StdMutex<Option<FailPredicate>>,
        /// Failures are transient (`BackendUnavailable`) instead of permanent (`Internal`).
        fail_transient: bool,
        /// HTTP status named by a permanent failure (default 403).
        fail_http: Option<u16>,
        /// Delay every save, to make a flush take measurable time.
        save_delay: Option<std::time::Duration>,
        /// Saves of keys containing this text take this long instead of `save_delay`.
        slow_save: Option<(&'static str, std::time::Duration)>,
        /// Every key a save was attempted for, failed or not.
        attempts: StdMutex<Vec<String>>,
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
            use std::sync::atomic::Ordering::SeqCst;
            let pack = key.contains("-pack-");
            if pack {
                let now = self.restoring.fetch_add(1, SeqCst) + 1;
                self.most_restoring.fetch_max(now, SeqCst);
            }
            if let Some(d) = self.restore_delay.filter(|_| pack) {
                tokio::time::sleep(d).await;
            }
            if self.slow_key.is_some_and(|s| key.contains(s)) {
                tokio::time::sleep(std::time::Duration::from_millis(80)).await;
            }
            if pack {
                self.restoring.fetch_sub(1, SeqCst);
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

        async fn exists(&self, key: &str) -> Result<bool, CacheError> {
            use std::sync::atomic::Ordering::SeqCst;
            if self.fail_restore {
                return Err(CacheError::BackendUnavailable("down".into()));
            }
            if self.never_visible.is_some_and(|n| n(key)) {
                return Ok(false);
            }
            if let Some(lag) = self.visible_after {
                let at = self.saved_at.lock().unwrap().get(key).copied();
                if key.contains("-pack-") && at.is_some_and(|t| t.elapsed() < lag) {
                    return Ok(false);
                }
            }
            let misses = self.exists_misses.load(SeqCst);
            if key.contains("-pack-") && misses > 0 {
                self.exists_misses.store(misses - 1, SeqCst);
                return Ok(false);
            }
            Ok(self.entries.lock().unwrap().iter().any(|(k, _)| k == key))
        }

        async fn save(&self, key: &str, data: Vec<u8>) -> Result<SaveOutcome, CacheError> {
            use std::sync::atomic::Ordering::SeqCst;
            self.attempts.lock().unwrap().push(key.to_string());
            let slow = self.slow_save.filter(|(s, _)| key.contains(s));
            if let Some(d) = slow.map(|(_, d)| d).or(self.save_delay) {
                tokio::time::sleep(d).await;
            }
            if let Some(fails) = *self.fail_saves.lock().unwrap() {
                if fails(key) {
                    return Err(if self.fail_transient {
                        CacheError::BackendUnavailable("CreateCacheEntry: HTTP 503".into())
                    } else {
                        CacheError::Internal(format!(
                            "CreateCacheEntry: HTTP {}",
                            self.fail_http.unwrap_or(403)
                        ))
                    });
                }
            }
            let ghosts = self.ghost_exists.load(SeqCst);
            if ghosts > 0 {
                self.ghost_exists.store(ghosts - 1, SeqCst);
                return Ok(SaveOutcome::AlreadyExists);
            }
            let mut e = self.entries.lock().unwrap();
            if e.iter().any(|(k, _)| k == key) {
                return Ok(SaveOutcome::AlreadyExists);
            }
            if self.lose_saves.is_some_and(|s| key.contains(s)) {
                return Ok(SaveOutcome::Saved);
            }
            e.push((key.to_string(), data));
            self.saved_at
                .lock()
                .unwrap()
                .insert(key.to_string(), tokio::time::Instant::now());
            Ok(SaveOutcome::Saved)
        }
    }

    fn cfg(dir: &TempDir, run: &str) -> PackConfig {
        PackConfig {
            prefix: "t".into(),
            root: dir.path().to_path_buf(),
            max_local_bytes: 1 << 30,
            eviction_policy: Default::default(),
            max_pack_bytes: 1 << 20,
            max_blob_bytes: 0,
            max_packs: 8,
            upload: true,
            sweep_unreachable: false,
            flush_deadline: std::time::Duration::ZERO,
            run_id: run.into(),
            compression_level: 3,
            compression_window_log: 0,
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
        let ac1 = put(&run1, EntryKind::AC, &ac_body("result-one")).await;
        let report = run1.flush().await.unwrap();
        // The action result rides in the last blob pack.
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
            ac_body("result-one")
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
    async fn a_blob_over_the_local_limit_is_rejected_and_the_rest_still_publishes() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        c.max_local_bytes = 1000;
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        let small = put(&b, EntryKind::CAS, &[1u8; 100]).await;
        let big = vec![2u8; 2000];
        let big_hash = format!("{:x}", Sha256::digest(&big));
        let r = b
            .put(
                EntryKind::CAS,
                &big_hash,
                big.len() as i64,
                Box::new(std::io::Cursor::new(big)),
            )
            .await;
        assert!(matches!(r, Err(CacheError::TooLarge { .. })), "{r:?}");
        assert!(read(&b, EntryKind::CAS, &small).await.is_some());
        assert!(read(&b, EntryKind::CAS, &big_hash).await.is_none());
        let report = b.flush().await.unwrap();
        assert!(!report.partial);
        assert!(t.count() > 0, "the surviving blob was not published");
    }

    #[test]
    fn a_blob_limit_above_the_local_store_is_flagged() {
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        assert!(c.blob_limit_warning().is_none());
        c.max_local_bytes = c.blob_limit() - 1;
        assert!(c.blob_limit_warning().is_some());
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
        c.max_packs = 2;
        let a = PackBackend::open(c, t.clone()).await.unwrap();
        let b = PackBackend::open(cfg(&dirs[1], "2-1"), t.clone())
            .await
            .unwrap();
        let ha = put(&a, EntryKind::CAS, b"from a").await;
        let hb = put(&b, EntryKind::CAS, b"from b").await;
        b.flush().await.unwrap();
        a.state.lock().await.force_compact = true; // max_packs >= 2: force the rewrite
        assert!(a.flush().await.unwrap().compacted);
        let c = PackBackend::open(cfg(&dirs[2], "3-1"), t.clone())
            .await
            .unwrap();
        assert!(read(&c, EntryKind::CAS, &ha).await.is_some());
        assert!(read(&c, EntryKind::CAS, &hb).await.is_some());
    }

    #[tokio::test(start_paused = true)]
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
            ..Default::default()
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

    /// An action result of one output, `len` bytes, that took `secs` to run, filed under `key`
    /// and last written `age_s` seconds ago.
    async fn put_timed_action(b: &PackBackend, key: &str, len: usize, secs: u64, age_s: u64) {
        let out = format!("{key}{}", "x".repeat(len - key.len()));
        let cas = put(b, EntryKind::CAS, out.as_bytes()).await;
        let mut ar = ActionResult::decode(action_result(&[(&cas, len as i64)]).as_slice()).unwrap();
        ar.execution_metadata = bazel_cache_proxy_disk::value::exec_metadata(secs * 1_000_000);
        put_ac(b, key, ar.encode_to_vec()).await;
        let at = std::time::SystemTime::now() - std::time::Duration::from_secs(age_s);
        for (kind, hash) in [("CAS", cas.as_str()), ("AC", key)] {
            std::fs::File::options()
                .write(true)
                .open(b.cfg.root.join(kind).join(hash))
                .unwrap()
                .set_modified(at)
                .unwrap();
        }
    }

    /// The trim a restore does must see which action is newest. The older actions tie on value,
    /// so only age decides here; with unequal values the policy may still drop a cheap newest one.
    #[tokio::test]
    async fn a_restore_over_budget_still_knows_which_action_is_newest() {
        let t = Arc::new(FakeTransport::default());
        let (d1, d2) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let publisher = PackBackend::open(cfg(&d1, "1-1"), t.clone()).await.unwrap();
        for i in 0..20 {
            let key = format!("{:064x}", 0x100 + i);
            put_timed_action(&publisher, &key, 10_000, 60, 3600 - i).await;
        }
        // Sorts first by hash, so only its age can put it last.
        let newest = format!("{:064x}", 1);
        put_timed_action(&publisher, &newest, 30_000, 1, 0).await;
        publisher.flush().await.unwrap();

        let mut c = cfg(&d2, "2-1");
        c.max_local_bytes = 220_000;
        c.upload = false;
        let consumer = PackBackend::open(c, t.clone()).await.unwrap();
        let kept = std::fs::read_dir(d2.path().join("AC")).unwrap().count();
        assert!(kept < 21, "the restore was meant to trim, kept {kept}");
        assert!(read(&consumer, EntryKind::AC, &newest).await.is_some());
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
    fn a_later_undated_pack_dates_a_repeated_entry_later() {
        let d = TempDir::new().unwrap();
        let h = "a".repeat(64);
        let pack = tar_zst(&[(&format!("ac/{h}"), &valid_ac())]);
        for n in 0..2 {
            let at = legacy_stamp(n);
            unpack_skipping(d.path(), pack.as_slice(), &HashSet::new(), at).unwrap();
        }
        let meta = std::fs::metadata(d.path().join("AC").join(&h)).unwrap();
        assert_eq!(meta.modified().unwrap(), legacy_stamp(1));
    }

    fn valid_ac() -> Vec<u8> {
        ActionResult {
            exit_code: 7,
            stdout_raw: noise(4096),
            ..Default::default()
        }
        .encode_to_vec()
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
            (&format!("ac/{bad_name}"), &valid_ac()),
        ]);
        let stats = unpack_skipping(
            dir.path(),
            pack.as_slice(),
            &HashSet::new(),
            std::time::UNIX_EPOCH,
        )
        .unwrap();
        assert_eq!((stats.written.len(), stats.rejected), (2, 3));
        assert!(dir.path().join("CAS").join(&good).exists());
        assert!(!dir.path().join("CAS").join(&bad_name).exists());
        assert!(dir.path().join("AC").join(&bad_name).exists());
        assert!(!dir.path().join("etc").exists());
    }

    #[tokio::test]
    async fn the_scratch_dir_is_empty_after_flushing_and_after_restoring() {
        let t = Arc::new(FakeTransport::default());
        let (d1, d2) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = PackBackend::open(cfg(&d1, "1-1"), t.clone()).await.unwrap();
        put(&a, EntryKind::CAS, b"scratch").await;
        a.flush().await.unwrap();
        let _b = PackBackend::open(cfg(&d2, "2-1"), t.clone()).await.unwrap();
        for d in [&d1, &d2] {
            let n = std::fs::read_dir(d.path().join(TMP_DIR)).map_or(0, |r| r.count());
            assert_eq!(n, 0, "leftover scratch files in {:?}", d.path());
        }
    }

    #[tokio::test]
    async fn a_crashed_runs_scratch_files_are_removed_on_open() {
        let d = TempDir::new().unwrap();
        let scratch = d.path().join(TMP_DIR);
        std::fs::create_dir_all(&scratch).unwrap();
        std::fs::write(scratch.join("stale.tmp"), b"x").unwrap();
        PackBackend::open(cfg(&d, "1-1"), Arc::new(FakeTransport::default()))
            .await
            .unwrap();
        assert!(!scratch.join("stale.tmp").exists());
    }

    #[test]
    fn a_pack_streams_through_files_and_a_two_gib_blob_limit_is_accepted() {
        let d = TempDir::new().unwrap();
        let body = noise(3 << 20);
        let hash = format!("{:x}", Sha256::digest(&body));
        std::fs::create_dir_all(d.path().join("CAS")).unwrap();
        std::fs::write(d.path().join("CAS").join(&hash), &body).unwrap();
        let out = d.path().join("pack");
        let (len, n) =
            build_pack(d.path(), &[(EntryKind::CAS, hash.clone())], &out, (3, 0)).unwrap();
        assert_eq!((n, len), (1, std::fs::metadata(&out).unwrap().len()));
        let dest = TempDir::new().unwrap();
        unpack_file(dest.path(), &out, std::time::UNIX_EPOCH).unwrap();
        assert_eq!(
            std::fs::read(dest.path().join("CAS").join(&hash)).unwrap(),
            body
        );
        assert_eq!(MAX_BLOB_BYTES_CAP, 2 << 30);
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
    async fn key_collision_is_published_under_a_fresh_key_not_lost() {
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
        // The second flush's keys collide, so it publishes under fresh suffixed keys and
        // nothing of either run is lost.
        b.flush().await.unwrap();
        assert!(b.state.lock().await.new_blobs.is_empty());
        let d3 = TempDir::new().unwrap();
        let c = PackBackend::open(cfg(&d3, "other"), t.clone())
            .await
            .unwrap();
        for data in [&b"a"[..], b"b"] {
            let h = format!("{:x}", Sha256::digest(data));
            assert!(read(&c, EntryKind::CAS, &h).await.is_some());
        }
    }

    #[tokio::test]
    async fn newer_ac_entry_wins_across_packs() {
        let t = Arc::new(FakeTransport::default());
        let key = "c".repeat(64);
        for (run, body) in [("1-1", "old"), ("2-1", "new")] {
            let d = TempDir::new().unwrap();
            let b = PackBackend::open(cfg(&d, run), t.clone()).await.unwrap();
            put_ac(&b, &key, ac_body(body)).await;
            b.flush().await.unwrap();
        }
        for _ in 0..5 {
            let d = TempDir::new().unwrap();
            let b = PackBackend::open(cfg(&d, "9-1"), t.clone()).await.unwrap();
            assert_eq!(read(&b, EntryKind::AC, &key).await.unwrap(), ac_body("new"));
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
            put_ac(&b, &key, ac_body(body)).await;
            b.flush().await.unwrap();
        }
        let slow = Arc::new(FakeTransport {
            entries: StdMutex::new(t.entries.lock().unwrap().clone()),
            slow_key: Some("-pack-1-1-"),
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "4-1"), slow).await.unwrap();
        assert_eq!(read(&b, EntryKind::AC, &key).await.unwrap(), ac_body("v3"));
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
            |c| c.max_blob_bytes = MAX_BLOB_BYTES_CAP + 1,
        ] {
            let mut c = cfg(&d, "1-1");
            mutate(&mut c);
            assert!(PackBackend::open(c, t.clone()).await.is_err());
        }
    }

    // ---- concurrency, healing and action-result safety ----

    fn ac_body(tag: &str) -> Vec<u8> {
        ActionResult {
            output_files: vec![bazel_cache_proxy_core::proto::reapi::OutputFile {
                path: tag.into(),
                digest: None,
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec()
    }

    async fn put_ac(b: &PackBackend, key: &str, body: Vec<u8>) {
        b.put(
            EntryKind::AC,
            key,
            body.len() as i64,
            Box::new(std::io::Cursor::new(body)),
        )
        .await
        .unwrap();
    }

    fn noise(n: usize) -> Vec<u8> {
        (0..n as u32)
            .map(|i| (i.wrapping_mul(2654435761) >> 24) as u8)
            .collect()
    }

    fn digest(h: &str, n: usize) -> Option<CasDigest> {
        Some(CasDigest {
            hash: h.into(),
            size_bytes: n as i64,
        })
    }

    /// `cfg`'s per-blob limit: `max_pack_bytes` (1 MiB) as `max_blob_bytes` is 0.
    const LIMIT: usize = 1 << 20;

    async fn survives<T: CacheTransport>(t: &Arc<T>, kind: EntryKind, hash: &str) -> bool {
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "z-1"), t.clone()).await.unwrap();
        read(&b, kind, hash).await.is_some()
    }

    #[tokio::test]
    async fn only_a_manifest_listing_nothing_older_is_marked_full() {
        let t = Arc::new(FakeTransport::default());
        let flush = |run: &'static str, data: &'static [u8], max_packs: usize| {
            let t = t.clone();
            async move {
                let d = TempDir::new().unwrap();
                let mut c = cfg(&d, run);
                c.max_packs = max_packs;
                let b = PackBackend::open(c, t).await.unwrap();
                put(&b, EntryKind::CAS, data).await;
                b.flush().await.unwrap().manifest_key.unwrap()
            }
        };
        let first = flush("1-1", b"first", 8).await;
        assert!(first.ends_with(FULL_MANIFEST_SUFFIX), "{first}");
        let appended = flush("2-1", b"second", 8).await;
        assert!(!appended.ends_with(FULL_MANIFEST_SUFFIX), "{appended}");
        // Over max_packs: the chain is rewritten into this flush's packs only.
        let rewritten = flush("3-1", b"third", 2).await;
        assert!(rewritten.ends_with(FULL_MANIFEST_SUFFIX), "{rewritten}");
    }

    fn newest_manifest_of(t: &FakeTransport) -> Manifest {
        let e = t.entries.lock().unwrap();
        let (_, d) = e
            .iter()
            .rev()
            .find(|(k, _)| k.contains("-manifest-"))
            .unwrap();
        serde_json::from_slice(d).unwrap()
    }

    fn seed(t: &FakeTransport, key: &str, data: Vec<u8>) {
        t.entries.lock().unwrap().push((key.into(), data));
    }

    fn seed_manifest(t: &FakeTransport, key: &str, packs: &[&str]) {
        let m = Manifest {
            schema: MANIFEST_SCHEMA,
            packs: packs
                .iter()
                .map(|k| PackRef {
                    key: (*k).into(),
                    bytes: 1,
                    blobs: 1,
                })
                .collect(),
        };
        seed(t, key, serde_json::to_vec(&m).unwrap());
    }

    /// Runs `a`'s flush with a hook that fires once a save of a key containing `pat` lands.
    struct HookTransport {
        inner: FakeTransport,
        hook: tokio::sync::Mutex<Option<(String, Arc<PackBackend>)>>,
    }

    #[async_trait]
    impl CacheTransport for HookTransport {
        async fn restore(
            &self,
            k: &str,
            p: &[String],
        ) -> Result<Option<RestoredEntry>, CacheError> {
            self.inner.restore(k, p).await
        }
        async fn exists(&self, k: &str) -> Result<bool, CacheError> {
            self.inner.exists(k).await
        }
        async fn save(&self, key: &str, data: Vec<u8>) -> Result<SaveOutcome, CacheError> {
            let out = self.inner.save(key, data).await?;
            let h = {
                let mut g = self.hook.lock().await;
                match g.as_ref() {
                    Some((pat, _)) if key.contains(pat.as_str()) => g.take(),
                    _ => None,
                }
            };
            if let Some((_, b)) = h {
                b.flush().await.unwrap();
            }
            Ok(out)
        }
    }

    type InjectAction = Box<dyn FnOnce(&FakeTransport) + Send>;

    /// Runs an action on the store right after a save of a key containing `pat` lands.
    struct InjectTransport {
        inner: FakeTransport,
        inject: StdMutex<Option<(String, InjectAction)>>,
    }

    #[async_trait]
    impl CacheTransport for InjectTransport {
        async fn restore(
            &self,
            k: &str,
            p: &[String],
        ) -> Result<Option<RestoredEntry>, CacheError> {
            self.inner.restore(k, p).await
        }
        async fn exists(&self, k: &str) -> Result<bool, CacheError> {
            self.inner.exists(k).await
        }
        async fn save(&self, key: &str, data: Vec<u8>) -> Result<SaveOutcome, CacheError> {
            let out = self.inner.save(key, data).await?;
            let hit = {
                let mut g = self.inject.lock().unwrap();
                match g.as_ref() {
                    Some((pat, _)) if key.contains(pat.as_str()) => g.take(),
                    _ => None,
                }
            };
            if let Some((_, act)) = hit {
                act(&self.inner);
            }
            Ok(out)
        }
    }

    #[tokio::test]
    async fn a_run_publishing_while_we_upload_our_pack_is_merged_not_orphaned() {
        let t = Arc::new(HookTransport {
            inner: FakeTransport::default(),
            hook: Default::default(),
        });
        let dirs: Vec<_> = (0..3).map(|_| TempDir::new().unwrap()).collect();
        let a = PackBackend::open(cfg(&dirs[0], "1-1"), t.clone())
            .await
            .unwrap();
        let b = Arc::new(
            PackBackend::open(cfg(&dirs[1], "2-1"), t.clone())
                .await
                .unwrap(),
        );
        let ha = put(&a, EntryKind::CAS, b"from a").await;
        let hb = put(&b, EntryKind::CAS, b"from b").await;
        // B runs to completion while A is uploading its pack.
        *t.hook.lock().await = Some(("-pack-1-1-".into(), b.clone()));
        a.flush().await.unwrap();
        let c = PackBackend::open(cfg(&dirs[2], "3-1"), t.clone())
            .await
            .unwrap();
        assert!(
            read(&c, EntryKind::CAS, &ha).await.is_some(),
            "A's blob lost"
        );
        assert!(
            read(&c, EntryKind::CAS, &hb).await.is_some(),
            "B's blob orphaned"
        );
    }

    #[tokio::test]
    async fn a_manifest_that_hides_ours_is_followed_by_a_merged_republish() {
        let t = Arc::new(InjectTransport {
            inner: FakeTransport::default(),
            inject: Default::default(),
        });
        let dirs: Vec<_> = (0..3).map(|_| TempDir::new().unwrap()).collect();
        let a = PackBackend::open(cfg(&dirs[0], "1-1"), t.clone())
            .await
            .unwrap();
        let b = PackBackend::open(cfg(&dirs[1], "2-1"), t.clone())
            .await
            .unwrap();
        let ha = put(&a, EntryKind::CAS, b"from a").await;
        let hb = put(&b, EntryKind::CAS, b"from b").await;
        b.flush().await.unwrap();
        let peer_pack = newest_manifest_of(&t.inner).packs[0].key.clone();
        // Right after A's manifest lands a slower peer's manifest, which lists only its own
        // packs (one of them already evicted), becomes the newest.
        let pk = peer_pack.clone();
        *t.inject.lock().unwrap() = Some((
            "-manifest-1-1-f1".into(),
            Box::new(move |inner| {
                seed_manifest(inner, "t-manifest-9-1-f1", &[&pk, "t-pack-ghost"]);
            }),
        ));
        a.flush().await.unwrap();
        let listed: Vec<_> = newest_manifest_of(&t.inner)
            .packs
            .into_iter()
            .map(|p| p.key)
            .collect();
        assert!(listed.contains(&peer_pack) && listed.iter().any(|k| k.contains("-pack-1-1-")));
        assert!(
            !listed.iter().any(|k| k.contains("ghost")),
            "merged a pack that is not served"
        );
        let c = PackBackend::open(cfg(&dirs[2], "3-1"), t.clone())
            .await
            .unwrap();
        assert!(read(&c, EntryKind::CAS, &ha).await.is_some());
        assert!(read(&c, EntryKind::CAS, &hb).await.is_some());
    }

    #[tokio::test]
    async fn concurrent_compactions_keep_the_chain_within_max_packs() {
        let t = Arc::new(FakeTransport::default());
        let mk = |d: &TempDir, run: &str| {
            let mut c = cfg(d, run);
            c.max_packs = 3;
            c
        };
        let sd = TempDir::new().unwrap();
        let s = PackBackend::open(mk(&sd, "0-1"), t.clone()).await.unwrap();
        let mut hashes = Vec::new();
        for i in 0..3 {
            hashes.push(put(&s, EntryKind::CAS, format!("seed{i}").as_bytes()).await);
            s.flush().await.unwrap();
        }
        assert_eq!(newest_manifest_of(&t).packs.len(), 3);
        let dirs: Vec<_> = (0..6).map(|_| TempDir::new().unwrap()).collect();
        let mut runs = Vec::new();
        for (i, d) in dirs.iter().enumerate() {
            runs.push(
                PackBackend::open(mk(d, &format!("{}-1", i + 1)), t.clone())
                    .await
                    .unwrap(),
            );
        }
        for (i, r) in runs.iter().enumerate() {
            hashes.push(put(r, EntryKind::CAS, format!("new{i}").as_bytes()).await);
            r.flush().await.unwrap();
        }
        let n = newest_manifest_of(&t).packs.len();
        assert!(n <= 3, "chain is {n}");
        for h in &hashes {
            assert!(
                survives(&t, EntryKind::CAS, h).await,
                "blob {h} lost in compaction"
            );
        }
    }

    #[tokio::test]
    async fn compaction_does_not_overwrite_a_newer_foreign_ac_with_our_stale_copy() {
        let t = Arc::new(FakeTransport::default());
        let key = "d".repeat(64);
        let sd = TempDir::new().unwrap();
        let s = PackBackend::open(cfg(&sd, "0-1"), t.clone()).await.unwrap();
        put_ac(&s, &key, ac_body("v1")).await;
        s.flush().await.unwrap();
        let (da, db) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let mut ca = cfg(&da, "1-1");
        ca.max_packs = 2;
        let a = PackBackend::open(ca, t.clone()).await.unwrap();
        let b = PackBackend::open(cfg(&db, "2-1"), t.clone()).await.unwrap();
        put_ac(&b, &key, ac_body("v2")).await;
        b.flush().await.unwrap();
        put(&a, EntryKind::CAS, b"x").await;
        a.state.lock().await.force_compact = true; // max_packs >= 2: force the rewrite
        assert!(a.flush().await.unwrap().compacted);
        let dc = TempDir::new().unwrap();
        let c = PackBackend::open(cfg(&dc, "3-1"), t.clone()).await.unwrap();
        assert_eq!(read(&c, EntryKind::AC, &key).await.unwrap(), ac_body("v2"));
    }

    #[tokio::test]
    async fn compaction_keeps_an_ac_this_run_wrote_over_a_concurrent_pack() {
        let t = Arc::new(FakeTransport::default());
        let key = "d".repeat(64);
        let (da, db) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let mut ca = cfg(&da, "1-1");
        ca.max_packs = 2;
        let a = PackBackend::open(ca, t.clone()).await.unwrap();
        let b = PackBackend::open(cfg(&db, "2-1"), t.clone()).await.unwrap();
        put_ac(&b, &key, ac_body("peer")).await;
        b.flush().await.unwrap();
        put_ac(&a, &key, ac_body("ours")).await;
        a.state.lock().await.force_compact = true; // max_packs >= 2: force the rewrite
        assert!(a.flush().await.unwrap().compacted);
        assert!(survives(&t, EntryKind::AC, &key).await);
        let dc = TempDir::new().unwrap();
        let c = PackBackend::open(cfg(&dc, "3-1"), t.clone()).await.unwrap();
        assert_eq!(
            read(&c, EntryKind::AC, &key).await.unwrap(),
            ac_body("ours")
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_restored_pack_evicted_mid_run_is_dropped_and_its_blobs_rewritten() {
        let t = Arc::new(FakeTransport::default());
        let sd = TempDir::new().unwrap();
        let s = PackBackend::open(cfg(&sd, "0-1"), t.clone()).await.unwrap();
        let seeded = put(&s, EntryKind::CAS, b"seed").await;
        s.flush().await.unwrap();
        let d = TempDir::new().unwrap();
        let a = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        t.entries
            .lock()
            .unwrap()
            .retain(|(k, _)| !k.contains("-pack-0-1-"));
        put(&a, EntryKind::CAS, b"new").await;
        a.flush().await.unwrap();
        let m = newest_manifest_of(&t);
        for p in &m.packs {
            assert!(
                t.entries.lock().unwrap().iter().any(|(k, _)| *k == p.key),
                "manifest names missing pack {}",
                p.key
            );
        }
        assert!(
            survives(&t, EntryKind::CAS, &seeded).await,
            "evicted pack's blob was not rewritten"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_pack_that_becomes_visible_after_a_few_probes_is_published() {
        let t = Arc::new(FakeTransport::default());
        t.exists_misses
            .store(3, std::sync::atomic::Ordering::SeqCst);
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let h = put(&b, EntryKind::CAS, b"x").await;
        assert_eq!(b.flush().await.unwrap().packs_uploaded, 1);
        assert!(survives(&t, EntryKind::CAS, &h).await);
    }

    #[tokio::test(start_paused = true)]
    async fn a_lag_longer_than_the_old_window_is_waited_out() {
        let t = Arc::new(FakeTransport::default());
        // The old schedule had five probes; six misses outlast it.
        t.exists_misses
            .store(6, std::sync::atomic::Ordering::SeqCst);
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let h = put(&b, EntryKind::CAS, b"x").await;
        let r = b.flush().await.unwrap();
        assert_eq!((r.packs_uploaded, r.packs_failed), (1, 0));
        assert!(survives(&t, EntryKind::CAS, &h).await);
    }

    #[tokio::test(start_paused = true)]
    async fn a_pack_invisible_for_the_whole_window_is_still_dropped_in_bounded_time() {
        let t = Arc::new(FakeTransport::default());
        t.exists_misses
            .store(usize::MAX, std::sync::atomic::Ordering::SeqCst);
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        put(&b, EntryKind::CAS, b"x").await;
        let t0 = tokio::time::Instant::now();
        let msg = format!("{:?}", b.flush().await);
        assert!(msg.contains("not visible"), "{msg}");
        assert!(t0.elapsed() <= VISIBILITY_BUDGET, "{:?}", t0.elapsed());
    }

    #[tokio::test(start_paused = true)]
    async fn evicted_published_packs_get_the_short_wait_not_the_long_one() {
        let t = Arc::new(FakeTransport::default());
        let sd = TempDir::new().unwrap();
        let s = PackBackend::open(cfg(&sd, "0-1"), t.clone()).await.unwrap();
        for i in 0..4 {
            put(&s, EntryKind::CAS, format!("seed{i}").as_bytes()).await;
            s.flush().await.unwrap();
        }
        let d = TempDir::new().unwrap();
        let a = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        t.entries
            .lock()
            .unwrap()
            .retain(|(k, _)| !k.contains("-pack-0-1-"));
        put(&a, EntryKind::CAS, b"new").await;
        let t0 = tokio::time::Instant::now();
        let r = a.flush().await.unwrap();
        assert_eq!(r.packs_failed, 0, "{:?}", r.warnings);
        // Four evicted packs: 4 x 1.85s short schedule; the long one would cost 31s (capped at 15s).
        assert!(
            t0.elapsed() < std::time::Duration::from_secs(10),
            "{:?}",
            t0.elapsed()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn many_packs_each_served_a_few_seconds_after_its_save_are_all_published() {
        // stapler-squad run 51301105935: 30 packs, each visible a few seconds after its save;
        // verifying each right after its save ran the shared budget dry and dropped 5.
        let t = Arc::new(FakeTransport {
            save_delay: Some(std::time::Duration::from_secs(1)),
            visible_after: Some(std::time::Duration::from_secs(4)),
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        c.max_packs = 40;
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        let hs = put_packs(&b, 30, &d, 9).await;
        let r = b.flush().await.unwrap();
        assert_eq!(
            (r.packs_uploaded, r.packs_failed),
            (30, 0),
            "{:?}",
            r.warnings
        );
        let (b2, _d2) = restored(&t, "2-1").await;
        for h in &hs {
            assert!(read(&b2, EntryKind::CAS, h).await.is_some());
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_visibility_wait_ends_before_the_cutoff_reserve() {
        let t = Arc::new(FakeTransport::default());
        t.exists_misses
            .store(usize::MAX, std::sync::atomic::Ordering::SeqCst);
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        put(&b, EntryKind::CAS, b"x").await;
        let start = tokio::time::Instant::now();
        // stop = 10s - 10s/4 = 7.5s, short of the 7.85s schedule.
        let _ = b
            .flush_by(Some(start + std::time::Duration::from_secs(10)))
            .await;
        let e = start.elapsed();
        assert!(
            e >= std::time::Duration::from_millis(7400)
                && e <= std::time::Duration::from_millis(7600),
            "{e:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn the_action_result_pack_may_wait_half_of_the_cutoff_reserve() {
        let t = Arc::new(FakeTransport {
            never_visible: Some(|k| k.contains("f1a-")),
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        // A full-size blob leaves no room in its pack, so the action result gets a pack of its own.
        put_with_acs(&b, &d, 1, 1, false).await;
        let start = tokio::time::Instant::now();
        // stop = 8s - 2s = 6s; the action-result pass may wait until 6s + (8s - 6s) / 2 = 7s.
        let _ = b
            .flush_by(Some(start + std::time::Duration::from_secs(8)))
            .await;
        let e = start.elapsed();
        assert!(
            e >= std::time::Duration::from_millis(6900)
                && e <= std::time::Duration::from_millis(7100),
            "{e:?}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn visibility_waits_draw_on_one_flush_wide_allowance() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let budget = Budget::new(None, None);
        // A key that is never served: the whole 7-probe schedule (7.85s) is slept and counted.
        let t0 = tokio::time::Instant::now();
        assert_eq!(
            b.wait_visible("t-pack-missing", &budget, budget.until(false))
                .await,
            Visibility::No
        );
        assert!(t0.elapsed() >= std::time::Duration::from_millis(7850));
        let left = budget.until(false) - tokio::time::Instant::now();
        assert!(
            left <= VISIBILITY_BUDGET - std::time::Duration::from_millis(7800),
            "{left:?}"
        );
        // What is left is shared with the next pass over already-published packs.
        budget.spend(std::time::Duration::from_secs(7));
        let t1 = tokio::time::Instant::now();
        let packs = vec![PackRef {
            key: "t-pack-gone".into(),
            bytes: 1,
            blobs: 1,
        }];
        let (_, gone) = b.split_visible(packs, &budget).await;
        assert_eq!(gone.len(), 1);
        assert!(
            t1.elapsed() < std::time::Duration::from_millis(200),
            "{:?}",
            t1.elapsed()
        );
    }

    #[tokio::test(start_paused = true)]
    async fn packs_that_fail_verification_without_succeeding_back_to_back_do_not_halt_the_upload() {
        let t = Arc::new(FakeTransport {
            never_visible: Some(|k| ["-f1-1", "-f1-3", "-f1-5"].iter().any(|s| k.ends_with(s))),
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        put_packs(&b, 8, &d, 5).await;
        let r = b.flush().await.unwrap();
        // The last pack is uploaded (not halted by three non-consecutive failures).
        assert_eq!(
            (r.packs_uploaded, r.packs_failed),
            (5, 3),
            "{:?}",
            r.warnings
        );
    }

    #[tokio::test(start_paused = true)]
    async fn three_packs_failing_verification_in_a_row_stop_the_action_result_upload() {
        let t = Arc::new(FakeTransport {
            never_visible: Some(|k| ["-f1-0", "-f1-1", "-f1-2"].iter().any(|s| k.ends_with(s))),
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        put_with_acs(&b, &d, 1, 4, false).await;
        // Saved packs are verified after all saves, so nothing is halted until the verdicts are in;
        // three misses in a row then keep the next (limited) pack from being tried at all.
        let e = b.flush().await.unwrap_err().to_string();
        assert!(e.contains("3 packs failed in a row"), "{e}");
        let tried: Vec<String> = t.attempts.lock().unwrap().clone();
        assert!(
            !tried
                .iter()
                .any(|k| k.ends_with("-f1-3") || k.contains("f1a-")),
            "{tried:?}"
        );
    }

    // ---- action results ----

    fn big_blob() -> (Vec<u8>, String) {
        let data = noise(LIMIT + 1);
        let h = format!("{:x}", Sha256::digest(&data));
        (data, h)
    }

    fn tree_with(root: &[(&str, usize)], child: &[(&str, usize)]) -> Vec<u8> {
        use bazel_cache_proxy_core::proto::reapi::{Directory, FileNode};
        let dir = |files: &[(&str, usize)]| Directory {
            files: files
                .iter()
                .map(|(h, n)| FileNode {
                    name: "f".into(),
                    digest: digest(h, *n),
                    is_executable: false,
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        Tree {
            root: Some(dir(root)),
            children: vec![dir(child)],
        }
        .encode_to_vec()
    }

    fn with_tree(tree: &[u8]) -> Vec<u8> {
        use bazel_cache_proxy_core::proto::reapi::OutputDirectory;
        ActionResult {
            output_directories: vec![OutputDirectory {
                path: "d".into(),
                tree_digest: digest(&format!("{:x}", Sha256::digest(tree)), tree.len()),
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec()
    }

    async fn flushed_with(
        setup: impl FnOnce(
            &PackBackend,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<String>> + '_>>,
    ) -> (Arc<FakeTransport>, Vec<String>, PackBackend) {
        let t = Arc::new(FakeTransport::default());
        let d = Box::leak(Box::new(TempDir::new().unwrap()));
        let b = PackBackend::open(cfg(d, "1-1"), t.clone()).await.unwrap();
        let acs = setup(&b).await;
        b.flush().await.unwrap();
        (t, acs, b)
    }

    #[tokio::test]
    async fn oversized_stdout_or_stderr_keeps_the_action_result_out_of_the_cache() {
        let (t, acs, _b) = flushed_with(|b| {
            Box::pin(async move {
                let (data, h) = big_blob();
                put(b, EntryKind::CAS, &data).await;
                let out = ActionResult {
                    stdout_digest: digest(&h, data.len()),
                    ..Default::default()
                };
                let err = ActionResult {
                    stderr_digest: digest(&h, data.len()),
                    ..Default::default()
                };
                let (o, e) = (out.encode_to_vec(), err.encode_to_vec());
                vec![
                    put_raw(b, EntryKind::AC, "out", o).await,
                    put_raw(b, EntryKind::AC, "err", e).await,
                    put_raw(b, EntryKind::AC, "fine", ac_body("fine")).await,
                ]
            })
        })
        .await;
        assert!(!survives(&t, EntryKind::AC, &acs[0]).await, "stdout");
        assert!(!survives(&t, EntryKind::AC, &acs[1]).await, "stderr");
        assert!(survives(&t, EntryKind::AC, &acs[2]).await);
    }

    #[tokio::test]
    async fn the_files_inside_an_output_tree_must_be_persistable_too() {
        let (t, acs, b) = flushed_with(|b| {
            Box::pin(async move {
                let (data, big_h) = big_blob();
                put(b, EntryKind::CAS, &data).await;
                let small = b"child file";
                let small_h = put(b, EntryKind::CAS, small).await;
                let mut acs = Vec::new();
                for (i, tree) in [
                    tree_with(&[(&small_h, small.len())], &[(&big_h, data.len())]), // child too big
                    tree_with(&[(&big_h, data.len())], &[]),                        // root too big
                    tree_with(&[(&small_h, small.len())], &[(&small_h, small.len())]), // fine
                ]
                .iter()
                .enumerate()
                {
                    put(b, EntryKind::CAS, tree).await;
                    acs.push(put_raw(b, EntryKind::AC, &format!("t{i}"), with_tree(tree)).await);
                }
                acs
            })
        })
        .await;
        assert!(
            !survives(&t, EntryKind::AC, &acs[0]).await,
            "oversized child file"
        );
        assert!(
            !survives(&t, EntryKind::AC, &acs[1]).await,
            "oversized root file"
        );
        assert!(survives(&t, EntryKind::AC, &acs[2]).await, "healthy tree");
        assert!(
            b.state.lock().await.new_blobs.is_empty(),
            "oversized is dropped, not retried"
        );
    }

    #[tokio::test]
    async fn an_undecodable_action_result_or_tree_is_not_persisted() {
        let (t, acs, b) = flushed_with(|b| {
            Box::pin(async move {
                let junk = vec![0xff, 0xff, 0xff];
                put(b, EntryKind::CAS, &junk).await;
                vec![
                    put_raw(b, EntryKind::AC, "junk-ac", junk.clone()).await,
                    put_raw(b, EntryKind::AC, "junk-tree", with_tree(&junk)).await,
                ]
            })
        })
        .await;
        assert!(
            !survives(&t, EntryKind::AC, &acs[0]).await,
            "a malformed action result would be rejected on every restore"
        );
        assert!(!survives(&t, EntryKind::AC, &acs[1]).await);
        assert!(b.state.lock().await.new_blobs.is_empty());
    }

    #[tokio::test]
    async fn a_blob_of_exactly_the_limit_is_persisted_one_byte_more_is_not() {
        let (t, acs, _b) = flushed_with(|b| {
            Box::pin(async move {
                let exact = noise(LIMIT);
                let eh = put(b, EntryKind::CAS, &exact).await;
                let (over, oh) = big_blob();
                put(b, EntryKind::CAS, &over).await;
                let ok = ActionResult {
                    stdout_digest: digest(&eh, LIMIT),
                    ..Default::default()
                };
                let bad = ActionResult {
                    stdout_digest: digest(&oh, LIMIT + 1),
                    ..Default::default()
                };
                vec![
                    eh,
                    put_raw(b, EntryKind::AC, "ok", ok.encode_to_vec()).await,
                    put_raw(b, EntryKind::AC, "bad", bad.encode_to_vec()).await,
                ]
            })
        })
        .await;
        assert!(
            survives(&t, EntryKind::CAS, &acs[0]).await,
            "blob at the limit"
        );
        assert!(
            survives(&t, EntryKind::AC, &acs[1]).await,
            "AC at the limit"
        );
        assert!(
            !survives(&t, EntryKind::AC, &acs[2]).await,
            "AC over the limit"
        );
    }

    #[tokio::test]
    async fn the_empty_blob_needs_no_local_copy() {
        let (t, acs, _b) = flushed_with(|b| {
            Box::pin(async move {
                let empty = format!("{:x}", Sha256::digest(b""));
                let r = ActionResult {
                    output_files: vec![output_file(&empty, 0)],
                    stdout_digest: digest(&empty, 0),
                    ..Default::default()
                };
                vec![put_raw(b, EntryKind::AC, "empty", r.encode_to_vec()).await]
            })
        })
        .await;
        assert!(survives(&t, EntryKind::AC, &acs[0]).await);
    }

    #[tokio::test]
    async fn an_action_result_whose_output_arrives_later_is_persisted_by_a_later_flush() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let out = b"late output";
        let out_h = format!("{:x}", Sha256::digest(out));
        let ac = put_raw(
            &b,
            EntryKind::AC,
            "a",
            action_result(&[(&out_h, out.len() as i64)]),
        )
        .await;
        let first = b.flush().await.unwrap();
        assert_eq!(
            (first.packs_uploaded, t.count()),
            (0, 0),
            "nothing to publish yet"
        );
        put(&b, EntryKind::CAS, out).await;
        assert_eq!(b.flush().await.unwrap().blobs_uploaded, 2);
        assert!(survives(&t, EntryKind::AC, &ac).await);
        assert!(survives(&t, EntryKind::CAS, &out_h).await);
    }

    #[tokio::test]
    async fn compaction_leaves_out_an_action_result_whose_output_is_not_local() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        c.max_packs = 2;
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        let first = put(&b, EntryKind::CAS, b"first").await;
        b.flush().await.unwrap();
        let second = put(&b, EntryKind::CAS, b"second").await;
        let ac = put_raw(
            &b,
            EntryKind::AC,
            "a",
            action_result(&[(&"e".repeat(64), 5)]),
        )
        .await;
        b.state.lock().await.force_compact = true; // max_packs >= 2: force the rewrite
        assert!(b.flush().await.unwrap().compacted);
        assert!(
            survives(&t, EntryKind::CAS, &first).await
                && survives(&t, EntryKind::CAS, &second).await
        );
        assert!(!survives(&t, EntryKind::AC, &ac).await);
        assert_eq!(
            b.state.lock().await.new_blobs.len(),
            1,
            "kept for a later flush"
        );
    }

    // ---- restore healing and foreign manifests ----

    /// A pack holding one good CAS blob and one that does not hash to its name.
    fn poisoned_pack() -> (Vec<u8>, String) {
        let good = format!("{:x}", Sha256::digest(b"salvage me"));
        let bad = "b".repeat(64);
        let pack = tar_zst(&[
            (&format!("cas/{good}"), b"salvage me"),
            (&format!("cas/{bad}"), b"poison"),
        ]);
        (pack, good)
    }

    #[tokio::test]
    async fn blobs_of_a_rejected_pack_are_republished_in_a_pack_of_their_own() {
        let t = Arc::new(FakeTransport::default());
        let (pack, good) = poisoned_pack();
        seed(&t, "t-pack-x-f1-0", pack);
        seed_manifest(&t, "t-manifest-x-f1", &["t-pack-x-f1-0"]);
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let r = b.flush().await.unwrap();
        assert_eq!(r.blobs_uploaded, 1);
        assert!(!newest_manifest_of(&t)
            .packs
            .iter()
            .any(|p| p.key == "t-pack-x-f1-0"));
        assert!(survives(&t, EntryKind::CAS, &good).await);
    }

    #[tokio::test]
    async fn a_dropped_pack_listed_by_a_newer_manifest_is_not_resurrected() {
        let t = Arc::new(FakeTransport::default());
        let (pack, _) = poisoned_pack();
        seed(&t, "t-pack-x-f1-0", pack);
        seed_manifest(&t, "t-manifest-x-f1", &["t-pack-x-f1-0"]);
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        // A slower peer that never saw the problem republishes the same chain.
        seed_manifest(&t, "t-manifest-y-f1", &["t-pack-x-f1-0"]);
        put(&b, EntryKind::CAS, b"fresh").await;
        b.flush().await.unwrap();
        assert!(!newest_manifest_of(&t)
            .packs
            .iter()
            .any(|p| p.key == "t-pack-x-f1-0"));
    }

    #[tokio::test]
    async fn a_foreign_pack_that_is_gone_is_not_merged() {
        let t = Arc::new(FakeTransport::default());
        let (da, db) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = PackBackend::open(cfg(&da, "1-1"), t.clone()).await.unwrap();
        let b = PackBackend::open(cfg(&db, "2-1"), t.clone()).await.unwrap();
        put(&b, EntryKind::CAS, b"peer").await;
        b.flush().await.unwrap();
        let peer_pack = newest_manifest_of(&t).packs[0].key.clone();
        t.entries.lock().unwrap().retain(|(k, _)| *k != peer_pack);
        put(&a, EntryKind::CAS, b"ours").await;
        a.flush().await.unwrap();
        assert!(!newest_manifest_of(&t)
            .packs
            .iter()
            .any(|p| p.key == peer_pack));
    }

    #[tokio::test]
    async fn a_pack_that_fails_to_unpack_forces_a_rewrite_even_with_nothing_new() {
        let t = Arc::new(FakeTransport::default());
        let (d1, d2, d3) = (
            TempDir::new().unwrap(),
            TempDir::new().unwrap(),
            TempDir::new().unwrap(),
        );
        let a = PackBackend::open(cfg(&d1, "1-1"), t.clone()).await.unwrap();
        put(&a, EntryKind::CAS, b"one").await;
        a.flush().await.unwrap();
        let b = PackBackend::open(cfg(&d2, "2-1"), t.clone()).await.unwrap();
        let h2 = put(&b, EntryKind::CAS, b"two").await;
        b.flush().await.unwrap();
        let first_pack = newest_manifest_of(&t).packs[0].key.clone();
        for (k, d) in t.entries.lock().unwrap().iter_mut() {
            if *k == first_pack {
                *d = b"not a zstd stream".to_vec();
            }
        }
        let c = PackBackend::open(cfg(&d3, "3-1"), t.clone()).await.unwrap();
        let r = c.flush().await.unwrap();
        assert!(r.skipped_reason.is_none(), "flush must not be skipped");
        assert!(r.compacted);
        let m = newest_manifest_of(&t);
        assert!(!m.packs.iter().any(|p| p.key == first_pack));
        assert!(survives(&t, EntryKind::CAS, &h2).await);
    }

    #[tokio::test]
    async fn a_manifest_of_an_unknown_schema_blocks_publishing_and_keeps_blobs_pending() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let a = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        seed(
            &t,
            "t-manifest-peer-f1",
            br#"{"schema":9,"packs":[]}"#.to_vec(),
        );
        put(&a, EntryKind::CAS, b"ours").await;
        assert!(a.flush().await.is_err());
        assert_eq!(t.count(), 1, "nothing may be published over it");
        assert_eq!(a.state.lock().await.new_blobs.len(), 1);
    }

    #[tokio::test]
    async fn an_unreadable_newer_manifest_is_superseded_not_a_permanent_block() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let a = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        seed(&t, "t-manifest-peer-f1", b"{trunc".to_vec());
        let h = put(&a, EntryKind::CAS, b"ours").await;
        a.flush().await.unwrap();
        assert_eq!(newest_manifest_of(&t).packs.len(), 1);
        assert!(survives(&t, EntryKind::CAS, &h).await);
    }

    #[tokio::test]
    async fn an_unreadable_manifest_at_open_starts_cold_and_heals() {
        let t = Arc::new(FakeTransport::default());
        seed(&t, "t-manifest-0-1-f1", b"{trunc".to_vec());
        let d = TempDir::new().unwrap();
        let a = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let h = put(&a, EntryKind::CAS, b"x").await;
        let r = a.flush().await.unwrap();
        assert!(r.skipped_reason.is_none() && r.compacted);
        assert!(survives(&t, EntryKind::CAS, &h).await);
        // And with nothing new to write the flush still republishes a readable manifest.
        let t2 = Arc::new(FakeTransport::default());
        seed(&t2, "t-manifest-0-1-f1", b"{trunc".to_vec());
        let d2 = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d2, "2-1"), t2.clone())
            .await
            .unwrap();
        assert!(b.flush().await.unwrap().manifest_key.is_some());
    }

    #[tokio::test(start_paused = true)]
    async fn a_pack_evicted_during_the_flush_is_left_out_and_the_next_flush_rewrites() {
        let t = Arc::new(InjectTransport {
            inner: FakeTransport::default(),
            inject: Default::default(),
        });
        let sd = TempDir::new().unwrap();
        let s = PackBackend::open(cfg(&sd, "0-1"), t.clone()).await.unwrap();
        let seeded = put(&s, EntryKind::CAS, b"seed").await;
        s.flush().await.unwrap();
        let d = TempDir::new().unwrap();
        let a = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        // The seed pack vanishes while A uploads its own, after the start-of-flush check.
        *t.inject.lock().unwrap() = Some((
            "-pack-1-1-".into(),
            Box::new(|inner| {
                inner
                    .entries
                    .lock()
                    .unwrap()
                    .retain(|(k, _)| !k.contains("-pack-0-1-"));
            }),
        ));
        put(&a, EntryKind::CAS, b"new").await;
        let r = a.flush().await.unwrap();
        assert!(r.incomplete.is_some(), "the vanished pack must be reported");
        assert!(newest_manifest_of(&t.inner)
            .packs
            .iter()
            .all(|p| !p.key.contains("-pack-0-1-")));
        let again = a.flush().await.unwrap();
        assert!(
            again.compacted,
            "the blobs only the vanished pack held must be rewritten"
        );
        assert!(survives(&t, EntryKind::CAS, &seeded).await);
    }

    #[tokio::test]
    async fn an_output_name_that_is_not_a_hash_cannot_point_at_another_local_file() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let other = put_raw(&b, EntryKind::AC, "other", ac_body("other")).await;
        let sneaky = ActionResult {
            output_files: vec![output_file(&format!("../AC/{other}"), 5)],
            ..Default::default()
        };
        let ac = put_raw(&b, EntryKind::AC, "sneaky", sneaky.encode_to_vec()).await;
        b.flush().await.unwrap();
        assert!(!survives(&t, EntryKind::AC, &ac).await);
    }

    #[tokio::test]
    async fn a_foreign_pack_that_cannot_be_absorbed_stays_listed_through_compaction() {
        let t = Arc::new(FakeTransport::default());
        let (da, db) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let mut ca = cfg(&da, "1-1");
        ca.max_packs = 2;
        let a = PackBackend::open(ca, t.clone()).await.unwrap();
        let b = PackBackend::open(cfg(&db, "2-1"), t.clone()).await.unwrap();
        put(&b, EntryKind::CAS, b"peer").await;
        b.flush().await.unwrap();
        let peer_pack = newest_manifest_of(&t).packs[0].key.clone();
        for (k, data) in t.entries.lock().unwrap().iter_mut() {
            if *k == peer_pack {
                *data = b"not a zstd stream".to_vec();
            }
        }
        put(&a, EntryKind::CAS, b"ours").await;
        a.state.lock().await.force_compact = true; // max_packs >= 2: force the rewrite
        assert!(a.flush().await.unwrap().compacted);
        assert!(newest_manifest_of(&t)
            .packs
            .iter()
            .any(|p| p.key == peer_pack));
    }

    /// Compaction unpacks peers' packs too: entries from an old-format peer pack must neither
    /// rank as new nor take the date away from a local copy.
    #[tokio::test]
    async fn absorbing_an_undated_pack_does_not_make_its_entries_new() {
        let t = Arc::new(FakeTransport::default());
        let dirs: Vec<_> = (0..3).map(|_| TempDir::new().unwrap()).collect();
        let mut ca = cfg(&dirs[0], "1-1");
        ca.max_packs = 2;
        let a = PackBackend::open(ca, t.clone()).await.unwrap();
        let b = PackBackend::open(cfg(&dirs[1], "2-1"), t.clone())
            .await
            .unwrap();
        let shared = put(&a, EntryKind::CAS, b"shared").await;
        let dated = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        std::fs::File::options()
            .write(true)
            .open(a.cfg.root.join("CAS").join(&shared))
            .unwrap()
            .set_modified(dated)
            .unwrap();
        put(&b, EntryKind::CAS, b"peer").await;
        b.flush().await.unwrap();
        let peer_pack = newest_manifest_of(&t).packs[0].key.clone();
        let legacy_only = format!("{:x}", Sha256::digest(b"legacy"));
        let legacy = tar_zst(&[
            (&format!("cas/{shared}"), b"shared"),
            (&format!("cas/{legacy_only}"), b"legacy"),
        ]);
        for (k, data) in t.entries.lock().unwrap().iter_mut() {
            if *k == peer_pack {
                data.clone_from(&legacy);
            }
        }
        a.state.lock().await.force_compact = true; // max_packs >= 2: force the rewrite
        assert!(a.flush().await.unwrap().compacted);

        // The rewrite persists what it saw, so a later restore shows the ages it recorded.
        let c = PackBackend::open(cfg(&dirs[2], "3-1"), t.clone())
            .await
            .unwrap();
        for root in [&a.cfg.root, &c.cfg.root] {
            let mtime = |h: &str| {
                let meta = std::fs::metadata(root.join("CAS").join(h)).unwrap();
                meta.modified().unwrap()
            };
            assert_eq!(mtime(&shared), dated);
            assert!(mtime(&legacy_only) < dated, "{:?}", mtime(&legacy_only));
        }
    }

    /// A transport that only implements the required methods.
    struct Minimal(FakeTransport);

    #[async_trait]
    impl CacheTransport for Minimal {
        async fn restore(
            &self,
            k: &str,
            p: &[String],
        ) -> Result<Option<RestoredEntry>, CacheError> {
            self.0.restore(k, p).await
        }
        async fn save(&self, k: &str, d: Vec<u8>) -> Result<SaveOutcome, CacheError> {
            self.0.save(k, d).await
        }
    }

    #[tokio::test]
    async fn the_default_exists_is_true_only_for_an_entry_that_restores() {
        let m = Minimal(FakeTransport::default());
        seed(&m.0, "have", vec![1]);
        assert!(m.exists("have").await.unwrap());
        assert!(!m.exists("missing").await.unwrap());
    }

    // ---- wire format (golden bytes) ----

    fn unhex(s: &str) -> Vec<u8> {
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect()
    }

    /// REAPI v2 `ActionResult`, encoded by hand from the upstream field numbers:
    /// output_files=2 {path=1, digest=2}, output_directories=3 {path=1, tree_digest=3},
    /// exit_code=4, stdout_raw=5, stdout_digest=6, stderr_raw=7, stderr_digest=8,
    /// execution_metadata=9 {worker=1, queued=2, worker_start=3, worker_completed=4,
    /// execution_start=7, execution_completed=8; each a Timestamp {seconds=1, nanos=2}}.
    /// Digests are 64x'1'..'4' with sizes 5, 20, 7, 9.
    const GOLDEN_ACTION_RESULT: &str =
        "124d0a0562696e2f6f12440a403131313131313131313131313131313131313131313131313131313131313131313131313131313131313131313131313131313131313131313131313131313110051a490a01641a440a4032323232323232323232323232323232323232323232323232323232323232323232323232323232323232323232323232323232323232323232323232323232101420032a036f757432440a403333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333333310073a0365727242440a403434343434343434343434343434343434343434343434343434343434343434343434343434343434343434343434343434343434343434343434343434343410094a360a02773112080880e2cfaa0610051a080881e2cfaa06100622080882e2cfaa0610073a080883e2cfaa06100842080884e2cfaa061009";

    /// REAPI v2 `Tree`: root=1 {files=1 {name=1, digest=2, is_executable=4, node_properties=6},
    /// directories=2 {name, digest}, symlinks=3, node_properties=5}, children=2.
    const GOLDEN_TREE: &str =
        "0ab6010a550a016112440a4035353535353535353535353535353535353535353535353535353535353535353535353535353535353535353535353535353535353535353535353535353535100b200132080a060a016b120176124b0a0373756212440a4036363636363636363636363636363636363636363636363636363636363636363636363636363636363636363636363636363636363636363636363636363636101e1a060a016c1201612a080a060a017812017912550a530a016212440a4037373737373737373737373737373737373737373737373737373737373737373737373737373737373737373737373737373737373737373737373737373737100d32080a060a016b120176";

    fn hash_of(c: char) -> String {
        c.to_string().repeat(64)
    }

    #[test]
    fn a_real_action_result_decodes_with_the_upstream_field_numbers() {
        let wire = unhex(GOLDEN_ACTION_RESULT);
        let r = ActionResult::decode(wire.as_slice()).unwrap();
        let d = |o: &Option<CasDigest>| {
            let d = o.as_ref().unwrap();
            (d.hash.clone(), d.size_bytes)
        };
        assert_eq!(d(&r.output_files[0].digest), (hash_of('1'), 5));
        assert_eq!(d(&r.output_directories[0].tree_digest), (hash_of('2'), 20));
        assert_eq!(d(&r.stdout_digest), (hash_of('3'), 7));
        assert_eq!(d(&r.stderr_digest), (hash_of('4'), 9));
        assert_eq!(
            (r.stdout_raw.as_slice(), r.stderr_raw.as_slice()),
            (&b"out"[..], &b"err"[..])
        );
        assert!(
            !r.execution_metadata.is_empty(),
            "execution_metadata must survive"
        );
        assert_eq!(r.encode_to_vec(), wire, "re-encoding must be lossless");
    }

    #[test]
    fn a_real_tree_decodes_with_the_upstream_field_numbers() {
        let t = Tree::decode(unhex(GOLDEN_TREE).as_slice()).unwrap();
        let root = t.root.unwrap();
        assert_eq!(root.files[0].digest.as_ref().unwrap().hash, hash_of('5'));
        assert!(root.files[0].is_executable);
        assert_eq!(root.directories.len(), 1);
        assert_eq!(
            t.children[0].files[0].digest.as_ref().unwrap().hash,
            hash_of('7')
        );
        assert_eq!(
            t.children[0].files[0].digest.as_ref().unwrap().size_bytes,
            13
        );
    }

    fn cas_file(root: &TempDir, hash: &str, len: usize) {
        let dir = root.path().join("CAS");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(hash), vec![7u8; len]).unwrap();
    }

    fn judge<'a>(root: &'a TempDir, max_blob: u64, persisted: &'a HashSet<String>) -> Judge<'a> {
        Judge {
            root: root.path(),
            max_blob,
            tree_cap: 1 << 10,
            persisted,
            tree_cache: Default::default(),
            strict: false,
        }
    }

    #[test]
    fn a_real_action_result_with_execution_metadata_is_judged_on_its_real_digests() {
        let wire = unhex(GOLDEN_ACTION_RESULT);
        let d = TempDir::new().unwrap();
        let tree = unhex(GOLDEN_TREE);
        std::fs::create_dir_all(d.path().join("CAS")).unwrap();
        std::fs::write(d.path().join("CAS").join(hash_of('2')), &tree).unwrap();
        let all: HashSet<String> = "13457".chars().map(hash_of).chain([hash_of('4')]).collect();
        assert_eq!(judge(&d, 1000, &all).verdict(&wire), AcVerdict::Persist);
        // The stdout digest is field 6: an oversized stdout blob must veto the result.
        cas_file(&d, &hash_of('3'), 2000);
        assert_eq!(judge(&d, 1000, &all).verdict(&wire), AcVerdict::Drop);
    }

    // ---- verdict details ----

    #[test]
    fn an_unservable_output_beats_a_missing_one_in_either_order() {
        let d = TempDir::new().unwrap();
        cas_file(&d, &hash_of('b'), 200); // over the 100-byte limit
        let none = HashSet::new();
        for outputs in [
            [(hash_of('a'), 5), (hash_of('b'), 200)],
            [(hash_of('b'), 200), (hash_of('a'), 5)],
        ] {
            let r = ActionResult {
                output_files: outputs.iter().map(|(h, n)| output_file(h, *n)).collect(),
                ..Default::default()
            };
            assert_eq!(
                judge(&d, 100, &none).verdict(&r.encode_to_vec()),
                AcVerdict::Drop
            );
        }
    }

    #[test]
    fn an_empty_tree_digest_is_never_read() {
        let d = TempDir::new().unwrap();
        let none = HashSet::new();
        let r = ActionResult {
            output_directories: vec![bazel_cache_proxy_core::proto::reapi::OutputDirectory {
                path: "d".into(),
                tree_digest: digest(&hash_of('e'), 0),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            judge(&d, 100, &none).verdict(&r.encode_to_vec()),
            AcVerdict::Persist
        );
    }

    #[test]
    fn action_results_sharing_a_tree_read_it_once() {
        let d = TempDir::new().unwrap();
        let tree = unhex(GOLDEN_TREE);
        std::fs::create_dir_all(d.path().join("CAS")).unwrap();
        let path = d.path().join("CAS").join(hash_of('2'));
        std::fs::write(&path, &tree).unwrap();
        let all: HashSet<String> = "157".chars().map(hash_of).collect();
        let j = judge(&d, 1000, &all);
        let wire = unhex(GOLDEN_ACTION_RESULT);
        // Stdout/stderr are persisted by hash, the Tree is the only file read.
        let mut r = ActionResult::decode(wire.as_slice()).unwrap();
        r.stdout_digest = None;
        r.stderr_digest = None;
        r.output_files.clear();
        let wire = r.encode_to_vec();
        assert_eq!(j.verdict(&wire), AcVerdict::Persist);
        std::fs::remove_file(&path).unwrap();
        // Without the memo this second result would find the Tree missing.
        assert_eq!(j.verdict(&wire), AcVerdict::Persist);
    }

    #[test]
    fn a_tree_that_cannot_be_read_back_is_retried_not_trusted() {
        let d = TempDir::new().unwrap();
        // A directory in the blob's place: it has metadata (so looks present) but no content.
        std::fs::create_dir_all(d.path().join("CAS").join(hash_of('c'))).unwrap();
        let none = HashSet::new();
        // A directory's reported size depends on the filesystem, so lift every size limit.
        let j = Judge {
            tree_cap: u64::MAX,
            ..judge(&d, u64::MAX, &none)
        };
        let r = ActionResult {
            output_directories: vec![bazel_cache_proxy_core::proto::reapi::OutputDirectory {
                path: "d".into(),
                tree_digest: digest(&hash_of('c'), 9),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(j.verdict(&r.encode_to_vec()), AcVerdict::Defer);
    }

    #[test]
    fn a_tree_blob_over_the_read_cap_is_not_read_and_vetoes_the_result() {
        let d = TempDir::new().unwrap();
        // A valid, file-less Tree padded (unknown field 15) past judge()'s 1 KiB read cap.
        let mut tree = vec![0x7a, 0xd0, 0x0f];
        tree.extend(vec![0u8; 2000]);
        std::fs::create_dir_all(d.path().join("CAS")).unwrap();
        std::fs::write(d.path().join("CAS").join(hash_of('c')), &tree).unwrap();
        let none = HashSet::new();
        let r = ActionResult {
            output_directories: vec![bazel_cache_proxy_core::proto::reapi::OutputDirectory {
                path: "d".into(),
                tree_digest: digest(&hash_of('c'), tree.len()),
                ..Default::default()
            }],
            ..Default::default()
        };
        assert_eq!(
            judge(&d, 1 << 20, &none).verdict(&r.encode_to_vec()),
            AcVerdict::Drop
        );
        let roomy = Judge {
            tree_cap: 1 << 20,
            ..judge(&d, 1 << 20, &none)
        };
        assert_eq!(roomy.verdict(&r.encode_to_vec()), AcVerdict::Persist);
    }

    #[test]
    fn an_output_inside_a_persisted_pack_counts_as_servable_even_if_evicted_locally() {
        let d = TempDir::new().unwrap();
        let r = ActionResult {
            output_files: vec![output_file(&hash_of('a'), 5)],
            ..Default::default()
        };
        let mut known = HashSet::new();
        assert_eq!(
            judge(&d, 100, &known).verdict(&r.encode_to_vec()),
            AcVerdict::Defer
        );
        known.insert(hash_of('a'));
        assert_eq!(
            judge(&d, 100, &known).verdict(&r.encode_to_vec()),
            AcVerdict::Persist
        );
    }

    #[tokio::test]
    async fn an_action_result_may_reference_a_blob_evicted_locally_but_persisted_earlier() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let h = put(&b, EntryKind::CAS, b"output").await;
        b.flush().await.unwrap();
        std::fs::remove_file(d.path().join("CAS").join(&h)).unwrap();
        let ac = put_raw(&b, EntryKind::AC, "a", action_result(&[(&h, 6)])).await;
        b.flush().await.unwrap();
        assert!(survives(&t, EntryKind::AC, &ac).await);
    }

    #[tokio::test]
    async fn a_deferred_action_result_is_forgotten_after_a_few_flushes() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        put_raw(
            &b,
            EntryKind::AC,
            "a",
            action_result(&[(&"e".repeat(64), 5)]),
        )
        .await;
        for _ in 0..MAX_DEFERRED_FLUSHES {
            b.flush().await.unwrap();
            assert_eq!(b.state.lock().await.new_blobs.len(), 1, "still waiting");
        }
        b.flush().await.unwrap();
        assert!(b.state.lock().await.new_blobs.is_empty(), "given up");
        assert_eq!(
            b.flush().await.unwrap().skipped_reason.as_deref(),
            Some("no new blobs")
        );
    }

    #[tokio::test]
    async fn compaction_requeues_a_restored_action_result_whose_output_is_missing() {
        let t = Arc::new(FakeTransport::default());
        let ac_hash = "a".repeat(64);
        let body = action_result(&[(&"e".repeat(64), 5)]);
        seed(
            &t,
            "t-pack-x-f1-0",
            tar_zst(&[(&format!("ac/{ac_hash}"), &body)]),
        );
        seed_manifest(&t, "t-manifest-x-f1", &["t-pack-x-f1-0"]);
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        c.max_packs = 2;
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        put(&b, EntryKind::CAS, b"new").await;
        b.state.lock().await.force_compact = true; // max_packs >= 2: force the rewrite
        assert!(b.flush().await.unwrap().compacted);
        assert!(b
            .state
            .lock()
            .await
            .new_blobs
            .contains(&(EntryKind::AC, ac_hash)));
    }

    // ---- mark and sweep ----

    fn sweep_cfg(d: &TempDir, run: &str) -> PackConfig {
        PackConfig {
            sweep_unreachable: true,
            ..cfg(d, run)
        }
    }

    /// Publishes: an action reaching two files, one by stdout and one through a tree, plus an
    /// orphan no action result names. Returns (reachable hashes, orphan hash).
    async fn publish_reachable_and_orphan(t: &Arc<FakeTransport>) -> (Vec<String>, String) {
        let d = TempDir::new().unwrap();
        let a = PackBackend::open(sweep_cfg(&d, "1-1"), t.clone())
            .await
            .unwrap();
        let out = put(&a, EntryKind::CAS, b"output file").await;
        let log = put(&a, EntryKind::CAS, b"stdout text").await;
        let leaf = put(&a, EntryKind::CAS, b"tree leaf").await;
        let tree = tree_with(&[(&leaf, 9)], &[]);
        let tree_h = put(&a, EntryKind::CAS, &tree).await;
        let orphan = put(&a, EntryKind::CAS, b"nobody names me").await;
        let ar = ActionResult {
            output_files: vec![output_file(&out, 11)],
            stdout_digest: digest(&log, 11),
            output_directories: vec![bazel_cache_proxy_core::proto::reapi::OutputDirectory {
                path: "d".into(),
                tree_digest: digest(&tree_h, tree.len()),
                ..Default::default()
            }],
            ..Default::default()
        };
        put_raw(&a, EntryKind::AC, "act", ar.encode_to_vec()).await;
        a.flush().await.unwrap();
        (vec![out, log, leaf, tree_h], orphan)
    }

    #[tokio::test]
    async fn opening_drops_blobs_no_action_result_reaches_and_the_rewrite_leaves_them_out() {
        let t = Arc::new(FakeTransport::default());
        let (reachable, orphan) = publish_reachable_and_orphan(&t).await;
        assert!(
            survives(&t, EntryKind::CAS, &orphan).await,
            "published by the first flush"
        );

        let d = TempDir::new().unwrap();
        let b = PackBackend::open(sweep_cfg(&d, "2-1"), t.clone())
            .await
            .unwrap();
        assert!(
            read(&b, EntryKind::CAS, &orphan).await.is_none(),
            "orphan still on local disk"
        );
        put(&b, EntryKind::CAS, b"new this run").await;
        b.state.lock().await.force_compact = true;
        let r = b.flush().await.unwrap();
        assert!(r.compacted);
        assert_eq!(r.blobs_swept, 1);

        assert!(
            !survives(&t, EntryKind::CAS, &orphan).await,
            "orphan left in the chain"
        );
        for h in &reachable {
            assert!(
                survives(&t, EntryKind::CAS, h).await,
                "reachable blob {h} lost"
            );
        }
    }

    #[tokio::test]
    async fn a_cas_only_blob_beside_action_results_is_swept_and_looks_like_a_plain_miss() {
        let t = Arc::new(FakeTransport::default());
        let (_, orphan) = publish_reachable_and_orphan(&t).await;
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(sweep_cfg(&d, "2-1"), t.clone())
            .await
            .unwrap();
        // Neither error: Bazel sees a missing blob and uploads it again.
        assert_eq!(b.contains(EntryKind::CAS, &orphan, -1).await.unwrap(), None);
        assert!(b.get(EntryKind::CAS, &orphan, -1).await.unwrap().is_none());
        let again = put(&b, EntryKind::CAS, b"nobody names me").await;
        assert_eq!(again, orphan);
        assert!(read(&b, EntryKind::CAS, &orphan).await.is_some());
    }

    #[tokio::test]
    async fn a_read_only_run_keeps_its_blobs() {
        let t = Arc::new(FakeTransport::default());
        let (_, orphan) = publish_reachable_and_orphan(&t).await;
        let d = TempDir::new().unwrap();
        let mut c = sweep_cfg(&d, "2-1");
        c.upload = false;
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        assert!(read(&b, EntryKind::CAS, &orphan).await.is_some());
    }

    #[tokio::test]
    async fn a_degraded_restore_is_not_swept() {
        let t = Arc::new(FakeTransport::default());
        let (pack, _) = poisoned_pack(); // one entry is rejected, so the restore is degraded
        let orphan = format!("{:x}", Sha256::digest(b"orphan"));
        let healthy = tar_zst(&[
            (&format!("ac/{}", "a".repeat(64)), &ac_body("x")),
            (&format!("cas/{orphan}"), b"orphan"),
        ]);
        seed(&t, "t-pack-x-f1-0", pack);
        seed(&t, "t-pack-x-f1-1", healthy.clone());
        seed_manifest(&t, "t-manifest-x-f1", &["t-pack-x-f1-0", "t-pack-x-f1-1"]);
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(sweep_cfg(&d, "1-1"), t.clone())
            .await
            .unwrap();
        assert!(read(&b, EntryKind::CAS, &orphan).await.is_some());
        // Same store, healthy restore: the orphan is swept.
        let t2 = Arc::new(FakeTransport::default());
        seed(&t2, "t-pack-x-f1-1", healthy);
        seed_manifest(&t2, "t-manifest-x-f1", &["t-pack-x-f1-1"]);
        let d2 = TempDir::new().unwrap();
        let b2 = PackBackend::open(sweep_cfg(&d2, "1-1"), t2).await.unwrap();
        assert!(read(&b2, EntryKind::CAS, &orphan).await.is_none());
    }

    #[tokio::test]
    async fn a_store_with_no_action_results_is_not_swept() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let a = PackBackend::open(sweep_cfg(&d, "1-1"), t.clone())
            .await
            .unwrap();
        let h = put(&a, EntryKind::CAS, b"cas only").await;
        a.flush().await.unwrap();
        let d2 = TempDir::new().unwrap();
        let b = PackBackend::open(sweep_cfg(&d2, "2-1"), t.clone())
            .await
            .unwrap();
        assert!(read(&b, EntryKind::CAS, &h).await.is_some());
    }

    #[tokio::test]
    async fn an_action_result_that_cannot_be_traced_disables_the_sweep() {
        let t = Arc::new(FakeTransport::default());
        // Its tree is not in the store, so the files it names are unknown.
        let ar = ActionResult {
            output_directories: vec![bazel_cache_proxy_core::proto::reapi::OutputDirectory {
                path: "d".into(),
                tree_digest: digest(&"e".repeat(64), 10),
                ..Default::default()
            }],
            ..Default::default()
        }
        .encode_to_vec();
        let orphan = format!("{:x}", Sha256::digest(b"orphan"));
        seed(
            &t,
            "t-pack-x-f1-0",
            tar_zst(&[
                (&format!("ac/{}", "a".repeat(64)), &ar),
                (&format!("cas/{orphan}"), b"orphan"),
            ]),
        );
        seed_manifest(&t, "t-manifest-x-f1", &["t-pack-x-f1-0"]);
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(sweep_cfg(&d, "1-1"), t.clone())
            .await
            .unwrap();
        assert!(read(&b, EntryKind::CAS, &orphan).await.is_some());
    }

    // ---- compression settings ----

    /// Compressible but not trivial: repeated records with a counter.
    fn compressible(n: usize) -> Vec<u8> {
        (0..n)
            .flat_map(|i| format!("record {i:08} some repeated text\n").into_bytes())
            .collect()
    }

    #[tokio::test]
    async fn packs_written_at_any_setting_restore_under_any_other() {
        let data = compressible(20_000);
        for (write, reader) in [
            ((3, 0), (19, 27)),
            ((19, 27), (3, 0)),
            ((9, 0), (3, 0)),
            ((15, 20), (1, 0)),
        ] {
            let t = Arc::new(FakeTransport::default());
            let (d1, d2) = (TempDir::new().unwrap(), TempDir::new().unwrap());
            let mut c = cfg(&d1, "1-1");
            (c.compression_level, c.compression_window_log) = write;
            let a = PackBackend::open(c, t.clone()).await.unwrap();
            let h = put(&a, EntryKind::CAS, &data).await;
            put(&a, EntryKind::AC, &ac_body("r")).await;
            a.flush().await.unwrap();
            let mut c = cfg(&d2, "2-1");
            (c.compression_level, c.compression_window_log) = reader;
            let b = PackBackend::open(c, t.clone()).await.unwrap();
            assert_eq!(
                read(&b, EntryKind::CAS, &h).await.unwrap(),
                data,
                "{write:?}"
            );
        }
    }

    #[test]
    fn a_pack_from_before_the_setting_unpacks() {
        // `tar_zst` builds what releases before `compression_level` wrote: no window, no long mode.
        let old = tar_zst(&[(&format!("cas/{:x}", Sha256::digest(b"x")), b"x")]);
        let d = TempDir::new().unwrap();
        let f = d.path().join("p");
        std::fs::write(&f, old).unwrap();
        assert_eq!(
            unpack_file(d.path(), &f, std::time::UNIX_EPOCH)
                .ok()
                .unwrap()
                .written
                .len(),
            1
        );
    }

    #[test]
    fn a_pack_built_with_a_long_window_unpacks_with_the_default_decoder() {
        let d = TempDir::new().unwrap();
        let data = compressible(60_000);
        let h = format!("{:x}", Sha256::digest(&data));
        let dir = d.path().join(EntryKind::CAS.path_segment());
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join(&h), &data).unwrap();
        let out = d.path().join("pack");
        build_pack(
            d.path(),
            &[(EntryKind::CAS, h.clone())],
            &out,
            (19, MAX_WINDOW_LOG),
        )
        .unwrap();
        let d2 = TempDir::new().unwrap();
        assert_eq!(
            unpack_file(d2.path(), &out, std::time::UNIX_EPOCH)
                .ok()
                .unwrap()
                .written
                .len(),
            1
        );
        assert_eq!(
            std::fs::read(d2.path().join(EntryKind::CAS.path_segment()).join(&h)).unwrap(),
            data
        );
    }

    #[tokio::test]
    async fn out_of_range_compression_settings_are_rejected() {
        for (level, win) in [(0, 0), (23, 0), (3, 9), (3, 28)] {
            let d = TempDir::new().unwrap();
            let mut c = cfg(&d, "1-1");
            (c.compression_level, c.compression_window_log) = (level, win);
            let err = PackBackend::open(c, Arc::new(FakeTransport::default())).await;
            assert!(
                matches!(err, Err(CacheError::Configuration(_))),
                "{level} {win}"
            );
        }
    }

    // ---- publish timing and errors ----

    #[tokio::test(start_paused = true)]
    async fn waiting_for_a_lagging_pack_really_sleeps_between_probes() {
        let t = Arc::new(FakeTransport::default());
        t.exists_misses
            .store(3, std::sync::atomic::Ordering::SeqCst);
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        put(&b, EntryKind::CAS, b"x").await;
        let t0 = tokio::time::Instant::now();
        b.flush().await.unwrap();
        assert!(t0.elapsed() >= std::time::Duration::from_millis(100 + 250 + 500));
    }

    #[tokio::test(start_paused = true)]
    async fn the_total_wait_for_vanished_packs_is_bounded() {
        let t = Arc::new(FakeTransport::default());
        let mk = |d: &TempDir, run: &str| {
            let mut c = cfg(d, run);
            c.max_packs = 20;
            c
        };
        let sd = TempDir::new().unwrap();
        let s = PackBackend::open(mk(&sd, "0-1"), t.clone()).await.unwrap();
        for i in 0..10 {
            put(&s, EntryKind::CAS, format!("seed{i}").as_bytes()).await;
            s.flush().await.unwrap();
        }
        let d = TempDir::new().unwrap();
        let a = PackBackend::open(mk(&d, "1-1"), t.clone()).await.unwrap();
        t.entries
            .lock()
            .unwrap()
            .retain(|(k, _)| !k.contains("-pack-0-1-"));
        put(&a, EntryKind::CAS, b"new").await;
        let t0 = tokio::time::Instant::now();
        a.flush().await.unwrap();
        // Each gone pack costs the 1.85s short schedule, never the 7.85s one.
        assert!(
            t0.elapsed() < VISIBILITY_BUDGET + std::time::Duration::from_secs(1),
            "{:?}",
            t0.elapsed()
        );
    }

    /// `exists` always fails.
    struct BrokenExists(FakeTransport);

    #[async_trait]
    impl CacheTransport for BrokenExists {
        async fn restore(
            &self,
            k: &str,
            p: &[String],
        ) -> Result<Option<RestoredEntry>, CacheError> {
            self.0.restore(k, p).await
        }
        async fn exists(&self, _: &str) -> Result<bool, CacheError> {
            Err(CacheError::BackendUnavailable("probe failed".into()))
        }
        async fn save(&self, k: &str, d: Vec<u8>) -> Result<SaveOutcome, CacheError> {
            self.0.save(k, d).await
        }
    }

    #[tokio::test]
    async fn a_failing_visibility_probe_does_not_abort_the_flush() {
        let t = Arc::new(BrokenExists(FakeTransport::default()));
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let h = put(&b, EntryKind::CAS, b"x").await;
        assert_eq!(b.flush().await.unwrap().packs_uploaded, 1);
        let e = TempDir::new().unwrap();
        let again = PackBackend::open(cfg(&e, "2-1"), t).await.unwrap();
        assert!(read(&again, EntryKind::CAS, &h).await.is_some());
    }

    // ---- reviewer scenarios: peers finishing inside our publish window ----

    /// Runs a peer's whole flush when `exists` is probed for `key` the `n`-th time.
    struct ExistsHook {
        inner: FakeTransport,
        key: StdMutex<Option<(String, usize)>>,
        peer: tokio::sync::Mutex<Option<Arc<PackBackend>>>,
    }

    #[async_trait]
    impl CacheTransport for ExistsHook {
        async fn restore(
            &self,
            k: &str,
            p: &[String],
        ) -> Result<Option<RestoredEntry>, CacheError> {
            self.inner.restore(k, p).await
        }
        async fn exists(&self, k: &str) -> Result<bool, CacheError> {
            let fire = {
                let mut g = self.key.lock().unwrap();
                match g.as_mut() {
                    Some((pat, n)) if k == pat => {
                        *n -= 1;
                        if *n == 0 {
                            g.take();
                            true
                        } else {
                            false
                        }
                    }
                    _ => false,
                }
            };
            if fire {
                let b = self.peer.lock().await.take().unwrap();
                b.flush().await.unwrap();
            }
            self.inner.exists(k).await
        }
        async fn save(&self, k: &str, d: Vec<u8>) -> Result<SaveOutcome, CacheError> {
            self.inner.save(k, d).await
        }
    }

    #[tokio::test]
    async fn a_peer_that_finishes_while_we_probe_our_packs_is_not_orphaned() {
        let t = Arc::new(ExistsHook {
            inner: FakeTransport::default(),
            key: Default::default(),
            peer: Default::default(),
        });
        let dirs: Vec<_> = (0..4).map(|_| TempDir::new().unwrap()).collect();
        let s = PackBackend::open(cfg(&dirs[0], "0-1"), t.clone())
            .await
            .unwrap();
        let hs = put(&s, EntryKind::CAS, b"seed").await;
        s.flush().await.unwrap();
        let seed_pack = newest_manifest_of(&t.inner).packs[0].key.clone();
        let a = PackBackend::open(cfg(&dirs[1], "1-1"), t.clone())
            .await
            .unwrap();
        let b = Arc::new(
            PackBackend::open(cfg(&dirs[2], "2-1"), t.clone())
                .await
                .unwrap(),
        );
        let ha = put(&a, EntryKind::CAS, b"from a").await;
        let hb = put(&b, EntryKind::CAS, b"from b").await;
        // The second probe of the seed pack is A's check just before it reads the manifest.
        *t.peer.lock().await = Some(b);
        *t.key.lock().unwrap() = Some((seed_pack, 2));
        a.flush().await.unwrap();
        assert!(t.key.lock().unwrap().is_none(), "hook did not fire");
        let c = PackBackend::open(cfg(&dirs[3], "3-1"), t.clone())
            .await
            .unwrap();
        for (h, who) in [(&hs, "seed"), (&ha, "A"), (&hb, "B")] {
            assert!(read(&c, EntryKind::CAS, h).await.is_some(), "{who} lost");
        }
    }

    /// Publishes a manifest naming only `peer_pack` after each of the first `limit` saves of
    /// run 1-1's manifests, so ours is hidden every time.
    struct HidingPeer {
        inner: FakeTransport,
        n: std::sync::atomic::AtomicUsize,
        limit: usize,
        peer_pack: StdMutex<String>,
    }

    #[async_trait]
    impl CacheTransport for HidingPeer {
        async fn restore(
            &self,
            k: &str,
            p: &[String],
        ) -> Result<Option<RestoredEntry>, CacheError> {
            self.inner.restore(k, p).await
        }
        async fn exists(&self, k: &str) -> Result<bool, CacheError> {
            self.inner.exists(k).await
        }
        async fn save(&self, k: &str, d: Vec<u8>) -> Result<SaveOutcome, CacheError> {
            let out = self.inner.save(k, d).await?;
            if k.contains("-manifest-1-1") {
                let n = self.n.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                if n < self.limit {
                    let pk = self.peer_pack.lock().unwrap().clone();
                    seed_manifest(&self.inner, &format!("t-manifest-9-{n}-f1"), &[&pk]);
                }
            }
            Ok(out)
        }
    }

    #[tokio::test]
    async fn giving_up_on_republishing_is_reported_and_the_next_flush_rewrites_everything() {
        let t = Arc::new(HidingPeer {
            inner: FakeTransport::default(),
            n: Default::default(),
            limit: MAX_REPUBLISH as usize + 1,
            peer_pack: Default::default(),
        });
        let dirs: Vec<_> = (0..3).map(|_| TempDir::new().unwrap()).collect();
        let b = PackBackend::open(cfg(&dirs[0], "2-1"), t.clone())
            .await
            .unwrap();
        put(&b, EntryKind::CAS, b"from b").await;
        b.flush().await.unwrap();
        *t.peer_pack.lock().unwrap() = newest_manifest_of(&t.inner).packs[0].key.clone();
        let a = PackBackend::open(cfg(&dirs[1], "1-1"), t.clone())
            .await
            .unwrap();
        let ha = put(&a, EntryKind::CAS, b"from a").await;
        let first = a.flush().await.unwrap();
        assert!(first.incomplete.is_some(), "the give-up must be visible");
        assert!(
            !survives(&t, EntryKind::CAS, &ha).await,
            "hidden at this point"
        );
        let second = a.flush().await.unwrap();
        assert!(second.skipped_reason.is_none() && second.compacted);
        assert!(
            survives(&t, EntryKind::CAS, &ha).await,
            "the retry must repair it"
        );
    }

    #[tokio::test]
    async fn a_peer_ac_published_during_our_compaction_upload_beats_our_stale_copy() {
        let t = Arc::new(HookTransport {
            inner: FakeTransport::default(),
            hook: Default::default(),
        });
        let key = "d".repeat(64);
        let dirs: Vec<_> = (0..4).map(|_| TempDir::new().unwrap()).collect();
        let s = PackBackend::open(cfg(&dirs[0], "0-1"), t.clone())
            .await
            .unwrap();
        put_ac(&s, &key, ac_body("v1")).await;
        s.flush().await.unwrap();
        let mut ca = cfg(&dirs[1], "1-1");
        ca.max_packs = 2;
        let a = PackBackend::open(ca, t.clone()).await.unwrap();
        let b = Arc::new(
            PackBackend::open(cfg(&dirs[2], "2-1"), t.clone())
                .await
                .unwrap(),
        );
        put_ac(&b, &key, ac_body("v2")).await;
        put(&a, EntryKind::CAS, b"x").await;
        *t.hook.lock().await = Some(("-pack-1-1-".into(), b.clone()));
        a.state.lock().await.force_compact = true; // max_packs >= 2: force the rewrite
        assert!(a.flush().await.unwrap().compacted);
        let c = PackBackend::open(cfg(&dirs[3], "3-1"), t.clone())
            .await
            .unwrap();
        assert_eq!(read(&c, EntryKind::AC, &key).await.unwrap(), ac_body("v2"));
    }

    #[tokio::test]
    async fn a_peer_pack_published_during_our_compaction_upload_is_folded_in() {
        let t = Arc::new(HookTransport {
            inner: FakeTransport::default(),
            hook: Default::default(),
        });
        let dirs: Vec<_> = (0..3).map(|_| TempDir::new().unwrap()).collect();
        let mut ca = cfg(&dirs[0], "1-1");
        ca.max_packs = 2;
        let a = PackBackend::open(ca, t.clone()).await.unwrap();
        let mut cb = cfg(&dirs[1], "2-1");
        cb.max_packs = 2;
        let b = Arc::new(PackBackend::open(cb, t.clone()).await.unwrap());
        let ha = put(&a, EntryKind::CAS, b"a").await;
        let hb = put(&b, EntryKind::CAS, b"b").await;
        *t.hook.lock().await = Some(("-pack-1-1-".into(), b.clone()));
        a.state.lock().await.force_compact = true; // max_packs >= 2: force the rewrite
        a.flush().await.unwrap();
        let n = newest_manifest_of(&t.inner).packs.len();
        assert!(n <= 2, "chain {n} > max_packs 2");
        assert!(survives(&t, EntryKind::CAS, &ha).await && survives(&t, EntryKind::CAS, &hb).await);
    }

    #[tokio::test]
    async fn blobs_restored_from_a_pack_stay_servable_after_local_eviction() {
        let t = Arc::new(FakeTransport::default());
        let (d1, d2) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = PackBackend::open(cfg(&d1, "1-1"), t.clone()).await.unwrap();
        let h = put(&a, EntryKind::CAS, b"output").await;
        a.flush().await.unwrap();
        let b = PackBackend::open(cfg(&d2, "2-1"), t.clone()).await.unwrap();
        std::fs::remove_file(d2.path().join("CAS").join(&h)).unwrap();
        let ac = put_raw(&b, EntryKind::AC, "a", action_result(&[(&h, 6)])).await;
        b.flush().await.unwrap();
        assert!(survives(&t, EntryKind::AC, &ac).await);
    }

    /// 100 actions of two 2 KiB outputs each, published by one run. Returns their AC keys.
    async fn publish_hundred_actions(t: &Arc<FakeTransport>) -> Vec<String> {
        let d = TempDir::new().unwrap();
        let a = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let mut acs = Vec::new();
        for i in 0..100 {
            let o1 = put(
                &a,
                EntryKind::CAS,
                format!("out1-{i}").repeat(300).as_bytes(),
            )
            .await;
            let o2 = put(
                &a,
                EntryKind::CAS,
                format!("out2-{i}").repeat(300).as_bytes(),
            )
            .await;
            let n = format!("out1-{i}").len() as i64 * 300;
            let ac = action_result(&[(&o1, n), (&o2, n)]);
            acs.push(put_raw(&a, EntryKind::AC, &format!("action-{i}"), ac).await);
        }
        a.flush().await.unwrap();
        acs
    }

    #[tokio::test]
    async fn a_restore_larger_than_the_local_limit_keeps_whole_actions_instead_of_collapsing() {
        let t = Arc::new(FakeTransport::default());
        let acs = publish_hundred_actions(&t).await;
        // The cold set is about 100 * 4 KiB; the local store holds about 60% of it.
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "2-1");
        c.max_local_bytes = 240 << 10;
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        // Ordinary traffic after the restore must not evict the restored action results first.
        for i in 0..5 {
            put(
                &b,
                EntryKind::CAS,
                format!("fresh-{i}").repeat(100).as_bytes(),
            )
            .await;
        }
        let mut served = 0;
        for ac in &acs {
            if read(&b, EntryKind::AC, ac).await.is_some() {
                served += 1;
            }
        }
        assert!(
            served >= 40,
            "only {served} of 100 action results served after a partial restore"
        );
    }

    /// Runs a peer's whole flush right after the `n`-th manifest lookup returns (with the
    /// state from before the peer ran), as a peer finishing in the gap would.
    struct AfterManifestRead {
        inner: FakeTransport,
        left: StdMutex<usize>,
        busy: std::sync::atomic::AtomicBool,
        peer: tokio::sync::Mutex<Option<Arc<PackBackend>>>,
    }

    #[async_trait]
    impl CacheTransport for AfterManifestRead {
        async fn restore(
            &self,
            k: &str,
            p: &[String],
        ) -> Result<Option<RestoredEntry>, CacheError> {
            use std::sync::atomic::Ordering::SeqCst;
            let out = self.inner.restore(k, p).await?;
            let manifest_lookup = k.contains("-manifest-") && !p.is_empty();
            if manifest_lookup && !self.busy.load(SeqCst) {
                let fire = {
                    let mut n = self.left.lock().unwrap();
                    *n = n.saturating_sub(1);
                    *n == 0
                };
                if fire {
                    if let Some(b) = self.peer.lock().await.take() {
                        self.busy.store(true, SeqCst);
                        b.flush().await.unwrap();
                        self.busy.store(false, SeqCst);
                    }
                }
            }
            Ok(out)
        }
        async fn exists(&self, k: &str) -> Result<bool, CacheError> {
            self.inner.exists(k).await
        }
        async fn save(&self, k: &str, d: Vec<u8>) -> Result<SaveOutcome, CacheError> {
            self.inner.save(k, d).await
        }
    }

    #[tokio::test]
    async fn a_peer_finishing_right_after_our_verified_read_is_caught_by_the_last_read() {
        let t = Arc::new(AfterManifestRead {
            inner: FakeTransport::default(),
            left: StdMutex::new(2), // 1 = planning read, 2 = the verified read in the merge loop
            busy: Default::default(),
            peer: Default::default(),
        });
        let dirs: Vec<_> = (0..3).map(|_| TempDir::new().unwrap()).collect();
        let a = PackBackend::open(cfg(&dirs[0], "1-1"), t.clone())
            .await
            .unwrap();
        let b = Arc::new(
            PackBackend::open(cfg(&dirs[1], "2-1"), t.clone())
                .await
                .unwrap(),
        );
        let ha = put(&a, EntryKind::CAS, b"from a").await;
        let hb = put(&b, EntryKind::CAS, b"from b").await;
        *t.left.lock().unwrap() = 2;
        *t.peer.lock().await = Some(b);
        a.flush().await.unwrap();
        assert!(t.peer.lock().await.is_none(), "peer did not run");
        assert!(survives(&t, EntryKind::CAS, &ha).await);
        assert!(
            survives(&t, EntryKind::CAS, &hb).await,
            "peer orphaned by the read-save gap"
        );
    }

    #[tokio::test]
    async fn switching_to_a_rewrite_late_still_covers_the_packs_merged_at_plan_time() {
        let t = Arc::new(HookTransport {
            inner: FakeTransport::default(),
            hook: Default::default(),
        });
        let mk = |d: &TempDir, run: &str| {
            let mut c = cfg(d, run);
            c.max_packs = 3;
            c
        };
        let dirs: Vec<_> = (0..6).map(|_| TempDir::new().unwrap()).collect();
        let s = PackBackend::open(mk(&dirs[0], "0-1"), t.clone())
            .await
            .unwrap();
        let hs = put(&s, EntryKind::CAS, b"seed").await;
        s.flush().await.unwrap();
        let a = PackBackend::open(mk(&dirs[1], "1-1"), t.clone())
            .await
            .unwrap();
        let b = PackBackend::open(mk(&dirs[2], "2-1"), t.clone())
            .await
            .unwrap();
        let d = Arc::new(
            PackBackend::open(mk(&dirs[3], "4-1"), t.clone())
                .await
                .unwrap(),
        );
        let (hb, hd, ha) = (
            put(&b, EntryKind::CAS, b"from b").await,
            put(&d, EntryKind::CAS, b"from d").await,
            put(&a, EntryKind::CAS, b"from a").await,
        );
        b.flush().await.unwrap(); // merged by A at plan time
        *t.hook.lock().await = Some(("-pack-1-1-".into(), d)); // arrives during A's upload
        let r = a.flush().await.unwrap();
        assert!(r.compacted, "the chain would pass max_packs");
        assert_eq!(
            newest_manifest_of(&t.inner).packs.len(),
            1,
            "a full rewrite is one chain entry"
        );
        for (h, who) in [(&hs, "seed"), (&hb, "B"), (&hd, "D"), (&ha, "A")] {
            assert!(survives(&t, EntryKind::CAS, h).await, "{who} lost");
        }
    }
    fn pack_keys(t: &FakeTransport) -> Vec<String> {
        let e = t.entries.lock().unwrap();
        e.iter()
            .filter(|(k, _)| k.contains("-pack-"))
            .map(|(k, _)| k.clone())
            .collect()
    }

    fn scratch_leftovers(d: &TempDir) -> Vec<String> {
        let mut v = vec![];
        for sub in ["CAS", "AC", TMP_DIR] {
            if let Ok(rd) = std::fs::read_dir(d.path().join(sub)) {
                for e in rd.flatten() {
                    let n = e.file_name().to_string_lossy().into_owned();
                    if sub == TMP_DIR || n.ends_with(".tmp") {
                        v.push(format!("{sub}/{n}"));
                    }
                }
            }
        }
        v
    }

    /// Two runs, each publishing one blob in its own pack.
    async fn two_pack_world() -> (Arc<FakeTransport>, String, String) {
        let t = Arc::new(FakeTransport::default());
        let (d1, d2) = (TempDir::new().unwrap(), TempDir::new().unwrap());
        let a = PackBackend::open(cfg(&d1, "1-1"), t.clone()).await.unwrap();
        let ha = put(&a, EntryKind::CAS, b"blob-a").await;
        a.flush().await.unwrap();
        let b = PackBackend::open(cfg(&d2, "2-1"), t.clone()).await.unwrap();
        let hb = put(&b, EntryKind::CAS, b"blob-b").await;
        b.flush().await.unwrap();
        (t, ha, hb)
    }

    #[tokio::test]
    async fn a_truncated_pack_is_dropped_and_leaves_no_scratch() {
        let (t, _ha, hb) = two_pack_world().await;
        let k = pack_keys(&t)
            .into_iter()
            .find(|k| k.contains("-pack-1-1-"))
            .unwrap();
        for (kk, d) in t.entries.lock().unwrap().iter_mut() {
            if *kk == k {
                d.truncate(d.len() / 2);
            }
        }
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "3-1"), t.clone()).await.unwrap();
        {
            let st = b.state.lock().await;
            assert!(st.degraded && st.force_compact && st.dropped.contains(&k));
            assert!(!st.restore_unsafe);
        }
        assert!(read(&b, EntryKind::CAS, &hb).await.is_some());
        assert_eq!(scratch_leftovers(&d), Vec::<String>::new());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_local_io_error_while_unpacking_keeps_the_pack_and_blocks_publishing() {
        use std::os::unix::fs::PermissionsExt;
        let (t, _ha, _hb) = two_pack_world().await;
        let d = TempDir::new().unwrap();
        let cas = d.path().join("CAS");
        std::fs::create_dir_all(&cas).unwrap();
        std::fs::set_permissions(&cas, std::fs::Permissions::from_mode(0o555)).unwrap();
        // Root ignores directory permissions, so only assert when the write really fails.
        let writable = std::fs::write(cas.join("probe"), b"x").is_ok();
        let b = PackBackend::open(cfg(&d, "3-1"), t.clone()).await.unwrap();
        std::fs::set_permissions(&cas, std::fs::Permissions::from_mode(0o755)).unwrap();
        if writable {
            return;
        }
        let st = b.state.lock().await;
        assert!(st.restore_unsafe, "a local failure must block publishing");
        assert!(
            st.dropped.is_empty() && !st.force_compact && !st.degraded,
            "a good pack must not be dropped for a local failure: {:?}",
            st.dropped
        );
    }

    #[test]
    fn a_flipped_bit_in_a_pack_is_caught_by_the_checksum() {
        let d = TempDir::new().unwrap();
        let ac = valid_ac();
        let h = "c".repeat(64);
        std::fs::create_dir_all(d.path().join("AC")).unwrap();
        std::fs::write(d.path().join("AC").join(&h), &ac).unwrap();
        let out = d.path().join("pack");
        build_pack(d.path(), &[(EntryKind::AC, h.clone())], &out, (3, 0)).unwrap();
        let mut bytes = std::fs::read(&out).unwrap();
        let mid = bytes.len() / 2;
        bytes[mid] ^= 0x01;
        std::fs::write(&out, &bytes).unwrap();
        let dest = TempDir::new().unwrap();
        let r = unpack_file(dest.path(), &out, std::time::UNIX_EPOCH);
        assert!(matches!(r, Err(UnpackError::Corrupt(_))), "{r:?}");
        assert!(!dest.path().join("AC").join(&h).exists());
    }

    #[test]
    fn an_action_result_that_does_not_decode_is_rejected_on_unpack() {
        let d = TempDir::new().unwrap();
        let h = "d".repeat(64);
        let pack = tar_zst(&[(&format!("ac/{h}"), &[0xff, 0xff, 0xff])]);
        let stats = unpack_skipping(
            d.path(),
            pack.as_slice(),
            &HashSet::new(),
            std::time::UNIX_EPOCH,
        )
        .unwrap();
        assert_eq!((stats.written.len(), stats.rejected), (0, 1));
        assert!(!d.path().join("AC").join(&h).exists());
        assert!(scratch_leftovers(&d).is_empty());
    }

    #[test]
    fn hostile_archive_entries_never_escape_the_cache_root() {
        let mut raw = Vec::new();
        {
            let mut b = tar::Builder::new(&mut raw);
            let names = [
                "cas/../../../evil".to_string(),
                format!("/abs/{}", "e".repeat(64)),
                format!("cas/{}/..", "9".repeat(60)),
                format!("cas//{}", "9".repeat(64)),
            ];
            for name in names {
                let mut hd = tar::Header::new_gnu();
                let n = &mut hd.as_old_mut().name;
                n.fill(0);
                n[..name.len()].copy_from_slice(name.as_bytes());
                hd.set_size(1);
                hd.set_mode(0o644);
                hd.set_cksum();
                b.append(&hd, &b"x"[..]).unwrap();
            }
            let mut hd = tar::Header::new_gnu();
            hd.set_entry_type(tar::EntryType::Symlink);
            hd.set_size(0);
            hd.set_path(format!("cas/{}", "a".repeat(64))).unwrap();
            hd.set_link_name("/etc/passwd").unwrap();
            hd.set_cksum();
            b.append(&hd, std::io::empty()).unwrap();
            b.finish().unwrap();
        }
        let z = zstd::encode_all(raw.as_slice(), 1).unwrap();
        let out = TempDir::new().unwrap();
        let s = unpack_skipping(
            out.path(),
            z.as_slice(),
            &HashSet::new(),
            std::time::UNIX_EPOCH,
        )
        .unwrap();
        assert!(s.written.is_empty(), "{:?}", s.written);
        assert!(!out.path().parent().unwrap().join("evil").exists());
    }

    struct HangSave;

    #[async_trait]
    impl CacheTransport for HangSave {
        async fn restore(
            &self,
            _: &str,
            _: &[String],
        ) -> Result<Option<RestoredEntry>, CacheError> {
            Ok(None)
        }
        async fn save(&self, _: &str, _: Vec<u8>) -> Result<SaveOutcome, CacheError> {
            std::future::pending().await
        }
        async fn save_file(&self, _: &str, _: &Path) -> Result<SaveOutcome, CacheError> {
            std::future::pending().await
        }
        async fn exists(&self, _: &str) -> Result<bool, CacheError> {
            Ok(false)
        }
    }

    #[tokio::test]
    async fn a_flush_cancelled_mid_upload_leaves_no_scratch_and_the_next_flush_works() {
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), Arc::new(HangSave))
            .await
            .unwrap();
        put(&b, EntryKind::CAS, b"x").await;
        let r = tokio::time::timeout(std::time::Duration::from_millis(300), b.flush()).await;
        assert!(r.is_err());
        assert_eq!(scratch_leftovers(&d), Vec::<String>::new());
    }

    #[tokio::test]
    async fn a_create_whose_reply_was_lost_is_published_under_a_fresh_key() {
        let t = Arc::new(FakeTransport::default());
        t.ghost_exists.store(1, std::sync::atomic::Ordering::SeqCst);
        let d = TempDir::new().unwrap();
        let a = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let h = put(&a, EntryKind::CAS, b"payload").await;
        a.flush().await.unwrap();
        assert!(
            pack_keys(&t).iter().any(|k| k.ends_with("-a1")),
            "{:?}",
            pack_keys(&t)
        );
        let d2 = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d2, "2-1"), t.clone()).await.unwrap();
        assert!(read(&b, EntryKind::CAS, &h).await.is_some());
    }

    #[tokio::test]
    async fn a_key_that_keeps_existing_fails_the_flush_and_keeps_the_blobs_pending() {
        let t = Arc::new(FakeTransport::default());
        t.ghost_exists
            .store(99, std::sync::atomic::Ordering::SeqCst);
        let d = TempDir::new().unwrap();
        let a = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        put(&a, EntryKind::CAS, b"payload").await;
        assert!(a.flush().await.is_err());
        assert_eq!(a.state.lock().await.new_blobs.len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn restore_downloads_packs_concurrently_but_applies_them_in_order() {
        let t = Arc::new(FakeTransport::default());
        let key = "d".repeat(64);
        let mut hashes = Vec::new();
        for i in 0..6 {
            let d = TempDir::new().unwrap();
            let a = PackBackend::open(cfg(&d, &format!("{i}-1")), t.clone())
                .await
                .unwrap();
            hashes.push(put(&a, EntryKind::CAS, format!("blob-{i}").as_bytes()).await);
            put_ac(&a, &key, ac_body(&format!("v{i}"))).await;
            a.flush().await.unwrap();
        }
        // The oldest pack takes 100 ms and the rest 20 ms, so those fetched with it finish first.
        let slow = Arc::new(FakeTransport {
            entries: StdMutex::new(t.entries.lock().unwrap().clone()),
            restore_delay: Some(std::time::Duration::from_millis(20)),
            slow_key: Some("-pack-0-1-"),
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "9-1"), slow.clone())
            .await
            .unwrap();
        for h in &hashes {
            assert!(read(&b, EntryKind::CAS, h).await.is_some());
        }
        assert_eq!(read(&b, EntryKind::AC, &key).await.unwrap(), ac_body("v5"));
        // The pack about to be applied, plus a full window behind it.
        let most = slow
            .most_restoring
            .load(std::sync::atomic::Ordering::SeqCst);
        assert_eq!(most, RESTORE_CONCURRENCY + 1);
    }

    #[test]
    fn a_pack_naming_one_entry_twice_unpacks_without_leaving_staging_files() {
        let d = TempDir::new().unwrap();
        let h = "e".repeat(64);
        let pack = tar_zst(&[
            (&format!("ac/{h}"), &valid_ac()),
            (&format!("ac/{h}"), &valid_ac()),
        ]);
        let stats = unpack_skipping(
            d.path(),
            pack.as_slice(),
            &HashSet::new(),
            std::time::UNIX_EPOCH,
        )
        .unwrap();
        assert_eq!(stats.rejected, 0);
        assert!(d.path().join("AC").join(&h).exists());
        assert!(
            scratch_leftovers(&d).is_empty(),
            "{:?}",
            scratch_leftovers(&d)
        );
    }

    #[test]
    fn a_failed_unpack_leaves_no_staging_files() {
        let d = TempDir::new().unwrap();
        let mut pack = tar_zst(&[(&format!("ac/{}", "f".repeat(64)), &valid_ac())]);
        pack.truncate(pack.len() / 2);
        assert!(unpack_skipping(
            d.path(),
            pack.as_slice(),
            &HashSet::new(),
            std::time::UNIX_EPOCH
        )
        .is_err());
        assert!(scratch_leftovers(&d).is_empty());
        assert!(!d.path().join("AC").join("f".repeat(64)).exists());
    }

    #[test]
    fn an_action_result_above_the_read_cap_is_dropped_not_read() {
        let d = TempDir::new().unwrap();
        let h = "a".repeat(64);
        std::fs::create_dir_all(d.path().join("AC")).unwrap();
        let f = std::fs::File::create(d.path().join("AC").join(&h)).unwrap();
        f.set_len(TREE_READ_CAP + 1).unwrap(); // sparse
        let persisted = HashSet::new();
        let j = judge(&d, 1 << 20, &persisted);
        let (kept, deferred) = triage_ac(&j, vec![(EntryKind::AC, h)]);
        assert!(kept.is_empty() && deferred.is_empty());
    }

    // ---- flush degrades instead of failing ----

    /// `n` distinct 1 MiB blobs (one pack each at `cfg`'s pack size); mtimes ascend with `i`.
    async fn put_packs(b: &PackBackend, n: usize, dir: &TempDir, salt: u8) -> Vec<String> {
        let mut out = Vec::new();
        for i in 0..n {
            let mut data = noise(LIMIT);
            data[0] = salt;
            data[1] = i as u8;
            let h = put(b, EntryKind::CAS, &data).await;
            let f = std::fs::File::options()
                .write(true)
                .open(dir.path().join("CAS").join(&h))
                .unwrap();
            f.set_modified(
                std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_000_000 + i as u64),
            )
            .unwrap();
            out.push(h);
        }
        out
    }

    async fn restored(t: &Arc<FakeTransport>, run: &str) -> (PackBackend, TempDir) {
        let d = TempDir::new().unwrap();
        (PackBackend::open(cfg(&d, run), t.clone()).await.unwrap(), d)
    }

    #[tokio::test]
    async fn a_failing_pack_is_skipped_and_the_rest_is_published_with_a_warning() {
        let t = Arc::new(FakeTransport::default());
        *t.fail_saves.lock().unwrap() = Some(|k| k.contains("-f1-1"));
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let hs = put_packs(&b, 4, &d, 1).await; // newest is hs[3]
        let r = b.flush().await.expect("a partial flush is not an error");
        assert!(r.partial, "{r:?}");
        assert_eq!(
            (r.packs_uploaded, r.packs_failed, r.blobs_pending),
            (3, 1, 1)
        );
        assert!(r.manifest_key.is_some());
        assert!(r.warnings.iter().any(|w| w.contains("-f1-1")), "{r:?}");

        // Newest first: the failed pack is the second-newest blob; the others are published.
        let (b2, _d2) = restored(&t, "2-1").await;
        assert!(read(&b2, EntryKind::CAS, &hs[3]).await.is_some());
        assert!(
            read(&b2, EntryKind::CAS, &hs[2]).await.is_none(),
            "the failed pack"
        );
        assert!(read(&b2, EntryKind::CAS, &hs[1]).await.is_some());
        assert!(read(&b2, EntryKind::CAS, &hs[0]).await.is_some());

        // The failed blobs stay pending and go out once the service accepts them.
        *t.fail_saves.lock().unwrap() = None;
        let r2 = b.flush().await.unwrap();
        assert_eq!((r2.blobs_uploaded, r2.partial), (1, false), "{r2:?}");
        let (b3, _d3) = restored(&t, "3-1").await;
        for h in &hs {
            assert!(read(&b3, EntryKind::CAS, h).await.is_some());
        }
    }

    #[tokio::test]
    async fn a_service_that_refuses_every_pack_is_an_error_and_loses_nothing() {
        let t = Arc::new(FakeTransport::default());
        *t.fail_saves.lock().unwrap() = Some(|k| k.contains("-pack-"));
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let hs = put_packs(&b, 2, &d, 2).await;
        let e = b.flush().await.unwrap_err();
        assert!(matches!(e, CacheError::BackendUnavailable(_)), "{e:?}");
        assert!(e.to_string().contains("403"), "{e}");
        *t.fail_saves.lock().unwrap() = None;
        assert_eq!(b.flush().await.unwrap().blobs_uploaded, 2);
        let (b2, _d2) = restored(&t, "2-1").await;
        for h in &hs {
            assert!(read(&b2, EntryKind::CAS, h).await.is_some());
        }
    }

    #[tokio::test]
    async fn uploading_stops_after_a_run_of_failed_packs() {
        let t = Arc::new(FakeTransport::default());
        // Pack 0 succeeds, every later one fails.
        *t.fail_saves.lock().unwrap() = Some(|k| k.contains("-pack-") && !k.ends_with("-f1-0"));
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        put_packs(&b, 8, &d, 3).await;
        let r = b.flush().await.unwrap();
        let tried = t
            .attempts
            .lock()
            .unwrap()
            .iter()
            .filter(|k| k.contains("-pack-"))
            .count();
        // Packs already in flight when the streak trips still finish.
        let max = MAX_CONSECUTIVE_PACK_FAILURES as usize + UPLOAD_CONCURRENCY - 1;
        assert!(
            (1 + MAX_CONSECUTIVE_PACK_FAILURES as usize..=1 + max).contains(&tried),
            "{tried} {r:?}"
        );
        assert_eq!(
            (r.packs_uploaded, r.packs_failed, r.blobs_pending),
            (1, tried as u64 - 1, 7)
        );
        assert!(r.warnings.iter().any(|w| w.contains("in a row")), "{r:?}");
    }

    #[tokio::test]
    async fn the_flush_deadline_publishes_what_was_uploaded_in_time() {
        let t = Arc::new(FakeTransport {
            save_delay: Some(std::time::Duration::from_millis(60)),
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        c.flush_deadline = std::time::Duration::from_millis(100);
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        put_packs(&b, 8, &d, 4).await;
        let r = b.flush().await.unwrap();
        assert!(r.partial && r.manifest_key.is_some(), "{r:?}");
        assert!(r.packs_uploaded >= 1 && r.packs_uploaded < 8, "{r:?}");
        assert_eq!(r.blobs_pending, 8 - r.blobs_uploaded);
        assert!(r.warnings.iter().any(|w| w.contains("deadline")), "{r:?}");
    }

    #[tokio::test]
    async fn a_cold_store_bigger_than_max_packs_publishes_the_newest_packs() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        c.max_packs = 2;
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        let hs = put_packs(&b, 5, &d, 5).await;
        let r = b
            .flush()
            .await
            .expect("exceeding max_packs must not fail the flush");
        assert!(r.partial && r.compacted, "{r:?}");
        assert_eq!((r.packs_uploaded, r.blobs_pending), (2, 3), "{r:?}");
        assert!(newest_manifest_of(&t).packs.len() <= 2);
        let (b2, _d2) = restored(&t, "2-1").await;
        assert!(read(&b2, EntryKind::CAS, &hs[4]).await.is_some());
        assert!(read(&b2, EntryKind::CAS, &hs[3]).await.is_some());
        assert!(
            read(&b2, EntryKind::CAS, &hs[0]).await.is_none(),
            "the oldest is left out"
        );
    }

    #[tokio::test]
    async fn a_partly_failed_rewrite_keeps_the_packs_it_would_have_replaced() {
        let t = Arc::new(FakeTransport::default());
        let (b1, d1) = restored(&t, "1-1").await;
        let old = put_packs(&b1, 1, &d1, 6).await;
        b1.flush().await.unwrap();
        let first_pack = newest_manifest_of(&t).packs[0].key.clone();

        let d2 = TempDir::new().unwrap();
        let b2 = PackBackend::open(cfg(&d2, "2-1"), t.clone()).await.unwrap();
        let fresh = put_packs(&b2, 2, &d2, 7).await;
        b2.state.lock().await.force_compact = true;
        *t.fail_saves.lock().unwrap() = Some(|k| k.contains("-f1-0"));
        let r = b2.flush().await.unwrap();
        assert!(r.partial && !r.compacted, "{r:?}");
        let m = newest_manifest_of(&t);
        assert!(
            m.packs.iter().any(|p| p.key == first_pack),
            "the old pack must stay listed while the rewrite is incomplete: {m:?}"
        );

        // The next flush retries the whole rewrite and everything is there afterwards.
        *t.fail_saves.lock().unwrap() = None;
        let r2 = b2.flush().await.unwrap();
        assert!(r2.compacted && !r2.partial, "{r2:?}");
        let (b3, _d3) = restored(&t, "3-1").await;
        for h in old.iter().chain(&fresh) {
            assert!(read(&b3, EntryKind::CAS, h).await.is_some());
        }
    }

    /// Adds `n` 1 MiB blobs, each named by an action result, to `b`; `fresh` makes them the
    /// newest local blobs so a rewrite uploads them first.
    async fn put_with_acs(
        b: &PackBackend,
        dir: &TempDir,
        salt: u8,
        n: usize,
        fresh: bool,
    ) -> (Vec<String>, Vec<String>) {
        let blobs = put_packs(b, n, dir, salt).await;
        if fresh {
            for h in &blobs {
                std::fs::File::options()
                    .write(true)
                    .open(dir.path().join("CAS").join(h))
                    .unwrap()
                    .set_modified(std::time::SystemTime::now())
                    .unwrap();
            }
        }
        let mut acs = Vec::new();
        for (i, h) in blobs.iter().enumerate() {
            let seed = format!("ac-{salt}-{i}");
            acs.push(put_raw(b, EntryKind::AC, &seed, action_result(&[(h, LIMIT as i64)])).await);
        }
        (blobs, acs)
    }

    /// Reproduces the stapler-squad collapse: a rewrite with one failed pack used to list its
    /// partial packs beside the oldest-first remainder of the old chain, losing what only the
    /// dropped packs held (here a blob and the action result naming it).
    #[tokio::test]
    async fn an_incomplete_rewrite_that_overflows_keeps_the_existing_chain() {
        let t = Arc::new(FakeTransport::default());
        let mut c1 = cfg(&TempDir::new().unwrap(), "1-1");
        c1.max_packs = 6;
        let d1 = TempDir::new().unwrap();
        c1.root = d1.path().to_path_buf();
        let b1 = PackBackend::open(c1, t.clone()).await.unwrap();
        let (old_blobs, old_acs) = put_with_acs(&b1, &d1, 1, 3, false).await;
        b1.flush().await.unwrap();
        let old_chain: Vec<String> = newest_manifest_of(&t)
            .packs
            .iter()
            .map(|p| p.key.clone())
            .collect();

        let d2 = TempDir::new().unwrap();
        let mut c2 = cfg(&d2, "2-1");
        c2.max_packs = 6;
        let b2 = PackBackend::open(c2, t.clone()).await.unwrap();
        let (new_blobs, _) = put_with_acs(&b2, &d2, 2, 2, true).await;
        // Chunk 3 (the fourth newest) holds an old blob.
        *t.fail_saves.lock().unwrap() = Some(|k| k.contains("-f1-3"));
        let r = b2.flush().await.unwrap();
        assert!(r.partial && !r.compacted, "{r:?}");

        let new_chain: Vec<String> = newest_manifest_of(&t)
            .packs
            .iter()
            .map(|p| p.key.clone())
            .collect();
        assert_eq!(new_chain, old_chain, "the old chain must be kept whole");
        let (b3, _d3) = restored(&t, "3-1").await;
        for h in &old_acs {
            assert!(
                read(&b3, EntryKind::AC, h).await.is_some(),
                "action result lost"
            );
        }
        for h in &old_blobs {
            assert!(read(&b3, EntryKind::CAS, h).await.is_some(), "blob lost");
        }

        // The run's own data is offered again: once the service recovers it is published.
        *t.fail_saves.lock().unwrap() = None;
        b2.flush().await.unwrap();
        let (b4, _d4) = restored(&t, "4-1").await;
        for h in new_blobs.iter().chain(&old_blobs) {
            assert!(
                read(&b4, EntryKind::CAS, h).await.is_some(),
                "blob lost after recovery"
            );
        }
    }

    // ---- dangling action results are not served ----

    #[tokio::test]
    async fn an_action_result_with_a_missing_output_is_a_miss_and_is_removed() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t).await.unwrap();
        let present = put(&b, EntryKind::CAS, b"present output").await;
        let absent = hash_of('9');

        let good = put_raw(&b, EntryKind::AC, "good", action_result(&[(&present, 14)])).await;
        let bad = put_raw(
            &b,
            EntryKind::AC,
            "bad",
            action_result(&[(&present, 14), (&absent, 99)]),
        )
        .await;
        let before = bazel_cache_proxy_core::stats::global()
            .snapshot()
            .dangling_ac_dropped;

        assert!(read(&b, EntryKind::AC, &good).await.is_some());
        assert!(b.contains(EntryKind::AC, &bad, -1).await.unwrap().is_none());
        assert!(read(&b, EntryKind::AC, &bad).await.is_none());
        assert!(
            d.path().join("AC").join(&bad).exists(),
            "a read must not delete it"
        );
        let after = bazel_cache_proxy_core::stats::global()
            .snapshot()
            .dangling_ac_dropped;
        assert!(after > before);
    }

    #[tokio::test]
    async fn stdout_stderr_and_tree_children_are_checked_too() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t).await.unwrap();
        let present = put(&b, EntryKind::CAS, b"present").await;
        let absent = hash_of('8');

        let out = ActionResult {
            stdout_digest: digest(&absent, 5),
            ..Default::default()
        };
        let err = ActionResult {
            stderr_digest: digest(&absent, 5),
            ..Default::default()
        };
        let tree = tree_with(&[(&present, 7)], &[(&absent, 5)]);
        let tree_h = put(&b, EntryKind::CAS, &tree).await;
        assert_eq!(tree_h, format!("{:x}", Sha256::digest(&tree)));
        let ok_tree = tree_with(&[(&present, 7)], &[]);
        put(&b, EntryKind::CAS, &ok_tree).await;

        let acs = [
            put_raw(&b, EntryKind::AC, "o", out.encode_to_vec()).await,
            put_raw(&b, EntryKind::AC, "e", err.encode_to_vec()).await,
            put_raw(&b, EntryKind::AC, "t", with_tree(&tree)).await,
        ];
        for h in &acs {
            assert!(read(&b, EntryKind::AC, h).await.is_none(), "{h}");
        }
        let fine = put_raw(&b, EntryKind::AC, "ok", with_tree(&ok_tree)).await;
        assert!(read(&b, EntryKind::AC, &fine).await.is_some());
    }

    #[tokio::test]
    async fn an_action_result_goes_dark_when_its_output_is_evicted_locally() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t).await.unwrap();
        let out = put(&b, EntryKind::CAS, b"output").await;
        let ac = put_raw(&b, EntryKind::AC, "a", action_result(&[(&out, 6)])).await;
        assert!(read(&b, EntryKind::AC, &ac).await.is_some());
        b.delete(EntryKind::CAS, &out).await.unwrap();
        assert!(read(&b, EntryKind::AC, &ac).await.is_none());
    }

    #[tokio::test]
    async fn the_empty_blob_and_an_undecodable_entry_are_still_served() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t).await.unwrap();
        let empty = put_raw(
            &b,
            EntryKind::AC,
            "e",
            action_result(&[(&format!("{:x}", Sha256::digest(b"")), 0)]),
        )
        .await;
        assert!(read(&b, EntryKind::AC, &empty).await.is_some());
        let junk = put_raw(&b, EntryKind::AC, "j", vec![0xff; 8]).await;
        assert!(read(&b, EntryKind::AC, &junk).await.is_some());
    }

    // ---- action results survive cut-offs, and are never published ahead of their blobs ----

    fn ac_for(hs: &[String]) -> Vec<u8> {
        let outs: Vec<(&str, i64)> = hs.iter().map(|h| (h.as_str(), LIMIT as i64)).collect();
        action_result(&outs)
    }

    #[tokio::test]
    async fn blobs_are_uploaded_before_action_results() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let hs = put_packs(&b, 2, &d, 11).await;
        put_raw(&b, EntryKind::AC, "ac", ac_for(&hs)).await;
        b.flush().await.unwrap();
        let order: Vec<String> = t.attempts.lock().unwrap().clone();
        let ac_at = order.iter().position(|k| k.contains("a-0")).unwrap();
        let last_cas = order
            .iter()
            .rposition(|k| k.contains("-pack-") && !k.contains("a-0"))
            .unwrap();
        assert!(last_cas < ac_at, "{order:?}");
    }

    #[tokio::test]
    async fn the_max_packs_cut_keeps_the_action_result_pack() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        c.max_packs = 3;
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        let hs = put_packs(&b, 5, &d, 12).await;
        // Names only the two newest blobs, which are inside the cut.
        let ac = put_raw(&b, EntryKind::AC, "ac", ac_for(&hs[3..])).await;
        let r = b.flush().await.unwrap();
        assert_eq!(r.packs_uploaded, 3, "{r:?}");
        let (b2, _d2) = restored(&t, "2-1").await;
        assert!(
            read(&b2, EntryKind::AC, &ac).await.is_some(),
            "the AC must survive the cut"
        );
        assert!(read(&b2, EntryKind::CAS, &hs[0]).await.is_none());
        assert_eq!(r.blobs_pending, 3, "the cut blobs are offered again: {r:?}");
    }

    #[tokio::test]
    async fn the_deadline_cut_keeps_the_action_result_pack() {
        let t = Arc::new(FakeTransport {
            save_delay: Some(std::time::Duration::from_millis(60)),
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        c.flush_deadline = std::time::Duration::from_millis(100);
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        let hs = put_packs(&b, 8, &d, 13).await;
        // Names the newest blob, which is uploaded first and so is inside the cut.
        let ac = put_raw(&b, EntryKind::AC, "ac", ac_for(&hs[7..])).await;
        let r = b.flush().await.unwrap();
        assert!(r.partial && r.packs_uploaded < 9, "{r:?}");
        let (b2, _d2) = restored(&t, "2-1").await;
        assert!(read(&b2, EntryKind::AC, &ac).await.is_some(), "{r:?}");
    }

    #[tokio::test]
    async fn an_action_result_is_not_published_when_its_blob_pack_failed() {
        let t = Arc::new(FakeTransport::default());
        // The newest blob (pack 0) fails; the AC names it.
        *t.fail_saves.lock().unwrap() = Some(|k| k.ends_with("-f1-0"));
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let hs = put_packs(&b, 3, &d, 14).await;
        let ac = put_raw(&b, EntryKind::AC, "ac", ac_for(&hs[2..])).await;
        let r = b.flush().await.unwrap();
        assert!(r.partial, "{r:?}");
        assert!(
            !t.entries
                .lock()
                .unwrap()
                .iter()
                .any(|(k, _)| k.contains("a-0")),
            "AC pack published"
        );
        let (b2, _d2) = restored(&t, "2-1").await;
        assert!(read(&b2, EntryKind::AC, &ac).await.is_none());
        // Once the service takes the blob, the next flush publishes the action result.
        *t.fail_saves.lock().unwrap() = None;
        b.flush().await.unwrap();
        let (b3, _d3) = restored(&t, "3-1").await;
        assert!(read(&b3, EntryKind::AC, &ac).await.is_some());
    }

    // ---- a blob that can never be uploaded stops failing the flush ----

    #[tokio::test]
    async fn a_blob_whose_own_pack_keeps_failing_is_quarantined() {
        let t = Arc::new(FakeTransport {
            fail_http: Some(413),
            ..Default::default()
        });
        // The newest blob is the poison one: its pack (index 0) always fails.
        *t.fail_saves.lock().unwrap() = Some(|k| k.contains("-pack-") && k.ends_with("-0"));
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let hs = put_packs(&b, 3, &d, 15).await;
        for _ in 0..MAX_BLOB_FAILURES {
            let _ = b.flush().await;
        }
        let before = t.attempts.lock().unwrap().len();
        let r = b.flush().await.unwrap();
        assert_eq!(r.skipped_reason.as_deref(), Some("no new blobs"), "{r:?}");
        assert_eq!(
            t.attempts.lock().unwrap().len(),
            before,
            "no further attempts"
        );
        assert!(
            read(&b, EntryKind::CAS, &hs[2]).await.is_some(),
            "still served locally"
        );
        // A rewrite does not bring it back either.
        b.state.lock().await.force_compact = true;
        *t.fail_saves.lock().unwrap() = None;
        let r = b.flush().await.unwrap();
        assert!(!r.partial && r.compacted, "{r:?}");
        let (b2, _d2) = restored(&t, "2-1").await;
        assert!(read(&b2, EntryKind::CAS, &hs[2]).await.is_none());
        assert!(read(&b2, EntryKind::CAS, &hs[1]).await.is_some());
    }

    // ---- verdict cache ----

    #[tokio::test]
    async fn a_verdict_is_reused_until_it_expires_and_is_counted_once() {
        use std::sync::atomic::Ordering::Relaxed;
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t).await.unwrap();
        b.ac_verdict_ttl_ms.store(60_000, Relaxed);
        let data = b"late output";
        let h = format!("{:x}", Sha256::digest(data));
        let ac = put_raw(
            &b,
            EntryKind::AC,
            "a",
            action_result(&[(&h, data.len() as i64)]),
        )
        .await;
        assert!(read(&b, EntryKind::AC, &ac).await.is_none());
        put(&b, EntryKind::CAS, data).await; // the output arrives
        assert!(
            read(&b, EntryKind::AC, &ac).await.is_none(),
            "cached verdict within the ttl"
        );
        b.ac_verdict_ttl_ms.store(0, Relaxed);
        assert!(
            read(&b, EntryKind::AC, &ac).await.is_some(),
            "re-judged after the ttl"
        );
    }

    // ---- round 2 ----

    #[tokio::test]
    async fn a_rewrite_that_yields_no_packs_never_wipes_the_published_chain() {
        let t = Arc::new(FakeTransport::default());
        let (b1, d1) = restored(&t, "1-1").await;
        let hs = put_packs(&b1, 2, &d1, 21).await;
        b1.flush().await.unwrap();
        let chain = newest_manifest_of(&t).packs.len();
        assert!(chain >= 1);

        let d2 = TempDir::new().unwrap();
        let mut b2 = PackBackend::open(cfg(&d2, "2-1"), t.clone()).await.unwrap();
        // Bypass validation: a one-pack budget reserves its only slot for action results.
        b2.cfg.max_packs = 1;
        let new = put_packs(&b2, 1, &d2, 22).await;
        put_raw(&b2, EntryKind::AC, "ac", ac_for(&new)).await;
        b2.state.lock().await.force_compact = true;
        let _ = b2.flush().await;
        assert!(
            newest_manifest_of(&t).packs.len() >= chain,
            "the chain shrank: {:?}",
            newest_manifest_of(&t)
        );
        let (b3, _d3) = restored(&t, "3-1").await;
        for h in &hs {
            assert!(read(&b3, EntryKind::CAS, h).await.is_some());
        }
    }

    #[test]
    fn one_pack_is_not_a_valid_budget() {
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        c.max_packs = 1;
        assert!(c.validate().is_err());
    }

    #[tokio::test]
    async fn time_spent_waiting_for_the_flush_lock_counts_against_the_deadline() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        c.flush_deadline = std::time::Duration::from_millis(150);
        let b = Arc::new(PackBackend::open(c, t.clone()).await.unwrap());
        put_packs(&b, 3, &d, 23).await;
        let guard = b.flush_lock.lock().await; // another flush is running
        let b2 = b.clone();
        let flush = tokio::spawn(async move { b2.flush().await });
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
        drop(guard);
        let r = flush.await.unwrap();
        // The deadline was spent while waiting: no blob pack was started.
        assert!(r.is_err(), "{r:?}");
        assert!(
            t.attempts.lock().unwrap().is_empty(),
            "uploads started past the deadline"
        );
    }

    /// Flushes 12 one-blob packs and an action result naming the newest blob under a 600 ms
    /// cut-off (CAS uploads stop at 450 ms; the action-result pack needs 75 ms left). Run under
    /// paused time, so only the fake saves take any.
    async fn flush_with_cutoff(
        t: &Arc<FakeTransport>,
        d: &TempDir,
    ) -> (PackBackend, Vec<String>, String, FlushReport) {
        let mut c = cfg(d, "1-1");
        c.max_packs = 32;
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        let hs = put_packs(&b, 12, d, 24).await;
        let ac = put_raw(&b, EntryKind::AC, "ac", ac_for(&hs[11..])).await;
        let start = tokio::time::Instant::now();
        let cutoff = start + std::time::Duration::from_millis(600);
        let r = b.flush_by(Some(cutoff)).await.unwrap();
        assert!(
            tokio::time::Instant::now() < cutoff,
            "{:?}",
            start.elapsed()
        );
        assert!(r.partial && r.manifest_key.is_some(), "{r:?}");
        (b, hs, ac, r)
    }

    #[tokio::test(start_paused = true)]
    async fn a_cutoff_leaves_time_for_the_manifest_and_never_overruns() {
        let t = Arc::new(FakeTransport {
            save_delay: Some(std::time::Duration::from_millis(50)),
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let (_b, hs, ac, r) = flush_with_cutoff(&t, &d).await;
        // Whatever was uploaded is reachable from the manifest.
        let (b2, _d2) = restored(&t, "2-1").await;
        assert!(read(&b2, EntryKind::CAS, &hs[11]).await.is_some());
        assert!(read(&b2, EntryKind::AC, &ac).await.is_some(), "{r:?}");
    }

    /// The reserve bounds when a blob pack may start, not when it ends. One that ends too late
    /// costs the action result this flush, but not the manifest while that still fits.
    #[tokio::test(start_paused = true)]
    async fn an_action_result_waits_when_a_slow_pack_used_up_the_cutoff_reserve() {
        let t = Arc::new(FakeTransport {
            save_delay: Some(std::time::Duration::from_millis(50)),
            // The third pack starts at 100 ms and ends at 540 ms: 60 ms before the cut-off.
            slow_save: Some(("-f1-2", std::time::Duration::from_millis(440))),
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let (b, hs, ac, r) = flush_with_cutoff(&t, &d).await;
        assert_eq!((r.packs_uploaded, r.blobs_pending), (3, 10), "{r:?}");
        let (b2, _d2) = restored(&t, "2-1").await;
        assert!(read(&b2, EntryKind::CAS, &hs[11]).await.is_some());
        assert!(read(&b2, EntryKind::AC, &ac).await.is_none(), "{r:?}");

        b.flush().await.unwrap();
        let (b3, _d3) = restored(&t, "3-1").await;
        assert!(read(&b3, EntryKind::AC, &ac).await.is_some());
    }

    /// The flush action publishes with `flush` and then signals the process, whose shutdown
    /// flush must not start another upload that would be killed before its manifest.
    #[tokio::test]
    async fn the_shutdown_flush_uploads_nothing_after_an_explicit_flush() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        c.max_packs = 3;
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        put_packs(&b, 6, &d, 40).await;
        let first = b.flush().await.unwrap();
        assert!(first.blobs_pending > 0, "{first:?}");
        let attempts = t.attempts.lock().unwrap().len();

        let cutoff = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        let last = b.flush_by(Some(cutoff)).await.unwrap();
        assert_eq!(
            last.skipped_reason.as_deref(),
            Some("nothing written since the last flush"),
            "{last:?}"
        );
        assert_eq!(t.attempts.lock().unwrap().len(), attempts);

        put(&b, EntryKind::CAS, b"written after the explicit flush").await;
        let last = b.flush_by(Some(cutoff)).await.unwrap();
        assert!(last.packs_uploaded > 0, "{last:?}");
    }

    #[tokio::test]
    async fn the_shutdown_flush_retries_packs_that_failed() {
        let t = Arc::new(FakeTransport::default());
        *t.fail_saves.lock().unwrap() = Some(|k| k.ends_with("-f1-0"));
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        put_packs(&b, 3, &d, 41).await;
        assert_eq!(b.flush().await.unwrap().packs_failed, 1);
        let cutoff = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        let last = b.flush_by(Some(cutoff)).await.unwrap();
        assert_eq!(last.blobs_uploaded, 1, "{last:?}");
    }

    #[tokio::test]
    async fn the_shutdown_flush_uploads_what_the_deadline_cut_off() {
        let t = Arc::new(FakeTransport {
            save_delay: Some(std::time::Duration::from_millis(100)),
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        c.max_packs = 32;
        c.flush_deadline = std::time::Duration::from_millis(50);
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        put_packs(&b, 12, &d, 43).await;
        let first = b.flush().await.unwrap();
        assert!(
            first.blobs_pending > 0 && first.packs_failed == 0,
            "{first:?}"
        );
        let cutoff = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        let last = b.flush_by(Some(cutoff)).await.unwrap();
        assert!(last.blobs_uploaded > 0, "{last:?}");
    }

    #[tokio::test]
    async fn a_cancelled_flush_keeps_its_blobs_pending() {
        let t = Arc::new(FakeTransport {
            save_delay: Some(std::time::Duration::from_millis(100)),
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        put_packs(&b, 3, &d, 44).await;
        let cancelled = tokio::time::timeout(std::time::Duration::from_millis(20), b.flush()).await;
        assert!(cancelled.is_err());
        let cutoff = tokio::time::Instant::now() + std::time::Duration::from_secs(60);
        let last = b.flush_by(Some(cutoff)).await.unwrap();
        assert_eq!(last.blobs_uploaded, 3, "{last:?}");
    }

    #[tokio::test]
    async fn packs_upload_one_at_a_time_under_a_cutoff() {
        let t = Arc::new(FakeTransport {
            save_delay: Some(std::time::Duration::from_millis(100)),
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        put_packs(&b, 4, &d, 45).await;
        let start = tokio::time::Instant::now();
        let cutoff = start + std::time::Duration::from_secs(60);
        assert_eq!(b.flush_by(Some(cutoff)).await.unwrap().blobs_uploaded, 4);
        assert!(
            start.elapsed() >= std::time::Duration::from_millis(400),
            "{:?}",
            start.elapsed()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn packs_upload_concurrently_and_are_listed_in_chunk_order() {
        let t = Arc::new(FakeTransport {
            save_delay: Some(std::time::Duration::from_millis(200)),
            ..Default::default()
        });
        let d = TempDir::new().unwrap();
        let mut c = cfg(&d, "1-1");
        c.max_packs = 16;
        let b = PackBackend::open(c, t.clone()).await.unwrap();
        put_packs(&b, 8, &d, 42).await;
        let start = tokio::time::Instant::now();
        assert_eq!(b.flush().await.unwrap().blobs_uploaded, 8);
        let cores = std::thread::available_parallelism().map_or(1, |n| n.get());
        if cores >= UPLOAD_CONCURRENCY {
            // One at a time would take 8 x 200 ms for the packs alone.
            assert!(
                start.elapsed() < std::time::Duration::from_millis(1400),
                "{:?}",
                start.elapsed()
            );
        }
        let listed: Vec<usize> = b
            .state
            .lock()
            .await
            .packs
            .iter()
            .map(|p| p.key.rsplit('-').next().unwrap().parse().unwrap())
            .collect();
        assert_eq!(listed, (0..8).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn new_action_results_ride_in_the_last_blob_pack() {
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        put_packs(&b, 2, &d, 25).await;
        // The oldest blob is small, so its pack (the last one) has room for the result.
        let small = put(&b, EntryKind::CAS, b"small output").await;
        std::fs::File::options()
            .write(true)
            .open(d.path().join("CAS").join(&small))
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(10))
            .unwrap();
        let ac = put_raw(&b, EntryKind::AC, "ac", action_result(&[(&small, 12)])).await;
        let r = b.flush().await.unwrap();
        assert_eq!(
            r.packs_uploaded, 3,
            "no extra pack for the action result: {r:?}"
        );
        assert!(!t.attempts.lock().unwrap().iter().any(|k| k.contains("a-0")));
        let (b2, _d2) = restored(&t, "2-1").await;
        assert!(read(&b2, EntryKind::AC, &ac).await.is_some());
    }

    #[tokio::test]
    async fn an_action_result_in_a_failed_last_pack_is_held_then_published() {
        let t = Arc::new(FakeTransport::default());
        // The last (oldest) blob pack fails; the action result names that blob.
        *t.fail_saves.lock().unwrap() = Some(|k| k.ends_with("-f1-2"));
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let hs = put_packs(&b, 3, &d, 26).await;
        let ac = put_raw(&b, EntryKind::AC, "ac", ac_for(&hs[..1])).await;
        let r = b.flush().await.unwrap();
        assert!(r.partial, "{r:?}");
        let (b2, _d2) = restored(&t, "2-1").await;
        assert!(read(&b2, EntryKind::AC, &ac).await.is_none());
        assert!(read(&b2, EntryKind::CAS, &hs[2]).await.is_some());
        *t.fail_saves.lock().unwrap() = None;
        b.flush().await.unwrap();
        let (b3, _d3) = restored(&t, "3-1").await;
        assert!(read(&b3, EntryKind::AC, &ac).await.is_some());
        assert!(read(&b3, EntryKind::CAS, &hs[0]).await.is_some());
    }

    #[tokio::test]
    async fn an_incomplete_overflowing_rewrite_keeps_the_blobs_of_the_chain_persisted() {
        let t = Arc::new(FakeTransport::default());
        let (b1, d1) = restored(&t, "1-1").await;
        let old = put_packs(&b1, 1, &d1, 27).await;
        b1.flush().await.unwrap();
        let (b1b, d1b) = restored(&t, "1-2").await;
        put_packs(&b1b, 1, &d1b, 28).await;
        b1b.flush().await.unwrap();

        let d2 = TempDir::new().unwrap();
        let mut c = cfg(&d2, "2-1");
        c.max_packs = 2;
        let b2 = PackBackend::open(c, t.clone()).await.unwrap();
        assert!(b2.state.lock().await.persisted.contains(&old[0]));
        for h in put_packs(&b2, 2, &d2, 29).await {
            // Newer than everything restored, so the rewrite uploads these first.
            std::fs::File::options()
                .write(true)
                .open(d2.path().join("CAS").join(h))
                .unwrap()
                .set_modified(std::time::SystemTime::now())
                .unwrap();
        }
        b2.state.lock().await.force_compact = true;
        *t.fail_saves.lock().unwrap() = Some(|k| k.ends_with("-f1-0"));
        let r = b2.flush().await.unwrap();
        assert!(r.partial, "{r:?}");
        let st = b2.state.lock().await;
        assert!(st.packs.len() <= 2, "{:?}", st.packs);
        assert!(
            st.persisted.contains(&old[0]),
            "the incomplete rewrite must not drop the packs that still hold this blob"
        );
    }

    #[tokio::test]
    async fn quarantine_is_reported_expires_and_ignores_transient_errors() {
        // Transient failures never quarantine.
        let t = Arc::new(FakeTransport {
            fail_transient: true,
            ..Default::default()
        });
        *t.fail_saves.lock().unwrap() = Some(|k| k.contains("-pack-") && k.ends_with("-0"));
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        put_packs(&b, 2, &d, 30).await;
        for _ in 0..MAX_BLOB_FAILURES + 1 {
            let _ = b.flush().await;
        }
        assert!(b.state.lock().await.quarantined.is_empty());

        // Permanent ones do, and the count is reported.
        let t = Arc::new(FakeTransport {
            fail_http: Some(413),
            ..Default::default()
        });
        *t.fail_saves.lock().unwrap() = Some(|k| k.ends_with("-0") && !k.contains("-f4-"));
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        put_packs(&b, 2, &d, 31).await;
        for _ in 0..MAX_BLOB_FAILURES {
            let _ = b.flush().await;
        }
        assert_eq!(b.state.lock().await.quarantined.len(), 1);
        let fresh = put(&b, EntryKind::CAS, b"something new").await;
        // Older than the poison blob, so its pack comes later and succeeds.
        std::fs::File::options()
            .write(true)
            .open(d.path().join("CAS").join(&fresh))
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(5))
            .unwrap();
        let r = b.flush().await.unwrap();
        assert_eq!(r.blobs_quarantined, 1, "{r:?}");
        assert!(
            bazel_cache_proxy_core::stats::global()
                .snapshot()
                .blobs_quarantined
                >= 1
        );

        // After the ttl it is offered again.
        b.state.lock().await.quarantine_ttl = std::time::Duration::ZERO;
        *t.fail_saves.lock().unwrap() = None;
        let r = b.flush().await.unwrap();
        assert!(r.blobs_uploaded >= 1, "{r:?}");
        assert!(b.state.lock().await.quarantined.is_empty());
    }

    #[tokio::test]
    async fn a_quarantined_blob_that_is_already_in_the_chain_still_goes_into_a_rewrite() {
        let t = Arc::new(FakeTransport::default());
        let (b1, d1) = restored(&t, "1-1").await;
        let hs = put_packs(&b1, 1, &d1, 32).await;
        b1.flush().await.unwrap();
        let d2 = TempDir::new().unwrap();
        let b2 = PackBackend::open(cfg(&d2, "2-1"), t.clone()).await.unwrap();
        b2.state
            .lock()
            .await
            .quarantined
            .insert((EntryKind::CAS, hs[0].clone()), std::time::Instant::now());
        // Something new to publish, so the rewrite is not a no-op.
        put(&b2, EntryKind::CAS, b"another new blob").await;
        b2.state.lock().await.force_compact = true;
        b2.flush().await.unwrap();
        let (b3, _d3) = restored(&t, "3-1").await;
        assert!(read(&b3, EntryKind::CAS, &hs[0]).await.is_some());
    }

    #[tokio::test]
    async fn a_rewritten_action_result_is_re_judged_within_the_ttl() {
        use std::sync::atomic::Ordering::Relaxed;
        let t = Arc::new(FakeTransport::default());
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t).await.unwrap();
        b.ac_verdict_ttl_ms.store(600_000, Relaxed);
        let out = put(&b, EntryKind::CAS, b"output").await;
        let absent = hash_of('6');
        let ac = put_raw(&b, EntryKind::AC, "a", action_result(&[(&absent, 5)])).await;
        assert!(read(&b, EntryKind::AC, &ac).await.is_none());
        // The same entry is rewritten with outputs that exist; its mtime moves forward.
        put_raw(&b, EntryKind::AC, "a", action_result(&[(&out, 6)])).await;
        let f = std::fs::File::options()
            .write(true)
            .open(d.path().join("AC").join(&ac))
            .unwrap();
        f.set_modified(std::time::SystemTime::now() + std::time::Duration::from_secs(5))
            .unwrap();
        assert!(
            read(&b, EntryKind::AC, &ac).await.is_some(),
            "a stale verdict outlived a rewrite"
        );
    }

    #[tokio::test]
    async fn an_action_result_held_for_missing_blobs_is_given_up_after_a_few_flushes() {
        let t = Arc::new(FakeTransport {
            fail_transient: true,
            ..Default::default()
        });
        // The pack of the blob the action result names always fails; others succeed.
        *t.fail_saves.lock().unwrap() = Some(|k| k.contains("-pack-") && k.ends_with("-0"));
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let hs = put_packs(&b, 1, &d, 33).await;
        // The newest blob, so its pack is always index 0: the one that fails.
        std::fs::File::options()
            .write(true)
            .open(d.path().join("CAS").join(&hs[0]))
            .unwrap()
            .set_modified(std::time::SystemTime::now() + std::time::Duration::from_secs(3600))
            .unwrap();
        let ac = put_raw(&b, EntryKind::AC, "ac", ac_for(&hs)).await;
        for i in 0..(MAX_DEFERRED_FLUSHES + 3) {
            let mut data = noise(LIMIT);
            data[0] = 99;
            data[1] = i as u8;
            put(&b, EntryKind::CAS, &data).await; // keeps each flush partly successful
            let _ = b.flush().await;
        }
        let st = b.state.lock().await;
        assert!(!st.new_blobs.contains(&(EntryKind::AC, ac)), "held forever");
    }

    // ---- round 3 ----

    #[tokio::test]
    async fn only_errors_that_name_the_blob_quarantine_it() {
        for (code, quarantined) in [
            (401, false),
            (403, false),
            (429, false),
            (400, true),
            (413, true),
            (422, true),
        ] {
            let t = Arc::new(FakeTransport {
                fail_http: Some(code),
                ..Default::default()
            });
            *t.fail_saves.lock().unwrap() =
                Some(|k| k.ends_with("-f1-0") || k.ends_with("-f2-0") || k.ends_with("-f3-0"));
            let d = TempDir::new().unwrap();
            let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
            put_packs(&b, 2, &d, 40).await;
            for _ in 0..MAX_BLOB_FAILURES {
                let _ = b.flush().await;
            }
            assert_eq!(
                !b.state.lock().await.quarantined.is_empty(),
                quarantined,
                "HTTP {code}"
            );
        }
    }

    #[tokio::test]
    async fn a_rewrite_with_nothing_to_upload_does_not_republish_the_manifest_every_flush() {
        let t = Arc::new(FakeTransport::default());
        let (b1, d1) = restored(&t, "1-1").await;
        let hs = put_packs(&b1, 2, &d1, 41).await;
        put_raw(&b1, EntryKind::AC, "ac", ac_for(&hs)).await;
        b1.flush().await.unwrap();

        let d2 = TempDir::new().unwrap();
        let mut b2 = PackBackend::open(cfg(&d2, "2-1"), t.clone()).await.unwrap();
        b2.cfg.max_packs = 1; // bypasses validation: the rewrite finds nothing it may upload
        b2.state.lock().await.force_compact = true;
        let manifests = |t: &FakeTransport| {
            t.entries
                .lock()
                .unwrap()
                .iter()
                .filter(|(k, _)| k.contains("-manifest-"))
                .count()
        };
        let before = manifests(&t);
        b2.flush().await.unwrap();
        b2.flush().await.unwrap();
        assert_eq!(
            manifests(&t),
            before,
            "identical manifests were republished"
        );
        assert!(
            !b2.state.lock().await.force_compact,
            "asked for the same pointless rewrite again"
        );
    }

    #[tokio::test]
    async fn a_failed_merged_pack_requeues_its_blobs_and_not_the_results_that_still_got_out() {
        let t = Arc::new(FakeTransport::default());
        // Pack 0 is the big newest blob; pack 1 is the small oldest blob plus the action result.
        *t.fail_saves.lock().unwrap() = Some(|k| k.ends_with("-f1-1"));
        let d = TempDir::new().unwrap();
        let b = PackBackend::open(cfg(&d, "1-1"), t.clone()).await.unwrap();
        let big = put_packs(&b, 1, &d, 42).await;
        let small = put(&b, EntryKind::CAS, b"small output").await;
        std::fs::File::options()
            .write(true)
            .open(d.path().join("CAS").join(&small))
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(10))
            .unwrap();
        // Names the blob of the pack that goes out, so it is publishable on its own.
        let ac = put_raw(&b, EntryKind::AC, "ac", ac_for(&big)).await;
        let r = b.flush().await.unwrap();
        assert!(r.partial, "{r:?}");
        let st = b.state.lock().await;
        assert!(
            st.new_blobs.contains(&(EntryKind::CAS, small.clone())),
            "the failed blob is requeued"
        );
        assert!(
            !st.new_blobs.contains(&(EntryKind::AC, ac.clone())),
            "the action result was published in a pack of its own and must not be sent again"
        );
        drop(st);
        let (b2, _d2) = restored(&t, "2-1").await;
        assert!(read(&b2, EntryKind::AC, &ac).await.is_some());
        assert!(read(&b2, EntryKind::CAS, &small).await.is_none());
    }
    // ---- property test: random runs, failures and crashes converge without dangling results ----
    // Seeds: R3_SEEDS (default 20). R3_EVICT=1 also evicts published packs at random and skips
    // the no-loss checks. R3_MAXPACKS sets max_packs (default 4).
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            self.0
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    struct Flaky {
        inner: FakeTransport,
        fail_pct: std::sync::atomic::AtomicU64,
        internal: std::sync::atomic::AtomicBool,
        rng: StdMutex<Rng>,
    }

    #[async_trait]
    impl CacheTransport for Flaky {
        async fn restore(
            &self,
            k: &str,
            p: &[String],
        ) -> Result<Option<RestoredEntry>, CacheError> {
            self.inner.restore(k, p).await
        }
        async fn exists(&self, k: &str) -> Result<bool, CacheError> {
            self.inner.exists(k).await
        }
        async fn save(&self, key: &str, data: Vec<u8>) -> Result<SaveOutcome, CacheError> {
            use std::sync::atomic::Ordering::SeqCst;
            let pct = self.fail_pct.load(SeqCst);
            if pct > 0 && self.rng.lock().unwrap().below(100) < pct {
                return Err(if self.internal.load(SeqCst) {
                    CacheError::Internal("HTTP 413".into())
                } else {
                    CacheError::BackendUnavailable("HTTP 503".into())
                });
            }
            self.inner.save(key, data).await
        }
    }

    fn local_set(b: &PackBackend) -> Vec<(EntryKind, String)> {
        PackBackend::list_local(&b.cfg.root)
    }

    async fn ac_outputs(b: &PackBackend, h: &str) -> Vec<String> {
        let mut r = b.local.get(EntryKind::AC, h, -1).await.unwrap().unwrap();
        let mut v = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut r, &mut v)
            .await
            .unwrap();
        ActionResult::decode(v.as_slice())
            .unwrap()
            .output_files
            .into_iter()
            .filter_map(|o| o.digest.map(|d| d.hash))
            .collect()
    }

    async fn one_seed(seed: u64, max_packs: usize, evict: bool) -> Result<(), String> {
        let mut rng = Rng(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1);
        let t = Arc::new(Flaky {
            inner: FakeTransport::default(),
            fail_pct: 0.into(),
            internal: std::sync::atomic::AtomicBool::new(false),
            rng: StdMutex::new(Rng(seed ^ 0xABCDEF | 1)),
        });
        let mut prev_restored: HashSet<String> = HashSet::new();
        let mut counter = 0u64;
        for run in 0..6 {
            let d = TempDir::new().unwrap();
            let mut c = cfg(&d, &format!("{run}-1"));
            c.max_packs = max_packs;
            c.max_pack_bytes = 1 << 20;
            let b = PackBackend::open(c, t.clone()).await.unwrap();
            // invariant A on restore
            for (k, h) in local_set(&b) {
                if k == EntryKind::AC {
                    for o in ac_outputs(&b, &h).await {
                        if !local_set(&b).contains(&(EntryKind::CAS, o.clone())) {
                            return Err(format!(
                                "seed {seed} run {run}: restored AC {h} lacks blob {o}"
                            ));
                        }
                    }
                }
            }
            if !evict {
                let now: HashSet<String> = local_set(&b).into_iter().map(|x| x.1).collect();
                for h in &prev_restored {
                    if !now.contains(h) {
                        return Err(format!("seed {seed} run {run}: lost published blob {h}"));
                    }
                }
            }
            let ops = 3 + rng.below(25);
            for _ in 0..ops {
                counter += 1;
                match rng.below(10) {
                    0..=4 => {
                        let n = 1 + rng.below(3000) as usize;
                        let mut data = noise(n);
                        data.extend_from_slice(&counter.to_le_bytes());
                        put(&b, EntryKind::CAS, &data).await;
                    }
                    5..=7 => {
                        let cas: Vec<_> = local_set(&b)
                            .into_iter()
                            .filter(|x| x.0 == EntryKind::CAS)
                            .collect();
                        if cas.is_empty() {
                            continue;
                        }
                        let k = 1 + rng.below(3) as usize;
                        let mut outs = Vec::new();
                        for _ in 0..k {
                            let h = cas[rng.below(cas.len() as u64) as usize].1.clone();
                            outs.push(h);
                        }
                        let o: Vec<(&str, i64)> = outs.iter().map(|h| (h.as_str(), 1i64)).collect();
                        put_raw(
                            &b,
                            EntryKind::AC,
                            &format!("ac{counter}"),
                            action_result(&o),
                        )
                        .await;
                    }
                    8 => {
                        t.fail_pct
                            .store(rng.below(100), std::sync::atomic::Ordering::SeqCst);
                        t.internal
                            .store(rng.below(2) == 0, std::sync::atomic::Ordering::SeqCst);
                        let _ = b.flush().await;
                    }
                    _ => {
                        if evict {
                            let mut e = t.inner.entries.lock().unwrap();
                            let packs: Vec<usize> = e
                                .iter()
                                .enumerate()
                                .filter(|(_, (k, _))| k.contains("-pack-"))
                                .map(|(i, _)| i)
                                .collect();
                            if !packs.is_empty() && rng.below(3) == 0 {
                                let i = packs[rng.below(packs.len() as u64) as usize];
                                e.remove(i);
                            }
                        }
                    }
                }
            }
            if rng.below(3) == 0 {
                // crash: no final flush
                let r = restored_set(&t, max_packs).await;
                prev_restored = r;
                continue;
            }
            // failures stop; convergence
            t.fail_pct.store(0, std::sync::atomic::Ordering::SeqCst);
            for _ in 0..5 {
                b.flush()
                    .await
                    .map_err(|e| format!("seed {seed}: clean flush err {e}"))?;
            }
            let loc = local_set(&b);
            let fresh = TempDir::new().unwrap();
            let mut c2 = cfg(&fresh, "z-9");
            c2.max_packs = max_packs;
            let rb = PackBackend::open(c2, t.clone()).await.unwrap();
            let rest = local_set(&rb);
            let n_packs = {
                let e = t.inner.entries.lock().unwrap();
                e.iter()
                    .rev()
                    .find(|(k, _)| k.contains("-manifest-"))
                    .map_or(0, |(_, d)| {
                        serde_json::from_slice::<Manifest>(d).unwrap().packs.len()
                    })
            };
            if !evict && n_packs < max_packs {
                for x in &loc {
                    if x.0 == EntryKind::CAS && !rest.contains(x) {
                        let st = b.state.lock().await;
                        let q = st.quarantined.keys().any(|k| k.1 == x.1);
                        if q {
                            continue;
                        }
                        return Err(format!("seed {seed} run {run}: CAS {} not converged; new_blobs={} force={} degraded={} failures={:?} deferred={:?}", x.1, st.new_blobs.len(), st.force_compact, st.degraded, st.blob_failures.len(), st.deferred_age.len()));
                    }
                }
                for x in &loc {
                    if x.0 == EntryKind::AC {
                        let outs = ac_outputs(&b, &x.1).await;
                        let qh: Vec<String> = b
                            .state
                            .lock()
                            .await
                            .quarantined
                            .keys()
                            .map(|k| k.1.clone())
                            .collect();
                        let ok = outs
                            .iter()
                            .all(|o| loc.contains(&(EntryKind::CAS, o.clone())) && !qh.contains(o));
                        if ok && !rest.contains(x) {
                            return Err(format!(
                                "seed {seed} run {run}: AC {} starved (packs {n_packs})",
                                x.1
                            ));
                        }
                    }
                }
            }
            for (k, h) in &rest {
                if *k == EntryKind::AC {
                    for o in ac_outputs(&rb, h).await {
                        if !rest.contains(&(EntryKind::CAS, o.clone())) {
                            return Err(format!(
                                "seed {seed} run {run}: published AC {h} lacks blob {o}"
                            ));
                        }
                    }
                }
            }
            prev_restored = rest.into_iter().map(|x| x.1).collect();
        }
        Ok(())
    }

    async fn restored_set(t: &Arc<Flaky>, max_packs: usize) -> HashSet<String> {
        let fresh = TempDir::new().unwrap();
        let mut c2 = cfg(&fresh, "y-9");
        c2.max_packs = max_packs;
        let rb = PackBackend::open(c2, t.clone()).await.unwrap();
        local_set(&rb).into_iter().map(|x| x.1).collect()
    }

    #[tokio::test]
    async fn random_runs_with_failures_and_crashes_converge() {
        let n: u64 = std::env::var("R3_SEEDS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(20);
        let evict = std::env::var("R3_EVICT").is_ok();
        let mp: usize = std::env::var("R3_MAXPACKS")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(4);
        let mut errs = Vec::new();
        for s in 1..=n {
            if let Err(e) = one_seed(s, mp, evict).await {
                errs.push(e);
            }
        }
        assert!(
            errs.is_empty(),
            "{} failures:\n{}",
            errs.len(),
            errs.iter().take(10).cloned().collect::<Vec<_>>().join("\n")
        );
    }
}
