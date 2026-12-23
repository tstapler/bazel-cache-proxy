use crate::eviction::{evict_to_fit, read_info, seed_index, sub_saturating, Tracker};
use crate::value::{ActionInfo, EvictionPolicy, READ_CAP};
use async_trait::async_trait;
use bazel_cache_proxy_core::{
    backend::StorageBackend, digest::Digest, entry_kind::EntryKind, error::CacheError,
    hashing_writer::HashingWriter,
};
use lru::LruCache;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, BufWriter};
use tokio::sync::Mutex;

/// Removes the temp file on every exit path unless the rename succeeded.
struct TmpGuard(Option<PathBuf>);

impl TmpGuard {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for TmpGuard {
    fn drop(&mut self) {
        if let Some(p) = &self.0 {
            let _ = std::fs::remove_file(p);
        }
    }
}

/// Streams with no declared size can each write up to `max_size`; only a few run at once.
const MAX_UNKNOWN_SIZE_STREAMS: usize = 4;

/// Filesystem backend. Unlink and rename run while holding the LRU lock (that is what keeps
/// tracking and disk consistent), so the cache directory must be on a local disk: a slow or
/// network filesystem makes `contains`/`get` queue behind those calls.
pub struct DiskBackend {
    root: PathBuf,
    max_size: u64,
    current_size: Arc<AtomicU64>,
    lru: Arc<Mutex<Tracker>>,
    tmp_seq: AtomicU64,
    /// Bounds the disk that streams of unknown size can claim at once.
    unknown_size_streams: tokio::sync::Semaphore,
}

impl DiskBackend {
    /// Create or open a DiskBackend at `root` limited to `max_size_bytes`, evicting by the
    /// default [`EvictionPolicy`].
    pub async fn new(root: PathBuf, max_size_bytes: u64) -> Result<Self, CacheError> {
        Self::with_policy(root, max_size_bytes, EvictionPolicy::default()).await
    }

    pub async fn with_policy(
        root: PathBuf,
        max_size_bytes: u64,
        policy: EvictionPolicy,
    ) -> Result<Self, CacheError> {
        Self::open(root, max_size_bytes, 1_000_000, policy).await
    }

    /// `lru_capacity` bounds the number of tracked entries; the oldest is deleted beyond it.
    pub async fn with_lru_capacity(
        root: PathBuf,
        max_size_bytes: u64,
        lru_capacity: usize,
    ) -> Result<Self, CacheError> {
        Self::open(
            root,
            max_size_bytes,
            lru_capacity,
            EvictionPolicy::default(),
        )
        .await
    }

    async fn open(
        root: PathBuf,
        max_size_bytes: u64,
        lru_capacity: usize,
        policy: EvictionPolicy,
    ) -> Result<Self, CacheError> {
        // Create subdirs
        for kind in &["AC", "CAS"] {
            tokio::fs::create_dir_all(root.join(kind))
                .await
                .map_err(|e| CacheError::Io(e.to_string()))?;
        }

        // Scan existing files to populate LRU cache
        let lru_capacity = std::num::NonZeroUsize::new(lru_capacity.max(1)).unwrap();
        let mut lru: LruCache<String, u64> = LruCache::new(lru_capacity);

        // Oldest first, so the LRU starts in recency order instead of directory order (which
        // would make every action result older than every blob).
        let mut found: Vec<(std::time::SystemTime, String, u64)> = Vec::new();
        for kind in &["AC", "CAS"] {
            let dir = root.join(kind);
            if let Ok(mut entries) = tokio::fs::read_dir(&dir).await {
                while let Ok(Some(entry)) = entries.next_entry().await {
                    let path = entry.path();
                    // Skip .tmp files — clean them up
                    if path.extension().map(|e| e == "tmp").unwrap_or(false) {
                        let _ = tokio::fs::remove_file(&path).await;
                        continue;
                    }
                    if let Ok(meta) = tokio::fs::metadata(&path).await {
                        let key = format!(
                            "{}/{}",
                            kind,
                            path.file_name().unwrap_or_default().to_string_lossy()
                        );
                        let mtime = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
                        found.push((mtime, key, meta.len()));
                    }
                }
            }
        }
        found.sort();
        let mut total_size: u64 = 0;
        for (_, key, size) in found {
            total_size += size;
            // Beyond capacity the oldest key is dropped: delete its file so it
            // is neither immortal nor counted against `max_size`.
            if let Some((old_key, old_size)) = lru.push(key, size) {
                let _ = tokio::fs::remove_file(root.join(&old_key)).await;
                total_size = total_size.saturating_sub(old_size);
            }
        }

        // An unbounded store never evicts, so it needs no ranking.
        let value = if policy == EvictionPolicy::Value && max_size_bytes > 0 {
            let oldest_first: Vec<(String, u64)> =
                lru.iter().rev().map(|(k, s)| (k.clone(), *s)).collect();
            let r = root.clone();
            Some(
                tokio::task::spawn_blocking(move || seed_index(&r, &oldest_first))
                    .await
                    .map_err(|e| CacheError::Internal(e.to_string()))?,
            )
        } else {
            None
        };

        Ok(Self {
            root,
            max_size: max_size_bytes,
            current_size: Arc::new(AtomicU64::new(total_size)),
            lru: Arc::new(Mutex::new(Tracker::new(lru, value))),
            tmp_seq: AtomicU64::new(0),
            unknown_size_streams: tokio::sync::Semaphore::new(MAX_UNKNOWN_SIZE_STREAMS),
        })
    }

    fn entry_path(&self, kind: EntryKind, hash: &str) -> PathBuf {
        self.root.join(kind.path_segment()).join(hash)
    }

    /// Unique per call: concurrent writers of the same hash must not share a temp file.
    fn tmp_path(&self, kind: EntryKind, hash: &str) -> PathBuf {
        let n = self.tmp_seq.fetch_add(1, Ordering::Relaxed);
        self.root
            .join(kind.path_segment())
            .join(format!("{hash}.{n}.tmp"))
    }

    /// What eviction needs to know about an action result just written to `path`.
    async fn action_info(&self, kind: EntryKind, path: &Path, size: u64) -> Option<ActionInfo> {
        if kind != EntryKind::AC || size > READ_CAP || self.max_size == 0 {
            return None;
        }
        let bytes = tokio::fs::read(path).await.ok()?;
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || read_info(&root, &bytes))
            .await
            .ok()?
    }

    fn lru_key(kind: EntryKind, hash: &str) -> String {
        format!("{}/{hash}", kind.path_segment())
    }

    /// Number of entries the LRU tracks (equals the file count at quiescence).
    pub async fn tracked_entries(&self) -> usize {
        self.lru.lock().await.lru.len()
    }

    pub fn current_size(&self) -> u64 {
        self.current_size.load(Ordering::Relaxed)
    }

    pub fn root(&self) -> &Path {
        &self.root
    }
}

#[async_trait]
impl StorageBackend for DiskBackend {
    async fn contains(
        &self,
        kind: EntryKind,
        hash: &str,
        _size: i64,
    ) -> Result<Option<i64>, CacheError> {
        let path = self.entry_path(kind, hash);
        match tokio::fs::metadata(&path).await {
            Ok(meta) => {
                // Promote in LRU
                let key = Self::lru_key(kind, hash);
                let mut lru = self.lru.lock().await;
                lru.promote(&key);
                Ok(Some(meta.len() as i64))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(CacheError::Io(e.to_string())),
        }
    }

    async fn get(
        &self,
        kind: EntryKind,
        hash: &str,
        _size: i64,
    ) -> Result<Option<Box<dyn AsyncRead + Send + Unpin>>, CacheError> {
        let path = self.entry_path(kind, hash);
        match tokio::fs::File::open(&path).await {
            Ok(file) => {
                // Promote in LRU
                let key = Self::lru_key(kind, hash);
                let mut lru = self.lru.lock().await;
                lru.promote(&key);
                Ok(Some(Box::new(file)))
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(CacheError::Io(e.to_string())),
        }
    }

    async fn put(
        &self,
        kind: EntryKind,
        hash: &str,
        logical_size: i64,
        mut data: Box<dyn AsyncRead + Send + Unpin>,
    ) -> Result<(), CacheError> {
        let needed = if logical_size > 0 {
            logical_size as u64
        } else {
            0
        };

        // Replacing an entry frees its old bytes, so only the growth needs room.
        let key = Self::lru_key(kind, hash);
        evict_to_fit(
            &self.lru,
            &self.current_size,
            self.max_size,
            needed,
            &key,
            &self.root,
        )
        .await?;

        let tmp = TmpGuard(Some(self.tmp_path(kind, hash)));
        let tmp_path = tmp.0.clone().expect("armed");
        let final_path = self.entry_path(kind, hash);

        // Write to temp file with hashing
        let file = tokio::fs::File::create(&tmp_path)
            .await
            .map_err(|e| CacheError::Io(e.to_string()))?;
        let writer = BufWriter::new(file);
        let mut hashing_writer = HashingWriter::new(writer);

        // A declared size bounds the stream (a longer one is a mismatch anyway); an unknown size
        // can only be bounded by the store limit, so those streams are rationed.
        let _unknown_permit = if logical_size < 0 {
            Some(self.unknown_size_streams.try_acquire().map_err(|_| {
                CacheError::BackendUnavailable("too many uploads of unknown size in flight".into())
            })?)
        } else {
            None
        };
        let declared_cap = (logical_size >= 0).then_some(needed);
        let mut buf = vec![0u8; 65536];
        let mut streamed = 0u64;
        loop {
            let n = data
                .read(&mut buf)
                .await
                .map_err(|e| CacheError::Io(e.to_string()))?;
            if n == 0 {
                break;
            }
            streamed += n as u64;
            if declared_cap.is_some_and(|c| streamed > c) {
                return Err(CacheError::SizeMismatch {
                    expected: logical_size,
                    actual: streamed as i64,
                });
            }
            if self.max_size > 0 && streamed > self.max_size {
                return Err(CacheError::TooLarge {
                    size: streamed,
                    max: self.max_size,
                });
            }
            hashing_writer
                .write_all(&buf[..n])
                .await
                .map_err(|e| CacheError::Io(e.to_string()))?;
        }
        hashing_writer
            .flush()
            .await
            .map_err(|e| CacheError::Io(e.to_string()))?;

        let actual_written = hashing_writer.bytes_written();
        if logical_size < 0 {
            // The size was unknown up front, so room is made now that it is known.
            evict_to_fit(
                &self.lru,
                &self.current_size,
                self.max_size,
                actual_written as u64,
                &key,
                &self.root,
            )
            .await?;
        }

        // Build the expected digest for verification.
        // When logical_size < 0 (unknown), use actual written size.
        let effective_size = if logical_size < 0 {
            actual_written
        } else {
            logical_size
        };

        let expected = Digest::new(hash, effective_size)
            .map_err(|e| CacheError::InvalidDigest(e.to_string()))?;

        // Only CAS blobs are content-addressed; an AC key is the action digest, not the
        // hash of the stored ActionResult.
        let verified = match kind {
            EntryKind::CAS => hashing_writer.finalize(&expected),
            EntryKind::AC if actual_written != effective_size => Err(CacheError::SizeMismatch {
                expected: effective_size,
                actual: actual_written,
            }),
            EntryKind::AC => Ok(()),
        };
        match verified {
            Ok(()) => {
                let actual_size = actual_written as u64;
                let key = Self::lru_key(kind, hash);
                let info = self.action_info(kind, &tmp_path, actual_size).await;
                // Rename and LRU push happen under one lock with no await between them, so a
                // concurrent evict/delete never sees the file without its entry (or vice versa)
                // and a cancelled put cannot leave a live file untracked.
                let mut lru = self.lru.lock().await;
                std::fs::rename(&tmp_path, &final_path)
                    .map_err(|e| CacheError::Io(e.to_string()))?;
                tmp.disarm();
                let pushed = lru.record(&key, actual_size, info.as_ref());
                self.current_size.fetch_add(actual_size, Ordering::Relaxed);
                if let Some((k, old)) = pushed {
                    sub_saturating(&self.current_size, old);
                    if k != key {
                        // LRU at capacity: the dropped entry's file must go too.
                        let _ = std::fs::remove_file(self.root.join(&k));
                    }
                }
                Ok(())
            }
            Err(e) => Err(e),
        }
    }

    async fn delete(&self, kind: EntryKind, hash: &str) -> Result<(), CacheError> {
        let path = self.entry_path(kind, hash);
        let key = Self::lru_key(kind, hash);
        // Unlink and untrack under the lock so a racing put cannot land between them.
        let mut lru = self.lru.lock().await;
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(CacheError::Io(e.to_string())),
        }
        if let Some(size) = lru.remove(&key) {
            sub_saturating(&self.current_size, size);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bazel_cache_proxy_core::{backend::StorageBackend, entry_kind::EntryKind};
    use tempfile::TempDir;

    async fn make_backend(max_size: u64) -> (DiskBackend, TempDir) {
        let dir = TempDir::new().unwrap();
        let backend = DiskBackend::new(dir.path().to_path_buf(), max_size)
            .await
            .unwrap();
        (backend, dir)
    }

    async fn put_bytes(backend: &DiskBackend, kind: EntryKind, data: &[u8]) -> String {
        use sha2::{Digest as Sha2Digest, Sha256};
        let hash = format!("{:x}", Sha256::digest(data));
        let reader = std::io::Cursor::new(data.to_vec());
        backend
            .put(kind, &hash, data.len() as i64, Box::new(reader))
            .await
            .unwrap();
        hash
    }

    #[tokio::test]
    async fn disk_backend_contract_contains_before_put() {
        let (backend, _dir) = make_backend(1024 * 1024).await;
        let hash = "a".repeat(64);
        assert_eq!(
            backend.contains(EntryKind::CAS, &hash, 0).await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn disk_backend_put_then_contains_returns_some() {
        let (backend, _dir) = make_backend(1024 * 1024).await;
        let data = b"hello world";
        let hash = put_bytes(&backend, EntryKind::CAS, data).await;
        let size = backend
            .contains(EntryKind::CAS, &hash, data.len() as i64)
            .await
            .unwrap();
        assert_eq!(size, Some(data.len() as i64));
    }

    #[tokio::test]
    async fn disk_backend_put_then_get_returns_correct_bytes() {
        let (backend, _dir) = make_backend(1024 * 1024).await;
        let data = b"test content for get";
        let hash = put_bytes(&backend, EntryKind::CAS, data).await;
        let mut reader = backend
            .get(EntryKind::CAS, &hash, data.len() as i64)
            .await
            .unwrap()
            .unwrap();
        let mut buf = Vec::new();
        reader.read_to_end(&mut buf).await.unwrap();
        assert_eq!(buf, data);
    }

    #[tokio::test]
    async fn disk_backend_delete_removes_entry() {
        let (backend, _dir) = make_backend(1024 * 1024).await;
        let data = b"to be deleted";
        let hash = put_bytes(&backend, EntryKind::CAS, data).await;
        backend.delete(EntryKind::CAS, &hash).await.unwrap();
        assert_eq!(
            backend.contains(EntryKind::CAS, &hash, 0).await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn disk_backend_delete_nonexistent_is_ok() {
        let (backend, _dir) = make_backend(1024 * 1024).await;
        let hash = "b".repeat(64);
        assert!(backend.delete(EntryKind::CAS, &hash).await.is_ok());
    }

    #[tokio::test]
    async fn disk_backend_ac_and_cas_are_isolated() {
        let (backend, _dir) = make_backend(1024 * 1024).await;
        let data = b"action result";
        let hash = put_bytes(&backend, EntryKind::AC, data).await;
        // AC entry does NOT appear in CAS
        assert_eq!(
            backend.contains(EntryKind::CAS, &hash, 0).await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn disk_backend_uses_ac_cas_subdirs() {
        let (backend, dir) = make_backend(1024 * 1024).await;
        let data = b"subdir test";

        use sha2::{Digest as Sha2Digest, Sha256};
        let hash = format!("{:x}", Sha256::digest(data));

        let ac_reader = std::io::Cursor::new(data.to_vec());
        backend
            .put(EntryKind::AC, &hash, data.len() as i64, Box::new(ac_reader))
            .await
            .unwrap();
        let cas_reader = std::io::Cursor::new(data.to_vec());
        backend
            .put(
                EntryKind::CAS,
                &hash,
                data.len() as i64,
                Box::new(cas_reader),
            )
            .await
            .unwrap();

        assert!(dir.path().join("AC").join(&hash).exists());
        assert!(dir.path().join("CAS").join(&hash).exists());
    }

    #[tokio::test]
    async fn disk_backend_lru_eviction_removes_lru_entry() {
        // max 1024 bytes — write 3 × 400-byte blobs (1200 total), LRU should be evicted
        let (backend, _dir) = make_backend(1024).await;

        let data1 = vec![1u8; 400];
        let data2 = vec![2u8; 400];
        let data3 = vec![3u8; 400];

        let hash1 = put_bytes(&backend, EntryKind::CAS, &data1).await;
        let hash2 = put_bytes(&backend, EntryKind::CAS, &data2).await;
        let hash3 = put_bytes(&backend, EntryKind::CAS, &data3).await;

        // Current size should be <= 1024 + 400 (one blob's worth of slack)
        assert!(backend.current_size() <= 1024 + 400);

        // At least one entry should still exist
        let mut alive = 0usize;
        for h in [&hash1, &hash2, &hash3] {
            if backend
                .contains(EntryKind::CAS, h, 400)
                .await
                .ok()
                .and_then(|o| o)
                .is_some()
            {
                alive += 1;
            }
        }
        assert!(alive >= 1);
    }

    #[tokio::test]
    async fn disk_backend_atomic_write_uses_tmp_then_rename() {
        let (backend, dir) = make_backend(1024 * 1024).await;
        let data = b"atomic test data";

        use sha2::{Digest as Sha2Digest, Sha256};
        let hash = format!("{:x}", Sha256::digest(data));
        let tmp_path = dir.path().join("CAS").join(format!("{hash}.tmp"));
        let final_path = dir.path().join("CAS").join(&hash);

        let reader = std::io::Cursor::new(data.to_vec());
        backend
            .put(EntryKind::CAS, &hash, data.len() as i64, Box::new(reader))
            .await
            .unwrap();

        // After put: final file exists, .tmp does not
        assert!(final_path.exists());
        assert!(!tmp_path.exists());
    }

    #[tokio::test]
    async fn disk_backend_survives_restart_with_existing_data() {
        let dir = TempDir::new().unwrap();

        {
            let backend = DiskBackend::new(dir.path().to_path_buf(), 1024 * 1024)
                .await
                .unwrap();
            let data = b"persisted data";
            put_bytes(&backend, EntryKind::CAS, data).await;
        }

        // Recreate backend — should find existing data
        let backend2 = DiskBackend::new(dir.path().to_path_buf(), 1024 * 1024)
            .await
            .unwrap();
        use sha2::{Digest as Sha2Digest, Sha256};
        let hash = format!("{:x}", Sha256::digest(b"persisted data"));
        assert!(backend2
            .contains(EntryKind::CAS, &hash, 0)
            .await
            .unwrap()
            .is_some());
    }

    #[tokio::test]
    async fn a_reopened_store_evicts_by_age_not_by_directory() {
        let dir = TempDir::new().unwrap();
        let (ac, cas) = ("a".repeat(64), "b".repeat(64));
        let now = std::time::SystemTime::now();
        for (sub, name, age) in [("AC", &ac, 10), ("CAS", &cas, 100)] {
            std::fs::create_dir_all(dir.path().join(sub)).unwrap();
            let f = std::fs::File::create(dir.path().join(sub).join(name)).unwrap();
            f.set_len(400).unwrap();
            f.set_modified(now - std::time::Duration::from_secs(age))
                .unwrap();
        }
        let backend = DiskBackend::new(dir.path().to_path_buf(), 1000)
            .await
            .unwrap();
        put_bytes(&backend, EntryKind::CAS, &[7u8; 400]).await;
        assert!(backend
            .contains(EntryKind::AC, &ac, -1)
            .await
            .unwrap()
            .is_some());
        assert!(backend
            .contains(EntryKind::CAS, &cas, -1)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn disk_backend_accepts_action_cache_entry_with_unrelated_key() {
        // AC keys are action digests, not the hash of the stored ActionResult bytes.
        let (backend, _dir) = make_backend(1024 * 1024).await;
        let key = "a".repeat(64);
        let body = b"serialized ActionResult".to_vec();
        backend
            .put(
                EntryKind::AC,
                &key,
                body.len() as i64,
                Box::new(std::io::Cursor::new(body)),
            )
            .await
            .expect("AC put must not require content hash == key");
        assert!(backend
            .contains(EntryKind::AC, &key, -1)
            .await
            .unwrap()
            .is_some());
    }

    #[tokio::test]
    async fn disk_backend_rejects_action_cache_entry_with_wrong_declared_size() {
        let (backend, _dir) = make_backend(1024 * 1024).await;
        let err = backend
            .put(
                EntryKind::AC,
                &"b".repeat(64),
                999,
                Box::new(std::io::Cursor::new(b"short".to_vec())),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, CacheError::SizeMismatch { .. }));
    }

    #[tokio::test]
    async fn concurrent_puts_of_the_same_blob_all_succeed() {
        let (backend, _dir) = make_backend(1024 * 1024).await;
        let backend = std::sync::Arc::new(backend);
        let data = vec![7u8; 100_000];
        let mut tasks = Vec::new();
        for _ in 0..8 {
            let (b, d) = (backend.clone(), data.clone());
            tasks.push(tokio::spawn(async move {
                put_bytes(&b, EntryKind::CAS, &d).await
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        assert_eq!(backend.current_size(), data.len() as u64);
    }

    struct FailingReader(bool);
    impl AsyncRead for FailingReader {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            _: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            if self.0 {
                return std::task::Poll::Ready(Err(std::io::Error::other("boom")));
            }
            self.0 = true;
            buf.put_slice(b"partial");
            std::task::Poll::Ready(Ok(()))
        }
    }

    fn tmp_files(dir: &TempDir) -> usize {
        std::fs::read_dir(dir.path().join("CAS"))
            .unwrap()
            .filter(|e| {
                e.as_ref()
                    .unwrap()
                    .path()
                    .extension()
                    .is_some_and(|x| x == "tmp")
            })
            .count()
    }

    #[tokio::test]
    async fn failed_puts_leave_no_temp_files() {
        let (backend, dir) = make_backend(1024 * 1024).await;
        let hash = "a".repeat(64);
        for _ in 0..3 {
            let r = backend
                .put(EntryKind::CAS, &hash, 100, Box::new(FailingReader(false)))
                .await;
            assert!(r.is_err());
        }
        assert_eq!(tmp_files(&dir), 0);
        // A hash mismatch is cleaned up too.
        let r = backend
            .put(
                EntryKind::CAS,
                &hash,
                3,
                Box::new(std::io::Cursor::new(b"abc".to_vec())),
            )
            .await;
        assert!(r.is_err());
        assert_eq!(tmp_files(&dir), 0);
    }

    #[tokio::test]
    async fn lru_capacity_overflow_deletes_the_dropped_entry() {
        let dir = TempDir::new().unwrap();
        let backend = DiskBackend::with_lru_capacity(dir.path().to_path_buf(), 1 << 20, 2)
            .await
            .unwrap();
        let a = put_bytes(&backend, EntryKind::CAS, b"aaaa").await;
        put_bytes(&backend, EntryKind::CAS, b"bbbbb").await;
        put_bytes(&backend, EntryKind::CAS, b"cccccc").await;
        assert_eq!(backend.contains(EntryKind::CAS, &a, 4).await.unwrap(), None);
        assert_eq!(backend.current_size(), 11);
    }

    #[tokio::test]
    async fn replacing_an_entry_does_not_evict_for_its_own_bytes() {
        let (backend, _dir) = make_backend(100).await;
        let ac = "b".repeat(64);
        for _ in 0..3 {
            backend
                .put(
                    EntryKind::AC,
                    &ac,
                    80,
                    Box::new(std::io::Cursor::new(vec![1u8; 80])),
                )
                .await
                .unwrap();
        }
        assert_eq!(backend.current_size(), 80);
        assert!(backend
            .contains(EntryKind::AC, &ac, 80)
            .await
            .unwrap()
            .is_some());
    }

    #[tokio::test]
    async fn drift_below_a_victims_size_does_not_wrap_the_counter() {
        let (backend, dir) = make_backend(100).await;
        let a = put_bytes(&backend, EntryKind::CAS, &[1u8; 60]).await;
        // Simulate drift: the file is gone and the counter is below the tracked size.
        std::fs::remove_file(dir.path().join("CAS").join(&a)).unwrap();
        backend.current_size.store(50, Ordering::Relaxed);
        put_bytes(&backend, EntryKind::CAS, &[2u8; 70]).await;
        assert_eq!(
            backend.current_size(),
            70,
            "a wrapped counter would be ~2^64"
        );
        // The same guard on delete.
        backend.current_size.store(10, Ordering::Relaxed);
        let b = put_bytes(&backend, EntryKind::CAS, &[3u8; 20]).await;
        backend.current_size.store(5, Ordering::Relaxed);
        backend.delete(EntryKind::CAS, &b).await.unwrap();
        assert!(backend.current_size() < 1 << 32);
    }

    #[tokio::test]
    async fn replacing_an_entry_at_the_limit_evicts_nothing_else() {
        let (backend, _dir) = make_backend(100).await;
        let x = put_bytes(&backend, EntryKind::CAS, &[1u8; 60]).await;
        let y = put_bytes(&backend, EntryKind::CAS, &[2u8; 40]).await;
        assert_eq!(backend.current_size(), 100);
        // Same content again: a replacement needs no extra room.
        put_bytes(&backend, EntryKind::CAS, &[2u8; 40]).await;
        assert!(backend
            .contains(EntryKind::CAS, &x, 60)
            .await
            .unwrap()
            .is_some());
        assert!(backend
            .contains(EntryKind::CAS, &y, 40)
            .await
            .unwrap()
            .is_some());
        assert_eq!(backend.current_size(), 100);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn a_failed_unlink_keeps_the_victim_tracked() {
        use std::os::unix::fs::PermissionsExt;
        let (backend, dir) = make_backend(100).await;
        let x = put_bytes(&backend, EntryKind::CAS, &[1u8; 60]).await;
        let cas = dir.path().join("CAS");
        std::fs::set_permissions(&cas, std::fs::Permissions::from_mode(0o555)).unwrap();
        let writable = std::fs::File::create(cas.join("probe")).is_ok();
        if writable {
            // Running as root: permissions do not apply, so the failure cannot be forced.
            let _ = std::fs::remove_file(cas.join("probe"));
            std::fs::set_permissions(&cas, std::fs::Permissions::from_mode(0o755)).unwrap();
            return;
        }
        let r = backend
            .put(
                EntryKind::CAS,
                &"c".repeat(64),
                60,
                Box::new(std::io::Cursor::new(vec![9u8; 60])),
            )
            .await;
        std::fs::set_permissions(&cas, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(r.is_err());
        assert_eq!(backend.tracked_entries().await, 1);
        assert_eq!(backend.current_size(), 60);
        assert!(backend
            .contains(EntryKind::CAS, &x, 60)
            .await
            .unwrap()
            .is_some());
    }

    async fn try_put(backend: &DiskBackend, data: &[u8]) -> (String, Result<(), CacheError>) {
        let hash = {
            use sha2::Digest as _;
            format!("{:x}", sha2::Sha256::digest(data))
        };
        let r = backend
            .put(
                EntryKind::CAS,
                &hash,
                data.len() as i64,
                Box::new(std::io::Cursor::new(data.to_vec())),
            )
            .await;
        (hash, r)
    }

    async fn present(backend: &DiskBackend, hash: &str, size: i64) -> bool {
        backend
            .contains(EntryKind::CAS, hash, size)
            .await
            .unwrap()
            .is_some()
    }

    #[tokio::test]
    async fn a_blob_larger_than_the_store_is_rejected_without_evicting_anything() {
        let (backend, _dir) = make_backend(100).await;
        let mut kept = vec![];
        for i in 0..5u8 {
            kept.push(put_bytes(&backend, EntryKind::CAS, &[i; 10]).await);
        }
        let (big, r) = try_put(&backend, &[9u8; 150]).await;
        assert!(matches!(
            r,
            Err(CacheError::TooLarge {
                size: 150,
                max: 100
            })
        ));
        for h in &kept {
            assert!(present(&backend, h, 10).await, "small blob was evicted");
        }
        assert!(!present(&backend, &big, 150).await);
        assert_eq!(backend.current_size(), 50);
        assert_eq!(backend.tracked_entries().await, 5);
        assert_eq!(tmp_files(&_dir), 0);
    }

    #[tokio::test]
    async fn a_blob_exactly_the_store_size_is_admitted() {
        let (backend, _dir) = make_backend(100).await;
        let old = put_bytes(&backend, EntryKind::CAS, &[1u8; 10]).await;
        let (h, r) = try_put(&backend, &[2u8; 100]).await;
        r.unwrap();
        assert!(present(&backend, &h, 100).await);
        assert!(!present(&backend, &old, 10).await);
        assert_eq!(backend.current_size(), 100);
    }

    #[tokio::test]
    async fn a_blob_that_fits_after_eviction_evicts_only_the_oldest_entries_needed() {
        let (backend, _dir) = make_backend(100).await;
        let mut hs = vec![];
        for i in 0..5u8 {
            hs.push(put_bytes(&backend, EntryKind::CAS, &[i; 20]).await);
        }
        // 100 used; 50 more needs three 20-byte victims (60 freed), oldest first.
        let (h, r) = try_put(&backend, &[7u8; 50]).await;
        r.unwrap();
        for (i, k) in hs.iter().enumerate() {
            assert_eq!(present(&backend, k, 20).await, i >= 3, "entry {i}");
        }
        assert!(present(&backend, &h, 50).await);
        assert_eq!(backend.current_size(), 90);
    }

    #[tokio::test]
    async fn eviction_never_removes_the_entry_being_replaced() {
        let (backend, _dir) = make_backend(100).await;
        let ac = "d".repeat(64);
        // The replaced AC entry is the oldest, so it would be the first victim.
        backend
            .put(
                EntryKind::AC,
                &ac,
                40,
                Box::new(std::io::Cursor::new(vec![1u8; 40])),
            )
            .await
            .unwrap();
        let other = put_bytes(&backend, EntryKind::CAS, &[2u8; 60]).await;
        backend
            .put(
                EntryKind::AC,
                &ac,
                70,
                Box::new(std::io::Cursor::new(vec![3u8; 70])),
            )
            .await
            .unwrap();
        // 70 replaces 40, so 60 must go; the replaced entry itself is credited, not evicted.
        assert!(!present(&backend, &other, 60).await);
        assert_eq!(backend.current_size(), 70);
        assert_eq!(backend.tracked_entries().await, 1);
    }

    #[tokio::test]
    async fn an_unknown_size_stream_larger_than_the_store_is_rejected_without_evicting() {
        let (backend, dir) = make_backend(100).await;
        let small = put_bytes(&backend, EntryKind::CAS, &[1u8; 30]).await;
        let data = vec![5u8; 150];
        let hash = {
            use sha2::Digest as _;
            format!("{:x}", sha2::Sha256::digest(&data))
        };
        let r = backend
            .put(
                EntryKind::CAS,
                &hash,
                -1,
                Box::new(std::io::Cursor::new(data)),
            )
            .await;
        assert!(matches!(r, Err(CacheError::TooLarge { .. })), "{r:?}");
        assert!(present(&backend, &small, 30).await);
        assert_eq!(backend.current_size(), 30);
        assert_eq!(tmp_files(&dir), 0);
    }

    #[tokio::test]
    async fn an_unknown_size_stream_that_fits_after_eviction_stays_within_the_limit() {
        let (backend, _dir) = make_backend(100).await;
        let mut hs = vec![];
        for i in 0..3u8 {
            hs.push(put_bytes(&backend, EntryKind::CAS, &[i; 30]).await);
        }
        let data = vec![9u8; 50];
        let hash = {
            use sha2::Digest as _;
            format!("{:x}", sha2::Sha256::digest(&data))
        };
        backend
            .put(
                EntryKind::CAS,
                &hash,
                -1,
                Box::new(std::io::Cursor::new(data)),
            )
            .await
            .unwrap();
        assert!(backend.current_size() <= 100, "{}", backend.current_size());
        assert!(!present(&backend, &hs[0], 30).await);
        assert!(present(&backend, &hs[2], 30).await);
        assert!(present(&backend, &hash, 50).await);
    }

    #[tokio::test]
    async fn a_stream_longer_than_its_declared_size_stops_at_the_declared_size() {
        let (backend, dir) = make_backend(1 << 20).await;
        let data = vec![4u8; 500_000];
        let hash = {
            use sha2::Digest as _;
            format!("{:x}", sha2::Sha256::digest(&data))
        };
        // Counts what the backend consumes: a liar must not get the whole stream written.
        let consumed = Arc::new(AtomicU64::new(0));
        let r = backend
            .put(
                EntryKind::CAS,
                &hash,
                10,
                Box::new(CountingReader(std::io::Cursor::new(data), consumed.clone())),
            )
            .await;
        assert!(matches!(r, Err(CacheError::SizeMismatch { .. })), "{r:?}");
        assert!(
            consumed.load(Ordering::Relaxed) <= 65536,
            "read past the first chunk"
        );
        assert_eq!(tmp_files(&dir), 0);
    }

    struct CountingReader(std::io::Cursor<Vec<u8>>, Arc<AtomicU64>);

    impl AsyncRead for CountingReader {
        fn poll_read(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<std::io::Result<()>> {
            let before = buf.filled().len();
            let r = std::pin::Pin::new(&mut self.0).poll_read(cx, buf);
            self.1
                .fetch_add((buf.filled().len() - before) as u64, Ordering::Relaxed);
            r
        }
    }

    #[tokio::test]
    async fn only_a_few_unknown_size_streams_run_at_once() {
        let (backend, _dir) = make_backend(1 << 20).await;
        let backend = Arc::new(backend);
        let mut held = vec![];
        for i in 0..MAX_UNKNOWN_SIZE_STREAMS {
            let (tx, rx) = tokio::io::duplex(64);
            let b = backend.clone();
            let hash = format!("{i:064x}");
            held.push((
                tx,
                tokio::spawn(async move { b.put(EntryKind::CAS, &hash, -1, Box::new(rx)).await }),
            ));
        }
        for _ in 0..5000 {
            if backend.unknown_size_streams.available_permits() == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
        let (_, r) = try_put_unknown(&backend, b"extra").await;
        assert!(matches!(r, Err(CacheError::BackendUnavailable(_))), "{r:?}");
        drop(held);
    }

    async fn try_put_unknown(
        backend: &DiskBackend,
        data: &[u8],
    ) -> (String, Result<(), CacheError>) {
        let hash = {
            use sha2::Digest as _;
            format!("{:x}", sha2::Sha256::digest(data))
        };
        let r = backend
            .put(
                EntryKind::CAS,
                &hash,
                -1,
                Box::new(std::io::Cursor::new(data.to_vec())),
            )
            .await;
        (hash, r)
    }

    #[tokio::test]
    async fn counter_drift_is_resynced_instead_of_rejecting_blobs_that_fit() {
        let (backend, _dir) = make_backend(100).await;
        let a = put_bytes(&backend, EntryKind::CAS, &[1u8; 30]).await;
        // Counter drifted far above what the tracked entries hold.
        backend.current_size.store(10_000, Ordering::Relaxed);
        let (b, r) = try_put(&backend, &[2u8; 50]).await;
        r.unwrap();
        assert!(present(&backend, &a, 30).await);
        assert!(present(&backend, &b, 50).await);
        assert_eq!(backend.current_size(), 80);
    }

    mod by_value {
        use super::*;
        use crate::value::exec_metadata;
        use bazel_cache_proxy_core::proto::reapi::{ActionResult, Digest as CasDigest, OutputFile};
        use prost::Message;
        use sha2::{Digest as _, Sha256};

        async fn blob(b: &DiskBackend, tag: &str, len: usize) -> String {
            let data = tag.repeat(len / tag.len() + 1).as_bytes()[..len].to_vec();
            put_bytes(b, EntryKind::CAS, &data).await
        }

        async fn action(b: &DiskBackend, key: &str, outs: &[(&str, i64)], cost_s: u64) -> String {
            let ar = ActionResult {
                output_files: outs
                    .iter()
                    .map(|(h, n)| OutputFile {
                        path: "o".into(),
                        digest: Some(CasDigest {
                            hash: (*h).into(),
                            size_bytes: *n,
                        }),
                        ..Default::default()
                    })
                    .collect(),
                execution_metadata: exec_metadata(cost_s * 1_000_000),
                ..Default::default()
            }
            .encode_to_vec();
            let k = format!("{:x}", Sha256::digest(key.as_bytes()));
            b.put(
                EntryKind::AC,
                &k,
                ar.len() as i64,
                Box::new(std::io::Cursor::new(ar)),
            )
            .await
            .unwrap();
            k
        }

        async fn has(b: &DiskBackend, kind: EntryKind, h: &str) -> bool {
            b.contains(kind, h, 0).await.unwrap().is_some()
        }

        async fn store(policy: EvictionPolicy) -> (DiskBackend, TempDir) {
            let dir = TempDir::new().unwrap();
            let b = DiskBackend::with_policy(dir.path().to_path_buf(), 2500, policy)
                .await
                .unwrap();
            (b, dir)
        }

        /// An hour-long action first, then a cheap one, then enough new data to force eviction.
        async fn pressure(b: &DiskBackend) -> (String, String, String, String) {
            let (o1, o2) = (blob(b, "exp", 900).await, blob(b, "cheap", 900).await);
            let exp = action(b, "exp", &[(&o1, 900)], 3600).await;
            let cheap = action(b, "cheap", &[(&o2, 900)], 1).await;
            blob(b, "fresh", 600).await;
            (exp, o1, cheap, o2)
        }

        #[tokio::test]
        async fn value_evicts_the_cheap_action_whole_and_keeps_the_expensive_one() {
            let (b, _d) = store(EvictionPolicy::Value).await;
            let (exp, o1, cheap, o2) = pressure(&b).await;
            assert!(has(&b, EntryKind::AC, &exp).await && has(&b, EntryKind::CAS, &o1).await);
            assert!(
                !has(&b, EntryKind::AC, &cheap).await,
                "cheap action result survived"
            );
            assert!(
                !has(&b, EntryKind::CAS, &o2).await,
                "cheap action output survived"
            );
            assert!(b.current_size() <= 2500);
        }

        #[tokio::test]
        async fn lru_evicts_the_oldest_action_however_expensive() {
            let (b, _d) = store(EvictionPolicy::Lru).await;
            let (exp, o1, ..) = pressure(&b).await;
            assert!(
                !has(&b, EntryKind::CAS, &o1).await,
                "oldest output should go first"
            );
            assert!(!has(&b, EntryKind::AC, &exp).await || !has(&b, EntryKind::CAS, &o1).await);
        }

        #[tokio::test]
        async fn a_hit_makes_an_action_new_again() {
            let (b, _d) = store(EvictionPolicy::Value).await;
            let (o1, o2) = (blob(&b, "one", 900).await, blob(&b, "two", 900).await);
            let one = action(&b, "one", &[(&o1, 900)], 10).await;
            let two = action(&b, "two", &[(&o2, 900)], 10).await;
            assert!(b.contains(EntryKind::AC, &one, 0).await.unwrap().is_some());
            blob(&b, "fresh", 600).await;
            assert!(has(&b, EntryKind::AC, &one).await && has(&b, EntryKind::CAS, &o1).await);
            assert!(!has(&b, EntryKind::AC, &two).await && !has(&b, EntryKind::CAS, &o2).await);
        }

        #[tokio::test]
        async fn a_blob_shared_with_a_surviving_action_is_not_evicted() {
            let (b, _d) = store(EvictionPolicy::Value).await;
            let (shared, own) = (blob(&b, "shared", 900).await, blob(&b, "own", 400).await);
            let cheap = action(&b, "cheap", &[(&shared, 900), (&own, 400)], 1).await;
            let dear = action(&b, "dear", &[(&shared, 900)], 5000).await;
            blob(&b, "fresh", 1000).await;
            assert!(!has(&b, EntryKind::AC, &cheap).await && !has(&b, EntryKind::CAS, &own).await);
            assert!(has(&b, EntryKind::AC, &dear).await && has(&b, EntryKind::CAS, &shared).await);
        }

        #[tokio::test]
        async fn a_reopened_store_ranks_by_the_cost_recorded_in_its_action_results() {
            let dir = TempDir::new().unwrap();
            let (exp, o1, cheap, o2) = {
                let b =
                    DiskBackend::with_policy(dir.path().to_path_buf(), 2500, EvictionPolicy::Value)
                        .await
                        .unwrap();
                let (o1, o2) = (blob(&b, "exp", 900).await, blob(&b, "cheap", 900).await);
                // The cheap one is the newer: only its recorded cost can save the old one.
                let exp = action(&b, "exp", &[(&o1, 900)], 3600).await;
                let cheap = action(&b, "cheap", &[(&o2, 900)], 1).await;
                (exp, o1, cheap, o2)
            };
            let b = DiskBackend::with_policy(dir.path().to_path_buf(), 2500, EvictionPolicy::Value)
                .await
                .unwrap();
            blob(&b, "fresh", 600).await;
            assert!(has(&b, EntryKind::AC, &exp).await && has(&b, EntryKind::CAS, &o1).await);
            assert!(!has(&b, EntryKind::AC, &cheap).await && !has(&b, EntryKind::CAS, &o2).await);
        }

        #[tokio::test]
        async fn outputs_uploaded_before_their_action_result_survive_pressure_from_dearer_actions()
        {
            let dir = TempDir::new().unwrap();
            let b = DiskBackend::with_policy(dir.path().to_path_buf(), 3700, EvictionPolicy::Value)
                .await
                .unwrap();
            let c = blob(&b, "c", 100).await;
            action(&b, "cheap", &[(&c, 100)], 1).await;
            for i in 0..3 {
                let o = blob(&b, &format!("dear{i}"), 800).await;
                action(&b, &format!("dear{i}"), &[(&o, 800)], 3600).await;
            }
            let (o1, o2) = (blob(&b, "up1", 700).await, blob(&b, "up2", 700).await);
            let ac = action(&b, "new", &[(&o1, 700), (&o2, 700)], 3600).await;
            assert!(has(&b, EntryKind::AC, &ac).await);
            assert!(has(&b, EntryKind::CAS, &o1).await && has(&b, EntryKind::CAS, &o2).await);
        }

        #[tokio::test]
        async fn deleting_an_action_result_leaves_its_outputs_evictable_one_by_one() {
            let (b, _d) = store(EvictionPolicy::Value).await;
            let o1 = blob(&b, "one", 900).await;
            let one = action(&b, "one", &[(&o1, 900)], 99).await;
            b.delete(EntryKind::AC, &one).await.unwrap();
            let (o2, o3) = (blob(&b, "two", 900).await, blob(&b, "three", 900).await);
            assert!(
                !has(&b, EntryKind::CAS, &o1).await,
                "oldest loose blob should go first"
            );
            assert!(has(&b, EntryKind::CAS, &o2).await && has(&b, EntryKind::CAS, &o3).await);
        }
    }
}
