use crate::{entry_kind::EntryKind, error::CacheError};
use async_trait::async_trait;
use std::sync::Arc;
use tokio::io::AsyncRead;

/// Outcome of [`StorageBackend::flush`].
#[derive(Debug, Default, Clone, PartialEq, Eq, serde::Serialize)]
pub struct FlushReport {
    pub packs_uploaded: u64,
    pub blobs_uploaded: u64,
    pub bytes_uploaded: u64,
    /// The whole cache was rewritten instead of appending new packs.
    pub compacted: bool,
    pub manifest_key: Option<String>,
    /// Why nothing was published (nothing new, uploads disabled).
    pub skipped_reason: Option<String>,
    /// Published, but something may be missing from the manifest (e.g. a concurrent run kept
    /// hiding it); the next flush rewrites everything.
    pub incomplete: Option<String>,
    /// Some packs could not be uploaded (service errors, `max_packs`, or the flush deadline).
    /// What did upload is published and the rest stays pending for the next flush.
    pub partial: bool,
    /// Packs that failed to build or upload and were skipped.
    pub packs_failed: u64,
    /// Blobs left unpublished by this flush (still on local disk; the next flush retries).
    pub blobs_pending: u64,
    /// CAS blobs left out of a rewrite because no action result reaches them.
    pub blobs_swept: u64,
    /// Blobs currently quarantined (kept local, not published); see the configuration reference.
    pub blobs_quarantined: u64,
    /// Human-readable reasons for `partial`, one per failed or skipped pack.
    pub warnings: Vec<String>,
}

/// Pluggable async storage backend for cache entries.
///
/// All methods are idempotent:
/// - `put` with the same hash twice is a no-op (last write wins).
/// - `delete` on a non-existent entry returns `Ok(())`.
/// - `contains` never mutates state.
///
/// `get` and `put` operate on raw bytes; callers are responsible for
/// encoding/decoding higher-level types (e.g., protobuf `ActionResult`).
#[async_trait]
pub trait StorageBackend: Send + Sync + 'static {
    /// Returns `Some(size_bytes)` if the entry exists, `None` if not found.
    async fn contains(
        &self,
        kind: EntryKind,
        hash: &str,
        size: i64,
    ) -> Result<Option<i64>, CacheError>;

    /// Returns a streaming reader for the entry, or `None` if not found.
    async fn get(
        &self,
        kind: EntryKind,
        hash: &str,
        size: i64,
    ) -> Result<Option<Box<dyn AsyncRead + Send + Unpin>>, CacheError>;

    /// Writes `data` as a cache entry. Idempotent.
    ///
    /// `logical_size` is the uncompressed content length in bytes.
    /// Implementations that do not verify this value should still accept it
    /// for preflight size checks.
    async fn put(
        &self,
        kind: EntryKind,
        hash: &str,
        logical_size: i64,
        data: Box<dyn AsyncRead + Send + Unpin>,
    ) -> Result<(), CacheError>;

    /// Removes the entry. Returns `Ok(())` if the entry did not exist.
    async fn delete(&self, kind: EntryKind, hash: &str) -> Result<(), CacheError>;

    /// Publishes pending writes to durable storage. A no-op for backends that write through.
    async fn flush(&self) -> Result<FlushReport, CacheError> {
        Ok(FlushReport::default())
    }

    /// [`flush`](Self::flush) that must finish its own work by `cutoff` (absolute, so time spent
    /// waiting for a lock counts). A backend that ignores it is still bounded by the caller's
    /// timeout, but cannot wind down cleanly.
    async fn flush_by(
        &self,
        _cutoff: Option<tokio::time::Instant>,
    ) -> Result<FlushReport, CacheError> {
        self.flush().await
    }
}

/// Blanket impl so `Arc<T>` can be used wherever `T: StorageBackend`.
#[async_trait]
impl<T: StorageBackend> StorageBackend for Arc<T> {
    async fn contains(
        &self,
        kind: EntryKind,
        hash: &str,
        size: i64,
    ) -> Result<Option<i64>, CacheError> {
        (**self).contains(kind, hash, size).await
    }

    async fn get(
        &self,
        kind: EntryKind,
        hash: &str,
        size: i64,
    ) -> Result<Option<Box<dyn AsyncRead + Send + Unpin>>, CacheError> {
        (**self).get(kind, hash, size).await
    }

    async fn put(
        &self,
        kind: EntryKind,
        hash: &str,
        logical_size: i64,
        data: Box<dyn AsyncRead + Send + Unpin>,
    ) -> Result<(), CacheError> {
        (**self).put(kind, hash, logical_size, data).await
    }

    async fn delete(&self, kind: EntryKind, hash: &str) -> Result<(), CacheError> {
        (**self).delete(kind, hash).await
    }

    async fn flush(&self) -> Result<FlushReport, CacheError> {
        (**self).flush().await
    }

    async fn flush_by(
        &self,
        cutoff: Option<tokio::time::Instant>,
    ) -> Result<FlushReport, CacheError> {
        (**self).flush_by(cutoff).await
    }
}
