use bazel_cache_proxy_core::error::CacheError;
use lru::LruCache;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::Mutex;

/// Evict LRU entries until `current_size + needed <= max_size`.
///
/// `credit` is `(key, bytes)` of an entry the caller is about to replace: its bytes are freed by
/// the replacement and so need no room, unless eviction removes that very entry first.
/// Each victim is popped and unlinked under the LRU lock so a concurrent put or delete never
/// observes the file and its entry out of step.
pub async fn evict_to_fit(
    lru: &Mutex<LruCache<String, u64>>,
    current_size: &AtomicU64,
    max_size: u64,
    needed: u64,
    credit: (&str, u64),
    root: &Path,
) -> Result<(), CacheError> {
    let mut credit_bytes = credit.1;
    loop {
        let current = current_size.load(Ordering::Relaxed);
        if max_size == 0 || current + needed.saturating_sub(credit_bytes) <= max_size {
            break;
        }
        let mut lru = lru.lock().await;
        let Some((key, size)) = lru.pop_lru() else {
            break; // nothing left to evict
        };
        let path = root.join(key.replace('/', std::path::MAIN_SEPARATOR_STR));
        match std::fs::remove_file(&path) {
            Ok(()) => {
                sub_saturating(current_size, size);
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // Already gone: still release the accounting.
                sub_saturating(current_size, size);
            }
            Err(e) => {
                // The file is still on disk, so keep it tracked and stop rather than spin.
                tracing::warn!("eviction: failed to remove {path:?}: {e}");
                lru.push(key, size);
                break;
            }
        }
        if key == credit.0 {
            credit_bytes = 0;
        }
    }
    Ok(())
}

/// Subtracts without wrapping: if accounting ever drifted below `n`, a wrap to ~2^64 would make
/// every later `put` evict the whole cache.
pub(crate) fn sub_saturating(counter: &AtomicU64, n: u64) {
    let mut cur = counter.load(Ordering::Relaxed);
    while let Err(seen) = counter.compare_exchange_weak(
        cur,
        cur.saturating_sub(n),
        Ordering::Relaxed,
        Ordering::Relaxed,
    ) {
        cur = seen;
    }
}
