use bazel_cache_proxy_core::error::CacheError;
use lru::LruCache;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::Mutex;

/// Make room for `needed` bytes stored under `key`, evicting the fewest entries, oldest first.
///
/// All accounting happens under the LRU lock, which every other mutation of `current_size` also
/// holds. An existing entry under `key` is credited (its bytes are freed by the replacement) and
/// is never itself a victim. If the blob cannot fit even with every other entry gone, nothing is
/// evicted and `CacheError::TooLarge` is returned. `max_size == 0` means unbounded.
pub async fn evict_to_fit(
    lru: &Mutex<LruCache<String, u64>>,
    current_size: &AtomicU64,
    max_size: u64,
    needed: u64,
    key: &str,
    root: &Path,
) -> Result<(), CacheError> {
    if max_size == 0 {
        return Ok(());
    }
    if needed > max_size {
        return Err(CacheError::TooLarge {
            size: needed,
            max: max_size,
        });
    }
    let mut lru = lru.lock().await;
    let replaced = lru.peek(key).copied().unwrap_or(0);
    let projected = current_size
        .load(Ordering::Relaxed)
        .saturating_sub(replaced)
        .saturating_add(needed);
    let mut to_free = projected.saturating_sub(max_size);
    if to_free == 0 {
        return Ok(());
    }
    // Plan first: an unsatisfiable request must leave the store untouched.
    let mut victims = Vec::new();
    for (k, size) in lru.iter().rev() {
        if k == key {
            continue;
        }
        victims.push(k.clone());
        to_free = to_free.saturating_sub(*size);
        if to_free == 0 {
            break;
        }
    }
    if to_free > 0 {
        return Err(CacheError::TooLarge {
            size: needed,
            max: max_size,
        });
    }
    for victim in victims {
        let path = root.join(victim.replace('/', std::path::MAIN_SEPARATOR_STR));
        match std::fs::remove_file(&path) {
            Ok(()) => {}
            // Already gone: still release the accounting.
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => {
                // The file is still on disk, so it stays tracked and the put fails.
                tracing::warn!("eviction: failed to remove {path:?}: {e}");
                return Err(CacheError::Io(format!("eviction failed: {e}")));
            }
        }
        if let Some(size) = lru.pop(&victim) {
            sub_saturating(current_size, size);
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
