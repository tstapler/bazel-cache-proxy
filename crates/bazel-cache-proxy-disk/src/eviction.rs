use crate::value::{tree_file_digests, ActionInfo, Key, ValueIndex, READ_CAP};
use bazel_cache_proxy_core::{entry_kind::EntryKind, error::CacheError};
use lru::LruCache;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::Mutex;

/// What a bounded store knows about its entries. `lru` is the ground truth for sizes and
/// recency; `value` (present under the `value` policy) decides who goes first and keeps
/// every action together with the blobs it names.
pub struct Tracker {
    pub(crate) lru: LruCache<String, u64>,
    pub(crate) value: Option<ValueIndex>,
}

fn key_of(lru_key: &str) -> Option<Key> {
    let (kind, hash) = lru_key.split_once('/')?;
    match kind {
        "AC" => Some((EntryKind::AC, hash.to_owned())),
        "CAS" => Some((EntryKind::CAS, hash.to_owned())),
        _ => None,
    }
}

fn lru_key_of(key: &Key) -> String {
    format!("{}/{}", key.0.path_segment(), key.1)
}

impl Tracker {
    pub fn new(lru: LruCache<String, u64>, value: Option<ValueIndex>) -> Self {
        Self { lru, value }
    }

    /// A read of `key`: it becomes the most recent and, under `value`, as valuable as new.
    pub fn promote(&mut self, key: &str) {
        self.lru.promote(key);
        let (Some(ix), Some((kind, hash))) = (self.value.as_mut(), key_of(key)) else {
            return;
        };
        match kind {
            EntryKind::AC => ix.touch_action(&hash),
            EntryKind::CAS => ix.touch_blob(&hash),
        }
    }

    /// Starts tracking `key` (replacing an earlier entry under it). Returns what the LRU gave up
    /// to make room: the replaced entry (same key) or, at capacity, the oldest one.
    pub fn record(
        &mut self,
        key: &str,
        size: u64,
        info: Option<&ActionInfo>,
    ) -> Option<(String, u64)> {
        let pushed = self.lru.push(key.to_owned(), size);
        let Some(ix) = self.value.as_mut() else {
            return pushed;
        };
        if let Some((k, _)) = pushed.as_ref().filter(|(k, _)| k != key) {
            if let Some(dropped) = key_of(k) {
                ix.forget(&dropped, false);
            }
        }
        match key_of(key) {
            Some((EntryKind::AC, h)) => {
                ix.insert_action(&h, size, info.unwrap_or(&ActionInfo::default()))
            }
            Some((EntryKind::CAS, h)) => ix.insert_blob(&h, size, false),
            None => {}
        }
        pushed
    }

    /// Stops tracking `key` after it was deleted on purpose; returns its size if it was tracked.
    pub fn remove(&mut self, key: &str) -> Option<u64> {
        let size = self.lru.pop(key);
        if let (Some(ix), Some(k)) = (self.value.as_mut(), key_of(key)) {
            ix.forget(&k, false);
        }
        size
    }
}

/// Make room for `needed` bytes stored under `key`, evicting the fewest entries, oldest first.
///
/// All accounting happens under the LRU lock, which every other mutation of `current_size` also
/// holds. An existing entry under `key` is credited (its bytes are freed by the replacement) and
/// is never itself a victim. If the blob cannot fit even with every other entry gone, nothing is
/// evicted and `CacheError::TooLarge` is returned. `max_size == 0` means unbounded.
pub async fn evict_to_fit(
    lru: &Mutex<Tracker>,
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
    let replaced = lru.lru.peek(key).copied().unwrap_or(0);
    let mut victims = plan(
        &lru,
        key,
        current_size.load(Ordering::Relaxed),
        replaced,
        needed,
        max_size,
    );
    if victims.is_none() {
        // Only counter drift can make an otherwise-fitting blob unsatisfiable: the tracked entries
        // are the ground truth, so resync rather than reject every later blob.
        let tracked: u64 = lru.lru.iter().map(|(_, s)| *s).sum();
        let counted = current_size.swap(tracked, Ordering::Relaxed);
        if counted != tracked {
            tracing::warn!(counted, tracked, "eviction: size counter drifted, resynced");
        }
        victims = plan(&lru, key, tracked, replaced, needed, max_size);
    }
    // Unsatisfiable even with every other entry gone is unreachable once `needed <= max_size`,
    // but must still leave the store untouched.
    let Some(victims) = victims else {
        return Err(CacheError::TooLarge {
            size: needed,
            max: max_size,
        });
    };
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
        if let Some(size) = lru.lru.pop(&victim) {
            sub_saturating(current_size, size);
        }
        if let (Some(ix), Some(k)) = (lru.value.as_mut(), key_of(&victim)) {
            ix.forget(&k, true);
        }
    }
    Ok(())
}

/// The entries (never `key`) whose removal makes `needed` bytes fit, or `None` if even removing
/// all of them does not. Under the `value` policy these are whole actions, lowest value first.
fn plan(
    t: &Tracker,
    key: &str,
    current: u64,
    replaced: u64,
    needed: u64,
    max_size: u64,
) -> Option<Vec<String>> {
    let to_free = current
        .saturating_sub(replaced)
        .saturating_add(needed)
        .saturating_sub(max_size);
    if let (Some(ix), Some(keep)) = (t.value.as_ref(), key_of(key)) {
        let by_value = ix
            .plan_evict(to_free, &keep)
            .map(|keys| keys.iter().map(lru_key_of).collect::<Vec<_>>())
            .filter(|keys| keys.iter().all(|k| t.lru.contains(k)));
        // The index only lacks entries if it drifted; the LRU can still make room.
        if by_value.is_some() {
            return by_value;
        }
    }
    plan_lru(&t.lru, key, to_free)
}

fn plan_lru(lru: &LruCache<String, u64>, key: &str, mut to_free: u64) -> Option<Vec<String>> {
    let mut victims = Vec::new();
    for (k, size) in lru.iter().rev() {
        if to_free == 0 {
            break;
        }
        if k == key {
            continue;
        }
        victims.push(k.clone());
        to_free = to_free.saturating_sub(*size);
    }
    (to_free == 0).then_some(victims)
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

/// Parses an action result for eviction. A tree that is not (yet) on disk is read as empty: the
/// action is then tracked without those files rather than not at all.
pub(crate) fn read_info(root: &Path, bytes: &[u8]) -> Option<ActionInfo> {
    ActionInfo::parse(bytes, &mut |tree| {
        let path = root.join(EntryKind::CAS.path_segment()).join(tree);
        let readable = std::fs::metadata(&path).is_ok_and(|m| m.len() <= READ_CAP);
        Some(
            readable
                .then(|| std::fs::read(&path).ok())
                .flatten()
                .and_then(|b| tree_file_digests(&b))
                .unwrap_or_default(),
        )
    })
}

/// Ranks a store found on disk. `entries` are `(lru key, size)`, oldest first. The clock ramps
/// from 0 to the average density across them, so a restored entry starts ahead of an older one
/// by up to an average action's worth of value, and new entries start above all of them.
pub(crate) fn seed_index(root: &Path, entries: &[(String, u64)]) -> ValueIndex {
    let infos: Vec<Option<ActionInfo>> = entries
        .iter()
        .map(|(k, size)| {
            let hash = k.strip_prefix("AC/").filter(|_| *size <= READ_CAP)?;
            let bytes = std::fs::read(root.join(EntryKind::AC.path_segment()).join(hash)).ok()?;
            read_info(root, &bytes)
        })
        .collect();
    let known: Vec<u64> = entries
        .iter()
        .zip(&infos)
        .filter_map(|((_, size), i)| i.as_ref()?.standalone_density(*size))
        .collect();
    let avg = known
        .iter()
        .map(|d| u128::from(*d))
        .sum::<u128>()
        .checked_div(known.len() as u128)
        .unwrap_or(0) as u64;
    let mut ix = ValueIndex::new();
    let n = entries.len().max(1) as u128;
    for (i, ((key, size), info)) in entries.iter().zip(&infos).enumerate() {
        ix.seed_clock((u128::from(avg) * i as u128 / n) as u64, avg);
        match key_of(key) {
            Some((EntryKind::AC, h)) => {
                ix.insert_action(&h, *size, &info.clone().unwrap_or_default())
            }
            Some((EntryKind::CAS, h)) => ix.insert_blob(&h, *size, false),
            None => {}
        }
    }
    ix.seed_clock(avg, avg);
    ix
}
