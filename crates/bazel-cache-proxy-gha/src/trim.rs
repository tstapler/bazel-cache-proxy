//! Shrinks a restored store that exceeds `max_local_bytes` by whole actions.
//!
//! An action result is only useful with every output it names, so dropping blobs one by one
//! (what LRU eviction does) turns a store at 69% of the cold set into a cache that hits almost
//! nothing. Keeping complete actions, newest first, keeps roughly that share of the actions.

use crate::pack::{is_hash, TREE_READ_CAP};
use bazel_cache_proxy_core::entry_kind::EntryKind;
use bazel_cache_proxy_disk::value::{tree_file_digests, ActionInfo, ValueIndex};
use bazel_cache_proxy_disk::EvictionPolicy;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::SystemTime;
use tracing::{info, warn};

/// Leave this share of the budget free so ordinary puts after the restore do not start evicting.
const HEADROOM_DIVISOR: u64 = 10;

#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct TrimStats {
    pub kept_actions: u64,
    pub dropped_actions: u64,
    pub dropped_blobs: u64,
}

pub(crate) struct Entry {
    pub hash: String,
    pub size: u64,
    pub mtime: SystemTime,
}

pub(crate) fn list(root: &Path, kind: EntryKind) -> Vec<Entry> {
    let Ok(rd) = std::fs::read_dir(root.join(kind.path_segment())) else {
        return Vec::new();
    };
    rd.flatten()
        .filter_map(|e| {
            let hash = e.file_name().to_string_lossy().into_owned();
            let m = e.metadata().ok()?;
            (is_hash(&hash) && m.is_file()).then(|| Entry {
                hash,
                size: m.len(),
                mtime: m.modified().unwrap_or(SystemTime::UNIX_EPOCH),
            })
        })
        .collect()
}

/// Everything action result `bytes` needs, or `None` if it cannot be listed (undecodable, a name
/// that is not a hash, or an unreadable or oversized tree).
pub(crate) fn referenced(root: &Path, bytes: &[u8]) -> Option<ActionInfo> {
    ActionInfo::parse(bytes, &mut |tree| {
        let path = root.join(EntryKind::CAS.path_segment()).join(tree);
        if std::fs::metadata(&path).ok()?.len() > TREE_READ_CAP {
            return None;
        }
        tree_file_digests(&std::fs::read(&path).ok()?)
    })
}

/// An action result that is complete locally, with what it needs.
struct Candidate<'a> {
    ac: &'a Entry,
    info: ActionInfo,
}

/// What to keep: action results and CAS blobs by hash.
struct Keep {
    acs: HashSet<String>,
    cas: HashSet<String>,
}

/// Complete actions, newest first, until `budget` is used; leftover room goes to loose blobs.
fn keep_newest(
    cands: &[Candidate],
    cas: &HashMap<String, Entry>,
    pinned: &HashSet<String>,
    budget: u64,
) -> Keep {
    let mut keep = Keep {
        acs: HashSet::new(),
        cas: HashSet::new(),
    };
    let mut used: u64 = pinned
        .iter()
        .filter_map(|h| cas.get(h))
        .map(|e| e.size)
        .sum();
    let mut named: HashSet<&str> = HashSet::new();
    for c in cands {
        named.extend(c.info.refs.iter().map(|r| r.0.as_str()));
        let fresh: HashSet<&String> = c
            .info
            .refs
            .iter()
            .map(|r| &r.0)
            .filter(|h| !keep.cas.contains(*h) && !pinned.contains(*h))
            .collect();
        let cost = c.ac.size + fresh.iter().map(|h| cas[*h].size).sum::<u64>();
        if used + cost <= budget {
            used += cost;
            keep.cas.extend(fresh.into_iter().cloned());
            keep.acs.insert(c.ac.hash.clone());
        }
    }
    keep_loose(&mut keep, cas, &named, pinned, budget, used);
    keep
}

/// Blobs no action result names are the cheapest to lose, but use leftover room, newest first.
fn keep_loose(
    keep: &mut Keep,
    cas: &HashMap<String, Entry>,
    named: &HashSet<&str>,
    pinned: &HashSet<String>,
    budget: u64,
    mut used: u64,
) {
    let mut loose: Vec<&Entry> = cas
        .values()
        .filter(|e| !named.contains(e.hash.as_str()) && !pinned.contains(&e.hash))
        .collect();
    loose.sort_by(|a, b| b.mtime.cmp(&a.mtime).then_with(|| a.hash.cmp(&b.hash)));
    for e in loose {
        if used + e.size <= budget {
            used += e.size;
            keep.cas.insert(e.hash.clone());
        }
    }
}

/// Replays the store through the value policy oldest first, evicting whenever it overflows
/// `budget`, so what survives is what the runtime policy would have kept had it seen the same
/// history: high rebuild cost per byte, with age pulling stale entries out.
fn keep_valuable(
    cands: &[Candidate],
    cas: &HashMap<String, Entry>,
    pinned: &HashSet<String>,
    budget: u64,
) -> Keep {
    let mut ix = ValueIndex::new();
    for h in pinned {
        if let Some(e) = cas.get(h) {
            ix.insert_blob(h, e.size, true);
        }
    }
    let named: HashSet<&str> = cands
        .iter()
        .flat_map(|c| c.info.refs.iter().map(|r| r.0.as_str()))
        .collect();
    let mut oldest_first: Vec<&Candidate> = cands.iter().collect();
    oldest_first.sort_by(|a, b| (a.ac.mtime, &a.ac.hash).cmp(&(b.ac.mtime, &b.ac.hash)));
    for c in oldest_first {
        for (h, _) in &c.info.refs {
            ix.insert_blob(h, cas[h].size, pinned.contains(h));
        }
        ix.insert_action(&c.ac.hash, c.ac.size, &c.info);
        while ix.bytes() > budget && ix.evict_one().is_some() {}
    }
    let mut keep = Keep {
        acs: cands
            .iter()
            .filter(|c| ix.has_action(&c.ac.hash))
            .map(|c| c.ac.hash.clone())
            .collect(),
        cas: cas.keys().filter(|h| ix.has_blob(h)).cloned().collect(),
    };
    keep_loose(&mut keep, cas, &named, pinned, budget, ix.bytes());
    keep
}

/// If the store under `root` holds more than `max_bytes` (0 = unbounded), keeps complete actions
/// until about 90% of it is used and deletes the rest: the newest first under `Lru`, the most
/// valuable first under `Value` (see [`keep_valuable`]). Blobs no action names are kept only if
/// room is left. Blobs in `protect` (waiting for their first upload) are never deleted; action
/// results are not protected, since one without its outputs is useless. An action result with an
/// output that is not local is dropped.
pub(crate) fn trim_to_budget(
    root: &Path,
    max_bytes: u64,
    protect: &HashSet<String>,
    policy: EvictionPolicy,
) -> TrimStats {
    let mut stats = TrimStats::default();
    let mut cas: HashMap<String, Entry> = list(root, EntryKind::CAS)
        .into_iter()
        .map(|e| (e.hash.clone(), e))
        .collect();
    let mut acs = list(root, EntryKind::AC);
    let total: u64 = cas.values().chain(acs.iter()).map(|e| e.size).sum();
    if max_bytes == 0 || total <= max_bytes {
        return stats;
    }
    let budget = max_bytes - max_bytes / HEADROOM_DIVISOR;
    acs.sort_by(|a, b| b.mtime.cmp(&a.mtime).then_with(|| a.hash.cmp(&b.hash)));

    let cands: Vec<Candidate> = acs
        .iter()
        .filter_map(|ac| {
            let path = root.join(EntryKind::AC.path_segment()).join(&ac.hash);
            let info = (ac.size <= TREE_READ_CAP)
                .then(|| std::fs::read(&path).ok())
                .flatten()
                .and_then(|b| referenced(root, &b))
                .filter(|i| i.refs.iter().all(|(h, _)| cas.contains_key(h)))?;
            Some(Candidate { ac, info })
        })
        .collect();
    let pinned: HashSet<String> = protect
        .iter()
        .filter(|h| cas.contains_key(*h))
        .cloned()
        .collect();
    let keep = match policy {
        EvictionPolicy::Lru => keep_newest(&cands, &cas, &pinned, budget),
        EvictionPolicy::Value => keep_valuable(&cands, &cas, &pinned, budget),
    };
    stats.kept_actions = keep.acs.len() as u64;
    stats.dropped_actions = acs.len() as u64 - stats.kept_actions;

    let remove = |kind: EntryKind, hash: &str| match std::fs::remove_file(
        root.join(kind.path_segment()).join(hash),
    ) {
        Ok(()) => true,
        Err(e) => {
            warn!(hash, "trim: could not remove {hash}: {e}");
            false
        }
    };
    for ac in acs.iter().filter(|a| !keep.acs.contains(&a.hash)) {
        remove(EntryKind::AC, &ac.hash);
    }
    for h in cas
        .drain()
        .map(|(h, _)| h)
        .filter(|h| !keep.cas.contains(h) && !protect.contains(h))
    {
        stats.dropped_blobs += remove(EntryKind::CAS, &h) as u64;
    }
    info!(
        kept_actions = stats.kept_actions,
        dropped_actions = stats.dropped_actions,
        dropped_blobs = stats.dropped_blobs,
        max_bytes,
        ?policy,
        "restored store exceeded max_local_bytes; kept complete actions"
    );
    stats
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pack::Tree;
    use bazel_cache_proxy_core::proto::reapi::{ActionResult, Digest as CasDigest};
    use prost::Message;
    use sha2::{Digest, Sha256};

    fn write(root: &Path, kind: EntryKind, hash: &str, data: &[u8], age_s: u64) {
        let dir = root.join(kind.path_segment());
        std::fs::create_dir_all(&dir).unwrap();
        let f = std::fs::File::create(dir.join(hash)).unwrap();
        f.set_len(0).unwrap();
        std::io::Write::write_all(&mut &f, data).unwrap();
        f.set_modified(SystemTime::now() - std::time::Duration::from_secs(age_s))
            .unwrap();
    }

    fn blob(root: &Path, tag: &str, len: usize, age_s: u64) -> String {
        let data = tag.repeat(len / tag.len() + 1)[..len].to_string();
        let h = format!("{:x}", Sha256::digest(data.as_bytes()));
        write(root, EntryKind::CAS, &h, data.as_bytes(), age_s);
        h
    }

    fn action(root: &Path, key: &str, outs: &[(&str, i64)], age_s: u64) -> String {
        let ar = ActionResult {
            output_files: outs
                .iter()
                .map(|(h, n)| bazel_cache_proxy_core::proto::reapi::OutputFile {
                    path: "o".into(),
                    digest: Some(CasDigest {
                        hash: (*h).into(),
                        size_bytes: *n,
                    }),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let k = format!("{:x}", Sha256::digest(key.as_bytes()));
        write(root, EntryKind::AC, &k, &ar.encode_to_vec(), age_s);
        k
    }

    fn costly_action(
        root: &Path,
        key: &str,
        outs: &[(&str, i64)],
        age_s: u64,
        cost_s: u64,
    ) -> String {
        let mut ar = ActionResult::decode(
            std::fs::read(root.join("AC").join(action(root, key, outs, age_s)))
                .unwrap()
                .as_slice(),
        )
        .unwrap();
        ar.execution_metadata = bazel_cache_proxy_disk::value::exec_metadata(cost_s * 1_000_000);
        let k = format!("{:x}", Sha256::digest(key.as_bytes()));
        write(root, EntryKind::AC, &k, &ar.encode_to_vec(), age_s);
        k
    }

    fn has(root: &Path, kind: EntryKind, h: &str) -> bool {
        root.join(kind.path_segment()).join(h).exists()
    }

    #[test]
    fn a_store_within_its_limit_is_left_alone() {
        let d = tempfile::TempDir::new().unwrap();
        let o = blob(d.path(), "a", 100, 5);
        action(d.path(), "x", &[(&o, 100)], 5);
        assert_eq!(
            trim_to_budget(d.path(), 1000, &HashSet::new(), EvictionPolicy::Lru),
            TrimStats::default()
        );
        assert_eq!(
            trim_to_budget(d.path(), 0, &HashSet::new(), EvictionPolicy::Lru),
            TrimStats::default()
        );
        assert!(has(d.path(), EntryKind::CAS, &o));
    }

    #[test]
    fn the_newest_complete_actions_stay_and_their_older_neighbours_go_whole() {
        let d = tempfile::TempDir::new().unwrap();
        let r = d.path();
        let (o1, o2) = (blob(r, "old1", 400, 90), blob(r, "old2", 400, 90));
        let (n1, n2) = (blob(r, "new1", 400, 10), blob(r, "new2", 400, 10));
        let old = action(r, "old", &[(&o1, 400), (&o2, 400)], 90);
        let new = action(r, "new", &[(&n1, 400), (&n2, 400)], 10);
        // Room for one action (about 900 bytes of 990), not two.
        let s = trim_to_budget(r, 1100, &HashSet::new(), EvictionPolicy::Lru);
        assert_eq!(
            (s.kept_actions, s.dropped_actions, s.dropped_blobs),
            (1, 1, 2)
        );
        assert!(
            has(r, EntryKind::AC, &new)
                && has(r, EntryKind::CAS, &n1)
                && has(r, EntryKind::CAS, &n2)
        );
        assert!(
            !has(r, EntryKind::AC, &old)
                && !has(r, EntryKind::CAS, &o1)
                && !has(r, EntryKind::CAS, &o2)
        );
    }

    #[test]
    fn an_action_sharing_a_blob_pays_for_it_once() {
        let d = tempfile::TempDir::new().unwrap();
        let r = d.path();
        let (shared, a, b) = (
            blob(r, "s", 4000, 5),
            blob(r, "a", 1000, 5),
            blob(r, "b", 1000, 5),
        );
        let big = blob(r, "big", 3000, 5);
        let one = action(r, "one", &[(&shared, 4000), (&a, 1000)], 20);
        let two = action(r, "two", &[(&shared, 4000), (&b, 1000)], 10);
        let oldest = action(r, "oldest", &[(&big, 3000)], 90);
        // The two sharing actions need about 6.3 KB if the shared blob is counted once (7.3 KB
        // if twice); the budget is 6.75 KB, so the oldest action goes.
        let s = trim_to_budget(r, 7500, &HashSet::new(), EvictionPolicy::Lru);
        assert_eq!(s.kept_actions, 2, "{s:?}");
        assert!(has(r, EntryKind::AC, &one) && has(r, EntryKind::AC, &two));
        assert!(!has(r, EntryKind::AC, &oldest) && !has(r, EntryKind::CAS, &big));
    }

    #[test]
    fn an_action_with_an_output_that_is_not_local_is_dropped() {
        let d = tempfile::TempDir::new().unwrap();
        let r = d.path();
        let o = blob(r, "o", 600, 10);
        let ghost = "e".repeat(64);
        let broken = action(r, "broken", &[(&o, 600), (&ghost, 50)], 1);
        let s = trim_to_budget(r, 500, &HashSet::new(), EvictionPolicy::Lru);
        assert!(!has(r, EntryKind::AC, &broken));
        assert_eq!(s.kept_actions, 0);
    }

    #[test]
    fn an_action_with_an_output_directory_holding_an_empty_file_is_kept() {
        use bazel_cache_proxy_core::proto::reapi::{Directory, FileNode, OutputDirectory};
        let d = tempfile::TempDir::new().unwrap();
        let r = d.path();
        let (f1, f2) = (blob(r, "f1", 300, 5), blob(r, "f2", 300, 5));
        let file = |h: &str, n: i64| FileNode {
            name: "f".into(),
            digest: Some(CasDigest {
                hash: h.into(),
                size_bytes: n,
            }),
            ..Default::default()
        };
        let tree = Tree {
            root: Some(Directory {
                files: vec![file(&f1, 300), file(&"0".repeat(64), 0)],
                ..Default::default()
            }),
            children: vec![Directory {
                files: vec![file(&f2, 300)],
                ..Default::default()
            }],
        }
        .encode_to_vec();
        let th = format!("{:x}", Sha256::digest(&tree));
        write(r, EntryKind::CAS, &th, &tree, 5);
        let ar = ActionResult {
            output_directories: vec![OutputDirectory {
                path: "d".into(),
                tree_digest: Some(CasDigest {
                    hash: th.clone(),
                    size_bytes: tree.len() as i64,
                }),
                ..Default::default()
            }],
            ..Default::default()
        };
        let k = format!("{:x}", Sha256::digest(b"dir"));
        write(r, EntryKind::AC, &k, &ar.encode_to_vec(), 5);
        let filler = blob(r, "filler", 2000, 50);
        let s = trim_to_budget(r, 1500, &HashSet::new(), EvictionPolicy::Lru);
        assert_eq!(s.kept_actions, 1, "{s:?}");
        assert!(
            has(r, EntryKind::CAS, &f1)
                && has(r, EntryKind::CAS, &f2)
                && has(r, EntryKind::CAS, &th)
        );
        assert!(!has(r, EntryKind::CAS, &filler));
    }

    #[test]
    fn protected_blobs_are_never_deleted() {
        let d = tempfile::TempDir::new().unwrap();
        let r = d.path();
        let keep = blob(r, "k", 2000, 50);
        let s = trim_to_budget(r, 500, &HashSet::from([keep.clone()]), EvictionPolicy::Lru);
        assert_eq!(s.dropped_blobs, 0);
        assert!(has(r, EntryKind::CAS, &keep));
    }

    /// Two actions of equal size, the older one an hour of compiling, the newer one a second.
    fn expensive_old_and_cheap_new(r: &Path) -> (String, String, String, String) {
        let (o1, n1) = (blob(r, "old1", 900, 90), blob(r, "new1", 900, 10));
        let old = costly_action(r, "old", &[(&o1, 900)], 90, 3600);
        let new = costly_action(r, "new", &[(&n1, 900)], 10, 1);
        (old, o1, new, n1)
    }

    #[test]
    fn value_keeps_the_expensive_old_action_and_drops_the_cheap_new_one() {
        let d = tempfile::TempDir::new().unwrap();
        let r = d.path();
        let (old, o1, new, n1) = expensive_old_and_cheap_new(r);
        // Room for one action (about 900 bytes of 1170), not two.
        let s = trim_to_budget(r, 1300, &HashSet::new(), EvictionPolicy::Value);
        assert_eq!((s.kept_actions, s.dropped_actions), (1, 1), "{s:?}");
        assert!(has(r, EntryKind::AC, &old) && has(r, EntryKind::CAS, &o1));
        assert!(!has(r, EntryKind::AC, &new) && !has(r, EntryKind::CAS, &n1));
    }

    #[test]
    fn lru_still_keeps_the_newest_whatever_it_cost() {
        let d = tempfile::TempDir::new().unwrap();
        let r = d.path();
        let (old, _, new, _) = expensive_old_and_cheap_new(r);
        trim_to_budget(r, 1300, &HashSet::new(), EvictionPolicy::Lru);
        assert!(has(r, EntryKind::AC, &new) && !has(r, EntryKind::AC, &old));
    }

    /// Blobs no action names must not compete with live actions, however new they are.
    #[test]
    fn value_gives_blobs_no_action_names_only_leftover_room() {
        let d = tempfile::TempDir::new().unwrap();
        let r = d.path();
        let live: Vec<(String, String)> = (0..4)
            .map(|i| {
                let b = blob(r, &format!("live{i}"), 1000, 100);
                let a = action(r, &format!("a{i}"), &[(&b, 1000)], 100);
                (a, b)
            })
            .collect();
        for i in 0..8 {
            blob(r, &format!("dead{i}"), 1000, 1);
        }
        trim_to_budget(r, 6000, &HashSet::new(), EvictionPolicy::Value);
        for (a, b) in &live {
            assert!(has(r, EntryKind::AC, a) && has(r, EntryKind::CAS, b));
        }
    }

    #[test]
    fn value_without_costs_keeps_the_newest_like_lru() {
        let d = tempfile::TempDir::new().unwrap();
        let r = d.path();
        let (o1, n1) = (blob(r, "old1", 900, 90), blob(r, "new1", 900, 10));
        let old = action(r, "old", &[(&o1, 900)], 90);
        let new = action(r, "new", &[(&n1, 900)], 10);
        trim_to_budget(r, 1300, &HashSet::new(), EvictionPolicy::Value);
        assert!(has(r, EntryKind::AC, &new) && !has(r, EntryKind::AC, &old));
    }

    #[test]
    fn value_never_keeps_an_action_result_without_all_its_outputs() {
        let d = tempfile::TempDir::new().unwrap();
        let r = d.path();
        let mut acs = Vec::new();
        for i in 0..30u64 {
            // Every third action shares a blob with the previous one.
            let shared = blob(r, &format!("shared{}", i / 3), 200, 100 - i);
            let own = blob(r, &format!("own{i}"), 100 + 40 * (i % 5) as usize, 100 - i);
            let outs = [
                (shared.as_str(), 200),
                (own.as_str(), 100 + 40 * (i % 5) as i64),
            ];
            acs.push((
                costly_action(r, &format!("a{i}"), &outs, 100 - i, 1 + i * 7 % 13),
                shared,
                own,
            ));
        }
        let s = trim_to_budget(r, 3000, &HashSet::new(), EvictionPolicy::Value);
        assert!(s.kept_actions > 0 && s.dropped_actions > 0, "{s:?}");
        let (mut kept, mut bytes) = (0, 0);
        for (ac, shared, own) in &acs {
            if has(r, EntryKind::AC, ac) {
                kept += 1;
                assert!(has(r, EntryKind::CAS, shared) && has(r, EntryKind::CAS, own));
            }
        }
        for kind in [EntryKind::AC, EntryKind::CAS] {
            bytes += list(r, kind).iter().map(|e| e.size).sum::<u64>();
        }
        assert_eq!(kept, s.kept_actions);
        assert!(bytes <= 3000, "store is {bytes} bytes");
    }

    #[test]
    fn value_pays_for_a_shared_blob_once() {
        let d = tempfile::TempDir::new().unwrap();
        let r = d.path();
        let (shared, a, b) = (
            blob(r, "s", 4000, 5),
            blob(r, "a", 1000, 5),
            blob(r, "b", 1000, 5),
        );
        let one = costly_action(r, "one", &[(&shared, 4000), (&a, 1000)], 20, 100);
        let big = blob(r, "big", 3000, 5);
        let oldest = costly_action(r, "oldest", &[(&big, 3000)], 90, 1);
        let two = costly_action(r, "two", &[(&shared, 4000), (&b, 1000)], 10, 100);
        let s = trim_to_budget(r, 7500, &HashSet::new(), EvictionPolicy::Value);
        assert_eq!(s.kept_actions, 2, "{s:?}");
        assert!(has(r, EntryKind::AC, &one) && has(r, EntryKind::AC, &two));
        assert!(!has(r, EntryKind::AC, &oldest) && !has(r, EntryKind::CAS, &big));
    }

    #[test]
    fn value_never_deletes_a_protected_blob_and_still_drops_unreadable_actions() {
        let d = tempfile::TempDir::new().unwrap();
        let r = d.path();
        let keep = blob(r, "k", 2000, 50);
        let o = blob(r, "o", 600, 10);
        let broken = action(r, "broken", &[(&o, 600), (&"e".repeat(64), 50)], 1);
        let s = trim_to_budget(
            r,
            500,
            &HashSet::from([keep.clone()]),
            EvictionPolicy::Value,
        );
        assert!(has(r, EntryKind::CAS, &keep));
        assert!(!has(r, EntryKind::AC, &broken));
        assert_eq!(s.kept_actions, 0);
    }
}
