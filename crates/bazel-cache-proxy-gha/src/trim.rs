//! Shrinks a restored store that exceeds `max_local_bytes` by whole actions.
//!
//! An action result is only useful with every output it names, so dropping blobs one by one
//! (what LRU eviction does) turns a store at 69% of the cold set into a cache that hits almost
//! nothing. Keeping complete actions, newest first, keeps roughly that share of the actions.

use crate::pack::{is_hash, Tree, TREE_READ_CAP};
use bazel_cache_proxy_core::{
    entry_kind::EntryKind,
    proto::reapi::{ActionResult, Digest as CasDigest},
};
use prost::Message;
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

fn add(out: &mut Vec<String>, d: &Option<CasDigest>) -> Option<()> {
    if let Some(d) = d.as_ref().filter(|d| d.size_bytes > 0) {
        if !is_hash(&d.hash) {
            return None;
        }
        out.push(d.hash.clone());
    }
    Some(())
}

/// Every non-empty CAS blob `bytes` (an action result) needs, or `None` if it cannot be listed
/// (undecodable, a name that is not a hash, or an unreadable or oversized tree).
pub(crate) fn referenced(
    root: &Path,
    bytes: &[u8],
    trees: &mut HashMap<String, Option<Vec<String>>>,
) -> Option<Vec<String>> {
    let r = ActionResult::decode(bytes).ok()?;
    let mut out = Vec::new();
    for f in &r.output_files {
        add(&mut out, &f.digest)?;
    }
    add(&mut out, &r.stdout_digest)?;
    add(&mut out, &r.stderr_digest)?;
    for d in &r.output_directories {
        add(&mut out, &d.tree_digest)?;
        let Some(t) = d.tree_digest.as_ref().filter(|t| t.size_bytes > 0) else {
            continue;
        };
        let files = trees
            .entry(t.hash.clone())
            .or_insert_with(|| tree_files(root, &t.hash))
            .clone()?;
        out.extend(files);
    }
    Some(out)
}

fn tree_files(root: &Path, hash: &str) -> Option<Vec<String>> {
    let path = root.join(EntryKind::CAS.path_segment()).join(hash);
    if std::fs::metadata(&path).ok()?.len() > TREE_READ_CAP {
        return None;
    }
    let tree = Tree::decode(std::fs::read(&path).ok()?.as_slice()).ok()?;
    let mut out = Vec::new();
    for f in tree
        .root
        .iter()
        .chain(tree.children.iter())
        .flat_map(|d| d.files.iter())
    {
        let d = f.digest.as_ref()?;
        if d.size_bytes == 0 {
            continue; // the empty blob is never stored
        }
        if !is_hash(&d.hash) {
            return None;
        }
        out.push(d.hash.clone());
    }
    Some(out)
}

/// If the store under `root` holds more than `max_bytes` (0 = unbounded), keeps complete actions
/// newest first until about 90% of it is used and deletes the rest. Blobs no action names are
/// kept only if room is left. Blobs in `protect` (waiting for their first upload) are
/// never deleted; action results are not protected, since one without its outputs is useless. An action result with an output that is not local is dropped.
pub(crate) fn trim_to_budget(root: &Path, max_bytes: u64, protect: &HashSet<String>) -> TrimStats {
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

    let (mut used, mut trees) = (0u64, HashMap::new());
    let (mut keep_cas, mut named): (HashSet<String>, HashSet<String>) = Default::default();
    let mut keep_acs = HashSet::new();
    for ac in &acs {
        let path = root.join(EntryKind::AC.path_segment()).join(&ac.hash);
        let refs = (ac.size <= TREE_READ_CAP)
            .then(|| std::fs::read(&path).ok())
            .flatten()
            .and_then(|b| referenced(root, &b, &mut trees))
            .filter(|refs| refs.iter().all(|h| cas.contains_key(h)));
        let Some(refs) = refs else { continue };
        named.extend(refs.iter().cloned());
        let fresh: HashSet<&String> = refs.iter().filter(|h| !keep_cas.contains(*h)).collect();
        let cost = ac.size + fresh.iter().map(|h| cas[*h].size).sum::<u64>();
        if used + cost <= budget {
            used += cost;
            keep_cas.extend(fresh.into_iter().cloned());
            keep_acs.insert(ac.hash.clone());
        }
    }
    stats.kept_actions = keep_acs.len() as u64;
    stats.dropped_actions = acs.len() as u64 - stats.kept_actions;

    // Blobs no action result names are the cheapest to lose, but use leftover room, newest first.
    let mut loose: Vec<&Entry> = cas.values().filter(|e| !named.contains(&e.hash)).collect();
    loose.sort_by(|a, b| b.mtime.cmp(&a.mtime).then_with(|| a.hash.cmp(&b.hash)));
    let loose_keep: Vec<String> = loose
        .into_iter()
        .filter(|e| {
            let fits = used + e.size <= budget;
            if fits {
                used += e.size;
            }
            fits
        })
        .map(|e| e.hash.clone())
        .collect();
    keep_cas.extend(loose_keep);

    let remove = |kind: EntryKind, hash: &str| match std::fs::remove_file(
        root.join(kind.path_segment()).join(hash),
    ) {
        Ok(()) => true,
        Err(e) => {
            warn!(hash, "trim: could not remove {hash}: {e}");
            false
        }
    };
    for ac in acs.iter().filter(|a| !keep_acs.contains(&a.hash)) {
        remove(EntryKind::AC, &ac.hash);
    }
    for h in cas
        .drain()
        .map(|(h, _)| h)
        .filter(|h| !keep_cas.contains(h) && !protect.contains(h))
    {
        stats.dropped_blobs += remove(EntryKind::CAS, &h) as u64;
    }
    info!(
        kept_actions = stats.kept_actions,
        dropped_actions = stats.dropped_actions,
        dropped_blobs = stats.dropped_blobs,
        max_bytes,
        "restored store exceeded max_local_bytes; kept the newest complete actions"
    );
    stats
}

#[cfg(test)]
mod tests {
    use super::*;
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

    fn has(root: &Path, kind: EntryKind, h: &str) -> bool {
        root.join(kind.path_segment()).join(h).exists()
    }

    #[test]
    fn a_store_within_its_limit_is_left_alone() {
        let d = tempfile::TempDir::new().unwrap();
        let o = blob(d.path(), "a", 100, 5);
        action(d.path(), "x", &[(&o, 100)], 5);
        assert_eq!(
            trim_to_budget(d.path(), 1000, &HashSet::new()),
            TrimStats::default()
        );
        assert_eq!(
            trim_to_budget(d.path(), 0, &HashSet::new()),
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
        let s = trim_to_budget(r, 1100, &HashSet::new());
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
        let s = trim_to_budget(r, 7500, &HashSet::new());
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
        let s = trim_to_budget(r, 500, &HashSet::new());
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
        let s = trim_to_budget(r, 1500, &HashSet::new());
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
        let s = trim_to_budget(r, 500, &HashSet::from([keep.clone()]));
        assert_eq!(s.dropped_blobs, 0);
        assert!(has(r, EntryKind::CAS, &keep));
    }
}
