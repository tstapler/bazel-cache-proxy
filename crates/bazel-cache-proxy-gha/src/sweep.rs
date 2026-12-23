//! Mark-and-sweep of unreachable CAS blobs, run when the cache is rewritten.
//!
//! Compaction used to republish every local blob, so a blob no action result names (an output of
//! an action that was later superseded, a build-event artifact, an upload whose action result
//! never arrived) was carried into every new chain forever. `trim` only removes such blobs when
//! the store is over `max_local_bytes`.

use crate::pack::{is_hash, TREE_READ_CAP};
use crate::trim::{list, referenced};
use bazel_cache_proxy_core::{
    entry_kind::EntryKind,
    proto::reapi::{ActionResult, Digest as CasDigest},
};
use prost::Message;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::time::SystemTime;
use tracing::info;

/// CAS blobs under `root` that no local action result reaches and that are safe to drop.
///
/// A blob is spared when it is in `keep` (queued for upload, quarantined, or read this run), or
/// when it is not older than `older_than` (written after the restore, so the action result that
/// names it may still be on its way). Returns `None`, sweeping nothing, if any action result
/// cannot be fully traced: the blobs it names are then unknown.
pub(crate) fn unreachable_cas(
    root: &Path,
    keep: &HashSet<String>,
    older_than: SystemTime,
) -> Option<Vec<String>> {
    let mut trees = HashMap::new();
    let mut reachable: HashSet<String> = HashSet::new();
    let acs = list(root, EntryKind::AC);
    if acs.is_empty() {
        return None; // a CAS-only store: nothing says what is garbage
    }
    for ac in acs {
        if ac.size > TREE_READ_CAP {
            info!(ac = %ac.hash, "sweep skipped: an action result is too large to trace");
            return None;
        }
        let path = root.join(EntryKind::AC.path_segment()).join(&ac.hash);
        let Ok(bytes) = std::fs::read(&path) else {
            continue; // evicted since listing; it names nothing that must stay
        };
        let traced = ActionResult::decode(bytes.as_slice())
            .ok()
            .filter(|r| !r.output_directories.iter().any(has_root_directory))
            .and_then(|_| referenced(root, &bytes, &mut trees));
        let Some(refs) = traced else {
            info!(ac = %ac.hash, "sweep skipped: an action result cannot be traced to its blobs");
            return None;
        };
        reachable.extend(refs);
    }
    Some(
        list(root, EntryKind::CAS)
            .into_iter()
            .filter(|e| is_hash(&e.hash))
            .filter(|e| !reachable.contains(&e.hash) && !keep.contains(&e.hash))
            .filter(|e| e.mtime < older_than)
            .map(|e| e.hash)
            .collect(),
    )
}

/// `root_directory_digest` names a Directory blob tree that `referenced` does not walk.
fn has_root_directory(d: &bazel_cache_proxy_core::proto::reapi::OutputDirectory) -> bool {
    d.root_directory_digest
        .as_ref()
        .is_some_and(|r: &CasDigest| r.size_bytes > 0)
}
