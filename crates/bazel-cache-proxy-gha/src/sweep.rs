//! Mark-and-sweep of unreachable CAS blobs, run once at open after the restore.
//!
//! Compaction republishes every local blob, so a blob no action result names (an output of an
//! action that was later superseded, a build-event artifact, an upload whose action result never
//! arrived) was carried into every new chain forever. `trim` only removes such blobs when the
//! store is over `max_local_bytes`. Sweeping before the proxy serves anything means no client
//! traffic or in-flight upload can race it, so the rewrite that follows never sees the blobs.

use crate::pack::{is_hash, TREE_READ_CAP};
use crate::trim::{list, referenced};
use bazel_cache_proxy_core::{
    entry_kind::EntryKind,
    proto::reapi::{ActionResult, Digest as CasDigest},
};
use prost::Message;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use tracing::{info, warn};

/// Deletes the CAS blobs under `root` that no local action result reaches, except `spared`
/// (queued for their first upload). Returns the deleted hashes. Deletes nothing if there are no
/// action results, or if any cannot be fully traced (so the blobs it names are unknown).
pub(crate) fn sweep(root: &Path, spared: &HashSet<String>) -> HashSet<String> {
    let Some(doomed) = unreachable_cas(root, spared) else {
        return HashSet::new();
    };
    let cas = root.join(EntryKind::CAS.path_segment());
    let swept: HashSet<String> = doomed
        .into_iter()
        .filter(|h| match std::fs::remove_file(cas.join(h)) {
            Ok(()) => true,
            Err(e) => {
                warn!(blob = %h, "sweep: could not remove: {e}");
                false
            }
        })
        .collect();
    if !swept.is_empty() {
        info!(
            swept = swept.len(),
            "dropped CAS blobs no action result reaches"
        );
    }
    swept
}

fn unreachable_cas(root: &Path, keep: &HashSet<String>) -> Option<Vec<String>> {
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
        let bytes = match std::fs::read(&path) {
            Ok(b) => b,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
            Err(e) => {
                info!(ac = %ac.hash, "sweep skipped: cannot read an action result: {e}");
                return None;
            }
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
