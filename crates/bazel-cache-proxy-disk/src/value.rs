//! Value-aware eviction: keep the entries that are expensive to rebuild per byte.
//!
//! The unit of eviction is an *action*: its action result plus the CAS blobs it names. A blob
//! named by several actions is stored once and lives while any of them does, so evicting an
//! action never strands another one without an output. Blobs no action names are *loose* and are
//! evicted on their own.
//!
//! Scoring is GreedyDual-Size: an entry's priority is `clock + cost / bytes`, and the entry with
//! the lowest priority goes first; the clock rises to the priority of whatever was evicted, so an
//! entry that is never used again is eventually overtaken by fresh ones however valuable it was.
//! `cost` is the action's execution time from its `ExecutedActionMetadata`; an action without one
//! (and every loose blob) is scored at the running average density, which makes it age out in
//! recency order, i.e. exactly like LRU.

use bazel_cache_proxy_core::{
    entry_kind::EntryKind,
    proto::reapi::{ActionResult, Digest as CasDigest, Directory},
};
use prost::Message;
use serde::Deserialize;
use std::collections::{BTreeSet, HashMap, HashSet};

/// How a bounded store picks what to drop.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EvictionPolicy {
    /// Oldest first (recency only).
    Lru,
    /// Lowest rebuild cost per byte first, aged by an inflation clock; whole actions at a time.
    #[default]
    Value,
}

/// Densities are microseconds of execution per MiB, so a 1 s action over 1 MiB is 1_000_000.
const DENSITY_SHIFT: u32 = 20;
/// Weight of a new sample in the running average density, as `1 / AVG_WEIGHT`.
const AVG_WEIGHT: u64 = 16;
/// A loose blob among the last this-many index insertions is spared from eviction when anything
/// else can make room.
const FRESH_BLOBS: u64 = 4096;

/// REAPI `google.protobuf.Timestamp`.
#[derive(Clone, PartialEq, Message)]
struct Timestamp {
    #[prost(int64, tag = "1")]
    seconds: i64,
    #[prost(int32, tag = "2")]
    nanos: i32,
}

impl Timestamp {
    fn micros(&self) -> i128 {
        i128::from(self.seconds) * 1_000_000 + i128::from(self.nanos) / 1000
    }
}

/// The timing fields of REAPI `ExecutedActionMetadata` (the proxy stores the message as opaque
/// bytes, so only the fields read here are declared).
#[derive(Clone, PartialEq, Message)]
struct ExecutedActionMetadata {
    #[prost(message, optional, tag = "3")]
    worker_start: Option<Timestamp>,
    #[prost(message, optional, tag = "4")]
    worker_completed: Option<Timestamp>,
    #[prost(message, optional, tag = "7")]
    execution_start: Option<Timestamp>,
    #[prost(message, optional, tag = "8")]
    execution_completed: Option<Timestamp>,
}

fn span(start: &Option<Timestamp>, end: &Option<Timestamp>) -> Option<u64> {
    let d = end.as_ref()?.micros() - start.as_ref()?.micros();
    u64::try_from(d).ok().filter(|d| *d > 0)
}

/// Microseconds the action took to run: execution start to completion, else the worker's span.
/// `None` when the metadata is absent, undecodable, or has no positive span.
pub fn exec_micros(metadata: &[u8]) -> Option<u64> {
    let m = ExecutedActionMetadata::decode(metadata).ok()?;
    span(&m.execution_start, &m.execution_completed)
        .or_else(|| span(&m.worker_start, &m.worker_completed))
}

/// `ExecutedActionMetadata` bytes recording an execution of `micros` (for tests and simulations).
pub fn exec_metadata(micros: u64) -> Vec<u8> {
    let at = |m: u64| {
        Some(Timestamp {
            seconds: 1_000_000 + (m / 1_000_000) as i64,
            nanos: (m % 1_000_000 * 1000) as i32,
        })
    };
    ExecutedActionMetadata {
        execution_start: at(0),
        execution_completed: at(micros),
        ..Default::default()
    }
    .encode_to_vec()
}

/// Largest action result or tree read to learn an action's outputs.
pub const READ_CAP: u64 = 1 << 20;

/// Everything about an action result that eviction needs.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ActionInfo {
    /// Distinct non-empty CAS blobs the action needs, with the size its digest declares.
    pub refs: Vec<(String, u64)>,
    /// Execution time in microseconds, when the result carries it.
    pub cost_micros: Option<u64>,
}

/// Reads the files of an output directory's `Tree` blob, or `None` if it cannot be read.
pub type TreeFiles<'a> = dyn FnMut(&str) -> Option<Vec<(String, u64)>> + 'a;

fn is_hash(s: &str) -> bool {
    s.len() == 64 && s.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

/// Files of an already-read `Tree` message.
pub fn tree_file_digests(bytes: &[u8]) -> Option<Vec<(String, u64)>> {
    #[derive(Clone, PartialEq, Message)]
    struct Tree {
        #[prost(message, optional, tag = "1")]
        root: Option<Directory>,
        #[prost(message, repeated, tag = "2")]
        children: Vec<Directory>,
    }
    let tree = Tree::decode(bytes).ok()?;
    let mut out = Vec::new();
    for f in tree
        .root
        .iter()
        .chain(tree.children.iter())
        .flat_map(|d| d.files.iter())
    {
        let d = f.digest.as_ref()?;
        if d.size_bytes <= 0 {
            continue; // the empty blob is never stored
        }
        if !is_hash(&d.hash) {
            return None;
        }
        out.push((d.hash.clone(), d.size_bytes as u64));
    }
    Some(out)
}

impl ActionInfo {
    /// Decodes an action result. `None` if it is undecodable, names something that is not a hash,
    /// or an output directory's tree cannot be listed by `tree_files`.
    pub fn parse(bytes: &[u8], tree_files: &mut TreeFiles<'_>) -> Option<Self> {
        let r = ActionResult::decode(bytes).ok()?;
        let mut refs: Vec<(String, u64)> = Vec::new();
        let mut add = |d: &Option<CasDigest>| -> Option<()> {
            if let Some(d) = d.as_ref().filter(|d| d.size_bytes > 0) {
                if !is_hash(&d.hash) {
                    return None;
                }
                refs.push((d.hash.clone(), d.size_bytes as u64));
            }
            Some(())
        };
        for f in &r.output_files {
            add(&f.digest)?;
        }
        add(&r.stdout_digest)?;
        add(&r.stderr_digest)?;
        let mut trees = Vec::new();
        for d in &r.output_directories {
            add(&d.tree_digest)?;
            if let Some(t) = d.tree_digest.as_ref().filter(|t| t.size_bytes > 0) {
                trees.push(t.hash.clone());
            }
        }
        for t in trees {
            refs.extend(tree_files(&t)?);
        }
        let mut seen = HashSet::new();
        refs.retain(|(h, _)| seen.insert(h.clone()));
        Some(Self {
            refs,
            cost_micros: exec_micros(&r.execution_metadata),
        })
    }

    /// Cost per MiB if every blob were this action's alone; `None` without a cost.
    pub fn standalone_density(&self, ac_size: u64) -> Option<u64> {
        let bytes = self
            .refs
            .iter()
            .fold(ac_size, |acc, r| acc.saturating_add(r.1));
        self.cost_micros.map(|c| density(c, bytes))
    }
}

fn density(cost_micros: u64, bytes: u64) -> u64 {
    let d = (u128::from(cost_micros) << DENSITY_SHIFT) / u128::from(bytes.max(1));
    u64::try_from(d).unwrap_or(u64::MAX)
}

/// An entry of the store: the key the backend files it under.
pub type Key = (EntryKind, String);

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Unit {
    Action(String),
    Loose(String),
}

type Rank = (u64, u64, Unit);

struct Blob {
    size: u64,
    present: bool,
    refs: u32,
    pinned: bool,
    /// Set while the blob is a loose unit of the order.
    rank: Option<(u64, u64)>,
    /// Became loose because the action naming it was evicted: its rank is not its own value, so
    /// evicting it must not raise the clock a second time.
    cascade: bool,
}

struct Action {
    size: u64,
    refs: Vec<String>,
    density: Option<u64>,
    rank: (u64, u64),
}

/// The eviction order. Pure bookkeeping: it never touches the disk, it only says what to drop.
pub struct ValueIndex {
    clock: u64,
    avg: u64,
    have_avg: bool,
    seq: u64,
    bytes: u64,
    actions: HashMap<String, Action>,
    blobs: HashMap<String, Blob>,
    order: BTreeSet<Rank>,
}

impl Default for ValueIndex {
    fn default() -> Self {
        Self::new()
    }
}

impl ValueIndex {
    pub fn new() -> Self {
        Self {
            clock: 0,
            avg: 0,
            have_avg: false,
            seq: 0,
            bytes: 0,
            actions: HashMap::new(),
            blobs: HashMap::new(),
            order: BTreeSet::new(),
        }
    }

    /// Present bytes: action results plus blobs, each blob once.
    pub fn bytes(&self) -> u64 {
        self.bytes
    }
    pub fn has_action(&self, ac: &str) -> bool {
        self.actions.contains_key(ac)
    }
    pub fn has_blob(&self, hash: &str) -> bool {
        self.blobs.get(hash).is_some_and(|b| b.present)
    }
    pub fn action_count(&self) -> usize {
        self.actions.len()
    }

    /// Moves the inflation clock to `clock` (only forwards) and the fallback density to `avg`;
    /// used to seed a restored store, where the oldest entries should start behind the newest.
    pub fn seed_clock(&mut self, clock: u64, avg: u64) {
        self.clock = self.clock.max(clock);
        self.avg = avg;
        self.have_avg = true;
        // Whatever was seeded is old news, not a blob waiting for its action result.
        self.seq += FRESH_BLOBS;
    }

    fn next_seq(&mut self) -> u64 {
        self.seq += 1;
        self.seq
    }

    fn fallback(&self) -> u64 {
        self.avg
    }

    fn rank_for(&mut self, density: Option<u64>) -> (u64, u64) {
        let d = density.unwrap_or_else(|| self.fallback());
        (self.clock.saturating_add(d), self.next_seq())
    }

    fn learn(&mut self, d: u64) {
        if self.have_avg {
            self.avg = self.avg - self.avg / AVG_WEIGHT + d / AVG_WEIGHT;
        } else {
            (self.avg, self.have_avg) = (d, true);
        }
    }

    fn make_loose(&mut self, hash: &str) {
        let rank = self.rank_for(None);
        if let Some(b) = self.blobs.get_mut(hash) {
            if b.present && b.refs == 0 && !b.pinned && b.rank.is_none() {
                b.rank = Some(rank);
                b.cascade = false;
                self.order
                    .insert((rank.0, rank.1, Unit::Loose(hash.to_owned())));
            }
        }
    }

    fn unrank_blob(&mut self, hash: &str) {
        if let Some(r) = self.blobs.get_mut(hash).and_then(|b| b.rank.take()) {
            self.order.remove(&(r.0, r.1, Unit::Loose(hash.to_owned())));
        }
    }

    /// Records a blob that is on disk. `pinned` blobs count toward `bytes` but are never chosen.
    pub fn insert_blob(&mut self, hash: &str, size: u64, pinned: bool) {
        let b = self.blobs.entry(hash.to_owned()).or_insert(Blob {
            size,
            present: false,
            refs: 0,
            pinned,
            rank: None,
            cascade: false,
        });
        if b.present {
            self.bytes -= b.size;
        }
        (b.size, b.present, b.pinned) = (size, true, pinned || b.pinned);
        self.bytes += size;
        self.make_loose(hash);
    }

    /// Records an action result of `ac_size` bytes, replacing any earlier one under `ac`.
    pub fn insert_action(&mut self, ac: &str, ac_size: u64, info: &ActionInfo) {
        self.drop_action(ac, false);
        let mut share = ac_size as f64;
        let mut refs = Vec::with_capacity(info.refs.len());
        for (h, size) in &info.refs {
            self.unrank_blob(h);
            let b = self.blobs.entry(h.clone()).or_insert(Blob {
                size: *size,
                present: false,
                refs: 0,
                pinned: false,
                rank: None,
                cascade: false,
            });
            b.refs += 1;
            // A blob shared by n actions costs each of them 1/n of its size.
            share += b.size as f64 / f64::from(b.refs);
            refs.push(h.clone());
        }
        let d = info.cost_micros.map(|c| density(c, share.ceil() as u64));
        if let Some(d) = d {
            self.learn(d);
        }
        let rank = self.rank_for(d);
        self.bytes += ac_size;
        self.order
            .insert((rank.0, rank.1, Unit::Action(ac.to_owned())));
        self.actions.insert(
            ac.to_owned(),
            Action {
                size: ac_size,
                refs,
                density: d,
                rank,
            },
        );
    }

    /// An action result was read: it is as valuable as a fresh one again.
    pub fn touch_action(&mut self, ac: &str) {
        let Some(a) = self.actions.get(ac) else {
            return;
        };
        let (old, density) = (a.rank, a.density);
        self.order
            .remove(&(old.0, old.1, Unit::Action(ac.to_owned())));
        let rank = self.rank_for(density);
        self.order
            .insert((rank.0, rank.1, Unit::Action(ac.to_owned())));
        if let Some(a) = self.actions.get_mut(ac) {
            a.rank = rank;
        }
    }

    /// A blob was read; only a loose one is affected (a named one lives with its actions).
    pub fn touch_blob(&mut self, hash: &str) {
        if self.blobs.get(hash).is_some_and(|b| b.rank.is_some()) {
            self.unrank_blob(hash);
            self.make_loose(hash);
        }
    }

    fn drop_action(&mut self, ac: &str, evicted: bool) -> Vec<String> {
        let Some(a) = self.actions.remove(ac) else {
            return Vec::new();
        };
        self.order
            .remove(&(a.rank.0, a.rank.1, Unit::Action(ac.to_owned())));
        self.bytes -= a.size;
        if evicted {
            self.clock = self.clock.max(a.rank.0);
        }
        let mut orphans = Vec::new();
        for h in a.refs {
            let Some(b) = self.blobs.get_mut(&h) else {
                continue;
            };
            b.refs -= 1;
            if b.refs == 0 {
                if b.present {
                    orphans.push(h.clone());
                    self.make_loose(&h);
                    if let Some(b) = self.blobs.get_mut(&h) {
                        b.cascade = evicted;
                    }
                } else {
                    self.blobs.remove(&h);
                }
            }
        }
        orphans
    }

    /// Forgets an entry the store no longer holds. `evicted` says it was chosen by the policy
    /// (the clock catches up to its priority) rather than deleted. Removing an action leaves its
    /// now unnamed blobs as loose entries; removing a blob an action names keeps the action,
    /// which stays listed but incomplete.
    pub fn forget(&mut self, key: &Key, evicted: bool) {
        match key.0 {
            EntryKind::AC => {
                self.drop_action(&key.1, evicted);
            }
            EntryKind::CAS => {
                let Some(b) = self.blobs.get_mut(&key.1) else {
                    return;
                };
                if let (true, false, Some(r)) = (evicted, b.cascade, b.rank) {
                    self.clock = self.clock.max(r.0);
                }
                self.unrank_blob(&key.1);
                let Some(b) = self.blobs.get_mut(&key.1) else {
                    return;
                };
                if b.present {
                    b.present = false;
                    self.bytes -= b.size;
                }
                if b.refs == 0 {
                    self.blobs.remove(&key.1);
                }
            }
        }
    }

    /// The entries to drop, lowest value first, to free `need` bytes, never touching `keep`.
    /// `None` if everything else together would not free enough. Does not change the index.
    pub fn plan_evict(&self, need: u64, keep: &Key) -> Option<Vec<Key>> {
        // Fresh loose blobs are usually outputs whose action result is about to arrive (Bazel
        // uploads outputs first), so they are spared unless nothing else frees enough.
        self.plan_evict_with(need, keep, true)
            .or_else(|| self.plan_evict_with(need, keep, false))
    }

    fn plan_evict_with(&self, need: u64, keep: &Key, grace: bool) -> Option<Vec<Key>> {
        let (mut freed, mut keys) = (0u64, Vec::new());
        let fresh_after = self.seq.saturating_sub(FRESH_BLOBS);
        let mut dropped: HashMap<&str, u32> = HashMap::new();
        let keep_blob = |h: &str| keep.0 == EntryKind::CAS && keep.1 == h;
        for (_, _, unit) in &self.order {
            if freed >= need {
                break;
            }
            match unit {
                Unit::Action(ac) => {
                    if keep.0 == EntryKind::AC && keep.1 == *ac {
                        continue;
                    }
                    let a = &self.actions[ac];
                    freed += a.size;
                    keys.push((EntryKind::AC, ac.clone()));
                    for h in &a.refs {
                        let n = dropped.entry(h).or_insert(0);
                        *n += 1;
                        let b = &self.blobs[h];
                        if b.refs == *n && b.present && !b.pinned && !keep_blob(h) {
                            freed += b.size;
                            keys.push((EntryKind::CAS, h.clone()));
                        }
                    }
                }
                Unit::Loose(h) => {
                    let fresh = self.blobs[h].rank.is_some_and(|r| r.1 > fresh_after);
                    if keep_blob(h) || (grace && fresh) {
                        continue;
                    }
                    freed += self.blobs[h].size;
                    keys.push((EntryKind::CAS, h.clone()));
                }
            }
        }
        (freed >= need).then_some(keys)
    }

    /// Drops the lowest-value entry and everything only it kept alive; returns what went.
    pub fn evict_one(&mut self) -> Option<Vec<Key>> {
        let (_, _, unit) = self.order.first()?.clone();
        Some(match unit {
            Unit::Action(ac) => {
                let mut keys = vec![(EntryKind::AC, ac.clone())];
                let orphans = self.drop_action(&ac, true);
                for h in orphans {
                    // Named only by this action: it leaves with it.
                    if self.blobs.get(&h).is_some_and(|b| b.rank.is_some()) {
                        self.forget(&(EntryKind::CAS, h.clone()), false);
                        keys.push((EntryKind::CAS, h));
                    }
                }
                keys
            }
            Unit::Loose(h) => {
                self.forget(&(EntryKind::CAS, h.clone()), true);
                vec![(EntryKind::CAS, h)]
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn h(n: u8) -> String {
        format!("{n:02x}").repeat(32)
    }
    fn info(refs: &[(u8, u64)], cost_s: Option<u64>) -> ActionInfo {
        ActionInfo {
            refs: refs.iter().map(|(n, s)| (h(*n), *s)).collect(),
            cost_micros: cost_s.map(|s| s * 1_000_000),
        }
    }
    fn cas(n: u8) -> Key {
        (EntryKind::CAS, h(n))
    }
    fn ac(n: u8) -> Key {
        (EntryKind::AC, h(n))
    }

    #[test]
    fn expensive_small_action_outlives_cheap_big_one_whatever_their_order() {
        let mut ix = ValueIndex::new();
        for (n, _) in [(1u8, 0), (2, 0)] {
            ix.insert_blob(&h(n), 1000, false);
        }
        // The cheap, big one is inserted LAST (most recent) and still goes first.
        ix.insert_action(&h(101), 10, &info(&[(1, 1000)], Some(100)));
        ix.insert_action(&h(102), 10, &info(&[(2, 1000)], Some(1)));
        let gone = ix.evict_one().unwrap();
        assert_eq!(gone, vec![ac(102), cas(2)]);
        assert!(ix.has_action(&h(101)) && ix.has_blob(&h(1)));
    }

    #[test]
    fn without_costs_the_order_is_plain_recency() {
        let mut ix = ValueIndex::new();
        for n in 1..=3u8 {
            ix.insert_blob(&h(n), 100, false);
            ix.insert_action(&h(100 + n), 10, &info(&[(n, 100)], None));
        }
        ix.touch_action(&h(101));
        assert_eq!(ix.evict_one().unwrap()[0], ac(102));
        assert_eq!(ix.evict_one().unwrap()[0], ac(103));
        assert_eq!(ix.evict_one().unwrap()[0], ac(101));
    }

    #[test]
    fn a_stale_valuable_action_is_eventually_overtaken_by_fresh_ones() {
        let mut ix = ValueIndex::new();
        ix.insert_blob(&h(1), 100, false);
        ix.insert_action(&h(101), 10, &info(&[(1, 100)], Some(50)));
        let mut gone = false;
        for i in 0..200u8 {
            // Cheap fresh actions arrive and are evicted; the clock rises with each eviction.
            ix.insert_blob(&h(2 + (i % 2)), 100, false);
            ix.insert_action(
                &h(110 + (i % 2)),
                10,
                &info(&[(2 + (i % 2), 100)], Some(1 + i as u64)),
            );
            if ix.evict_one().unwrap().contains(&ac(101)) {
                gone = true;
                break;
            }
        }
        assert!(gone, "inflation never caught up with the stale action");
    }

    #[test]
    fn a_shared_blob_leaves_only_with_its_last_action() {
        let mut ix = ValueIndex::new();
        ix.insert_blob(&h(1), 100, false);
        ix.insert_blob(&h(2), 100, false);
        ix.insert_action(&h(101), 10, &info(&[(1, 100), (2, 100)], Some(1)));
        ix.insert_action(&h(102), 10, &info(&[(1, 100)], Some(9)));
        assert_eq!(ix.bytes(), 220);
        let gone = ix.evict_one().unwrap();
        assert_eq!(gone, vec![ac(101), cas(2)]);
        assert!(ix.has_blob(&h(1)), "still named by the other action");
        assert_eq!(ix.bytes(), 110);
    }

    #[test]
    fn plan_counts_a_shared_blob_once_and_skips_the_kept_key() {
        let mut ix = ValueIndex::new();
        ix.insert_blob(&h(1), 100, false);
        ix.insert_blob(&h(2), 50, false);
        ix.insert_action(&h(101), 10, &info(&[(1, 100)], Some(1)));
        ix.insert_action(&h(102), 10, &info(&[(1, 100), (2, 50)], Some(2)));
        // Freeing 100 needs both actions (the shared blob only goes with the second).
        let plan = ix.plan_evict(100, &cas(99)).unwrap();
        assert_eq!(plan, vec![ac(101), ac(102), cas(1), cas(2)]);
        // The blob being replaced is not a victim, so its credit is not double counted.
        let plan = ix.plan_evict(60, &cas(1)).unwrap();
        assert!(!plan.contains(&cas(1)));
        assert_eq!(ix.plan_evict(10_000, &cas(99)), None);
    }

    #[test]
    fn a_loose_blob_is_claimed_by_a_later_action_and_released_by_its_removal() {
        let mut ix = ValueIndex::new();
        ix.insert_blob(&h(1), 100, false);
        ix.insert_action(&h(101), 10, &info(&[(1, 100)], Some(5)));
        assert_eq!(ix.plan_evict(1, &cas(99)).unwrap(), vec![ac(101), cas(1)]);
        ix.forget(&ac(101), false);
        assert_eq!(
            ix.plan_evict(1, &cas(99)).unwrap(),
            vec![cas(1)],
            "loose again"
        );
    }

    #[test]
    fn pinned_blobs_count_but_are_never_chosen() {
        let mut ix = ValueIndex::new();
        ix.insert_blob(&h(1), 100, true);
        ix.insert_blob(&h(2), 100, false);
        assert_eq!(ix.bytes(), 200);
        assert_eq!(ix.evict_one().unwrap(), vec![cas(2)]);
        assert_eq!(ix.evict_one(), None);
        assert!(ix.has_blob(&h(1)));
    }

    #[test]
    fn a_missing_blob_keeps_its_action_listed_and_arrival_completes_it() {
        let mut ix = ValueIndex::new();
        ix.insert_action(&h(101), 10, &info(&[(1, 100)], Some(1)));
        assert_eq!(ix.bytes(), 10);
        ix.insert_blob(&h(1), 100, false);
        assert_eq!(ix.bytes(), 110);
        assert_eq!(ix.plan_evict(1, &cas(99)).unwrap(), vec![ac(101), cas(1)]);
    }

    #[test]
    fn exec_time_prefers_execution_span_then_worker_span() {
        let ts = |s: i64, n: i32| {
            Some(Timestamp {
                seconds: s,
                nanos: n,
            })
        };
        let both = ExecutedActionMetadata {
            worker_start: ts(10, 0),
            worker_completed: ts(20, 0),
            execution_start: ts(11, 0),
            execution_completed: ts(13, 500_000_000),
        };
        assert_eq!(exec_micros(&both.encode_to_vec()), Some(2_500_000));
        let worker_only = ExecutedActionMetadata {
            execution_start: None,
            execution_completed: None,
            ..both.clone()
        };
        assert_eq!(exec_micros(&worker_only.encode_to_vec()), Some(10_000_000));
        let backwards = ExecutedActionMetadata {
            execution_start: ts(5, 0),
            execution_completed: ts(4, 0),
            worker_start: None,
            worker_completed: None,
        };
        assert_eq!(exec_micros(&backwards.encode_to_vec()), None);
        assert_eq!(exec_micros(&[]), None);
        assert_eq!(exec_micros(&[0xff, 0xff]), None);
    }

    #[test]
    fn parse_lists_output_blobs_once_with_cost_and_rejects_bad_names() {
        use bazel_cache_proxy_core::proto::reapi::OutputFile;
        let meta = ExecutedActionMetadata {
            execution_start: Some(Timestamp {
                seconds: 1,
                nanos: 0,
            }),
            execution_completed: Some(Timestamp {
                seconds: 4,
                nanos: 0,
            }),
            ..Default::default()
        };
        let file = |hash: String, n: i64| OutputFile {
            path: "o".into(),
            digest: Some(CasDigest {
                hash,
                size_bytes: n,
            }),
            ..Default::default()
        };
        let mut r = ActionResult {
            output_files: vec![file(h(1), 10), file(h(1), 10), file(h(2), 0)],
            execution_metadata: meta.encode_to_vec(),
            ..Default::default()
        };
        let got = ActionInfo::parse(&r.encode_to_vec(), &mut |_| None).unwrap();
        assert_eq!(got.refs, vec![(h(1), 10)]);
        assert_eq!(got.cost_micros, Some(3_000_000));
        r.output_files.push(file("not-a-hash".into(), 5));
        assert_eq!(ActionInfo::parse(&r.encode_to_vec(), &mut |_| None), None);
    }

    #[test]
    fn fresh_loose_blobs_are_spared_while_anything_else_can_go() {
        let mut ix = ValueIndex::new();
        ix.insert_blob(&h(1), 100, false);
        ix.insert_action(&h(101), 10, &info(&[(1, 100)], Some(1)));
        ix.insert_blob(&h(2), 100, false); // output waiting for its action result
        assert_eq!(ix.plan_evict(50, &cas(99)).unwrap(), vec![ac(101), cas(1)]);
        // Nothing else to give: the fresh blob is taken rather than failing the put.
        ix.forget(&ac(101), false);
        ix.forget(&cas(1), false);
        assert_eq!(ix.plan_evict(50, &cas(99)).unwrap(), vec![cas(2)]);
    }

    #[test]
    fn a_plan_driven_eviction_raises_the_clock_like_evict_one() {
        let build = || {
            let mut ix = ValueIndex::new();
            for n in 1..=2u8 {
                ix.insert_blob(&h(n), 100, false);
                ix.insert_action(&h(100 + n), 10, &info(&[(n, 100)], Some(5)));
            }
            ix
        };
        let mut a = build();
        a.evict_one();
        let mut b = build();
        for k in b.plan_evict(1, &cas(99)).unwrap() {
            b.forget(&k, true);
        }
        assert_eq!(a.clock, b.clock);
    }
}
