//! Compares recency eviction with the value policy on a replayed build history under a fixed
//! byte budget, counting the rebuild seconds each one saves.
//!
//! `cargo test -p bazel-cache-proxy-disk --test value_simulation -- --nocapture` runs a synthetic
//! history; add `BCP_SIM_CORPUS=<bazel --disk_cache dir>` and `--ignored` to replay the real
//! action results found there (their sizes and `ExecutedActionMetadata` timings) instead.

use bazel_cache_proxy_core::entry_kind::EntryKind;
use bazel_cache_proxy_disk::value::{ActionInfo, ValueIndex};
use std::collections::{BTreeMap, HashMap};

struct Action {
    ac_size: u64,
    refs: Vec<(u64, u64)>, // (blob id, size)
    cost_micros: u64,
}

impl Action {
    fn bytes(&self) -> u64 {
        self.ac_size + self.refs.iter().map(|r| r.1).sum::<u64>()
    }
}

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
    fn normal(&mut self) -> f64 {
        let (a, b) = (self.unit().max(1e-12), self.unit());
        (-2.0 * a.ln()).sqrt() * (std::f64::consts::TAU * b).cos()
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

/// Mixed build history: many small quick actions (compiles), few big slow ones (links, tests,
/// codegen), and a pool of shared blobs (toolchain outputs) named by about a tenth of them.
fn synthetic(n: usize, rng: &mut Rng) -> Vec<Action> {
    let mut next_blob = 0u64;
    let shared: Vec<(u64, u64)> = (0..n / 40)
        .map(|_| {
            next_blob += 1;
            (
                next_blob,
                (200_000.0 * (1.2 * rng.normal()).exp()) as u64 + 1,
            )
        })
        .collect();
    (0..n)
        .map(|_| {
            let size = (20_000.0 * (1.6 * rng.normal()).exp()).max(64.0);
            // Cost follows size only loosely: a codegen step can be slow and tiny.
            let cost_s = (0.8 * (size / 20_000.0).powf(0.3) * (1.4 * rng.normal()).exp()).max(0.01);
            let mut refs = vec![{
                next_blob += 1;
                (next_blob, size as u64 + 1)
            }];
            if rng.unit() < 0.3 {
                next_blob += 1;
                refs.push((next_blob, (size * 0.2) as u64 + 1));
            }
            if rng.unit() < 0.1 {
                refs.push(shared[rng.below(shared.len())]);
            }
            Action {
                ac_size: 300 + 100 * refs.len() as u64,
                refs,
                cost_micros: (cost_s * 1e6) as u64,
            }
        })
        .collect()
}

trait Store {
    fn hit(&mut self, a: usize) -> bool;
    fn insert(&mut self, a: usize);
}

/// Whole-action LRU: the best a recency policy can do (the proxy's runtime LRU is per blob).
struct LruStore<'a> {
    all: &'a [Action],
    budget: u64,
    used: u64,
    tick: u64,
    last: HashMap<usize, u64>,
    order: BTreeMap<u64, usize>,
    blob_refs: HashMap<u64, u32>,
}

impl Store for LruStore<'_> {
    fn hit(&mut self, a: usize) -> bool {
        let Some(t) = self.last.get_mut(&a) else {
            return false;
        };
        self.order.remove(t);
        self.tick += 1;
        *t = self.tick;
        self.order.insert(self.tick, a);
        true
    }
    fn insert(&mut self, a: usize) {
        let act = &self.all[a];
        if act.bytes() > self.budget {
            return;
        }
        self.used += act.ac_size;
        for (b, s) in &act.refs {
            let n = self.blob_refs.entry(*b).or_insert(0);
            if *n == 0 {
                self.used += s;
            }
            *n += 1;
        }
        self.tick += 1;
        self.last.insert(a, self.tick);
        self.order.insert(self.tick, a);
        while self.used > self.budget {
            let (_, v) = self.order.pop_first().unwrap();
            self.last.remove(&v);
            let va = &self.all[v];
            self.used -= va.ac_size;
            for (b, s) in &va.refs {
                let n = self.blob_refs.get_mut(b).unwrap();
                *n -= 1;
                if *n == 0 {
                    self.used -= s;
                }
            }
        }
    }
}

struct ValueStore<'a> {
    all: &'a [Action],
    budget: u64,
    ix: ValueIndex,
}

fn hex(prefix: char, n: u64) -> String {
    format!("{prefix}{n:063x}")
}

impl Store for ValueStore<'_> {
    fn hit(&mut self, a: usize) -> bool {
        let k = hex('a', a as u64);
        let found = self.ix.has_action(&k);
        if found {
            self.ix.touch_action(&k);
        }
        found
    }
    fn insert(&mut self, a: usize) {
        let act = &self.all[a];
        if act.bytes() > self.budget {
            return;
        }
        for (b, s) in &act.refs {
            self.ix.insert_blob(&hex('b', *b), *s, false);
        }
        let info = ActionInfo {
            refs: act.refs.iter().map(|(b, s)| (hex('b', *b), *s)).collect(),
            cost_micros: Some(act.cost_micros),
        };
        self.ix
            .insert_action(&hex('a', a as u64), act.ac_size, &info);
        while self.ix.bytes() > self.budget {
            let gone = self.ix.evict_one().expect("something is evictable");
            // The index is the whole store here, so what it drops must be an AC or a CAS key.
            assert!(gone
                .iter()
                .all(|k| matches!(k.0, EntryKind::AC | EntryKind::CAS)));
        }
    }
}

struct Outcome {
    saved_s: f64,
    possible_s: f64,
    hits: u64,
    lookups: u64,
}

/// `builds` builds of `per_build` requests each. A build asks for a popularity-weighted pick of
/// the standing set (the code that did not change) and a few actions that are new since the last
/// build; misses are built, and so cost time and enter the store. The first `warmup` builds only
/// fill the store.
fn replay(
    store: &mut dyn Store,
    all: &[Action],
    seed: u64,
    builds: usize,
    warmup: usize,
) -> Outcome {
    let mut rng = Rng(seed);
    let standing = all.len() * 6 / 10;
    let mut fresh = standing;
    let mut live: Vec<usize> = (0..standing).collect();
    let per_build = standing / 2;
    let mut o = Outcome {
        saved_s: 0.0,
        possible_s: 0.0,
        hits: 0,
        lookups: 0,
    };
    for build in 0..builds {
        let mut wanted: Vec<usize> = (0..per_build)
            .map(|_| {
                // Zipf-ish: the low indexes are the hot core.
                let u = rng.unit();
                live[((u * u * u) * live.len() as f64) as usize]
            })
            .collect();
        wanted.sort_unstable();
        wanted.dedup();
        for _ in 0..per_build / 10 {
            // A tenth of the code changed: those actions have new keys.
            if fresh < all.len() {
                let i = rng.below(live.len());
                live[i] = fresh;
                wanted.push(fresh);
                fresh += 1;
            }
        }
        // A random order within a build keeps LRU out of its sequential-scan worst case.
        for i in (1..wanted.len()).rev() {
            wanted.swap(i, rng.below(i + 1));
        }
        for a in wanted {
            let cost = all[a].cost_micros as f64 / 1e6;
            let hit = store.hit(a);
            if build >= warmup {
                o.lookups += 1;
                o.possible_s += cost;
                if hit {
                    o.hits += 1;
                    o.saved_s += cost;
                }
            }
            if !hit {
                store.insert(a);
            }
        }
    }
    o
}

fn compare(label: &str, all: &[Action], fractions: &[f64]) -> Vec<(f64, f64)> {
    let total: u64 = all.iter().map(Action::bytes).sum();
    println!(
        "\n{label}: {} actions, {:.1} MiB of action footprints",
        all.len(),
        total as f64 / 1048576.0
    );
    println!(
        "{:>7} {:>12} {:>12} {:>9} {:>8} {:>8}",
        "budget", "lru saved s", "value saved s", "gain", "lru hit", "val hit"
    );
    let mut out = Vec::new();
    for f in fractions {
        let budget = (total as f64 * f) as u64;
        let mut lru = LruStore {
            all,
            budget,
            used: 0,
            tick: 0,
            last: HashMap::new(),
            order: BTreeMap::new(),
            blob_refs: HashMap::new(),
        };
        let mut val = ValueStore {
            all,
            budget,
            ix: ValueIndex::new(),
        };
        let (builds, warmup) = (40, 10);
        let l = replay(&mut lru, all, 7, builds, warmup);
        let v = replay(&mut val, all, 7, builds, warmup);
        println!(
            "{:>6.0}% {:>12.0} {:>12.0} {:>+8.1}% {:>7.1}% {:>7.1}%",
            f * 100.0,
            l.saved_s,
            v.saved_s,
            (v.saved_s / l.saved_s - 1.0) * 100.0,
            100.0 * l.hits as f64 / l.lookups as f64,
            100.0 * v.hits as f64 / v.lookups as f64
        );
        assert!(l.possible_s > 0.0);
        out.push((l.saved_s, v.saved_s));
    }
    out
}

#[test]
fn value_policy_saves_more_rebuild_time_than_lru_under_the_same_budget() {
    let mut rng = Rng(0x9e3779b97f4a7c15);
    let all = synthetic(20_000, &mut rng);
    let res = compare("synthetic", &all, &[0.05, 0.1, 0.2, 0.3, 0.5]);
    for (i, (l, v)) in res.iter().enumerate() {
        assert!(v > l, "budget #{i}: value saved {v:.0}s, lru {l:.0}s");
    }
}

#[test]
#[ignore = "needs BCP_SIM_CORPUS=<bazel disk cache>; run with --ignored --nocapture"]
fn real_corpus_replay() {
    let dir = std::env::var("BCP_SIM_CORPUS").expect("BCP_SIM_CORPUS");
    let ac = std::path::Path::new(&dir).join("ac");
    let mut files: Vec<(std::time::SystemTime, std::path::PathBuf)> = Vec::new();
    for sub in std::fs::read_dir(&ac).unwrap().flatten() {
        for f in std::fs::read_dir(sub.path()).unwrap().flatten() {
            let m = f.metadata().unwrap();
            files.push((m.modified().unwrap(), f.path()));
        }
    }
    files.sort();
    let mut blob_ids: HashMap<String, u64> = HashMap::new();
    let mut all = Vec::new();
    for (_, p) in &files {
        let bytes = std::fs::read(p).unwrap();
        let Some(info) = ActionInfo::parse(&bytes, &mut |_| Some(vec![])) else {
            continue;
        };
        let Some(cost) = info.cost_micros else {
            continue;
        };
        let refs = info
            .refs
            .iter()
            .map(|(h, s)| {
                let next = blob_ids.len() as u64;
                (*blob_ids.entry(h.clone()).or_insert(next), *s)
            })
            .collect();
        all.push(Action {
            ac_size: bytes.len() as u64,
            refs,
            cost_micros: cost,
        });
    }
    // Keep history order for "new since the last build"; the standing set is the older part.
    compare("real corpus", &all, &[0.05, 0.1, 0.2, 0.3, 0.5]);
}
