//! Concurrent put/get/contains/delete/evict must leave the tracked size and entry count equal to
//! what is on disk. Seeds are fixed, so a failing (config, seed) pair is reported and reproducible
//! as an input (thread scheduling still varies, so a rare miss needs a rerun).

use bazel_cache_proxy_core::{backend::StorageBackend, entry_kind::EntryKind, error::CacheError};
use bazel_cache_proxy_disk::DiskBackend;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use tempfile::TempDir;

fn on_disk(root: &std::path::Path) -> (u64, usize, usize) {
    let (mut bytes, mut files, mut tmp) = (0, 0, 0);
    for k in ["AC", "CAS"] {
        for e in std::fs::read_dir(root.join(k)).unwrap() {
            let e = e.unwrap();
            if e.path().extension().is_some_and(|x| x == "tmp") {
                tmp += 1;
            } else {
                bytes += e.metadata().unwrap().len();
                files += 1;
            }
        }
    }
    (bytes, files, tmp)
}

struct Cfg {
    max_size: u64,
    lru_cap: usize,
    delete: bool,
}

async fn run(c: &Cfg, seed: u64) -> Option<String> {
    let dir = TempDir::new().unwrap();
    let b = Arc::new(
        DiskBackend::with_lru_capacity(dir.path().to_path_buf(), c.max_size, c.lru_cap)
            .await
            .unwrap(),
    );
    let blobs: Arc<Vec<(String, Vec<u8>)>> = Arc::new(
        (0..24u8)
            .map(|i| {
                let d = vec![i; 50 + (i as usize * 37) % 400];
                (format!("{:x}", Sha256::digest(&d)), d)
            })
            .collect(),
    );
    let mut workers = vec![];
    for w in 0..8u64 {
        let (b, blobs, delete, c_max) = (b.clone(), blobs.clone(), c.delete, c.max_size);
        workers.push(tokio::spawn(async move {
            let mut x = seed
                .wrapping_mul(6364136223846793005)
                .wrapping_add(w * 7919 + 1);
            for _ in 0..600 {
                x = x
                    .wrapping_mul(6364136223846793005)
                    .wrapping_add(1442695040888963407);
                let (h, d) = &blobs[(x >> 33) as usize % blobs.len()];
                // AC keys share the hash space but are distinct entries.
                let kind = if (x >> 45).is_multiple_of(4) {
                    EntryKind::AC
                } else {
                    EntryKind::CAS
                };
                match (x >> 20) % 10 {
                    0..=5 => {
                        let r = std::io::Cursor::new(d.clone());
                        // Oversized blobs (the store limit can be below a blob) are the only
                        // legitimate failure.
                        let r = b.put(kind, h, d.len() as i64, Box::new(r)).await;
                        if let Err(e) = r {
                            assert!(
                                matches!(e, CacheError::TooLarge { .. }) && d.len() as u64 > c_max,
                                "unexpected put failure for {} bytes: {e}",
                                d.len()
                            );
                        }
                    }
                    6 | 7 => {
                        let _ = b.contains(kind, h, 0).await;
                    }
                    8 => {
                        let _ = b.get(kind, h, 0).await;
                    }
                    _ if delete => {
                        let _ = b.delete(kind, h).await;
                    }
                    _ => {}
                }
                if x.is_multiple_of(7) {
                    tokio::task::yield_now().await;
                }
            }
        }));
    }
    for w in workers {
        w.await.unwrap();
    }
    let (bytes, files, tmp) = on_disk(dir.path());
    let (tracked, entries) = (b.current_size(), b.tracked_entries().await);
    // Concurrent puts each check room before either adds, so allow one blob (<= 450 B) per worker.
    let over = c.max_size < 100_000 && tracked > c.max_size + 8 * 450;
    (tracked != bytes || entries != files || tmp != 0 || over).then(|| {
        format!(
            "max={} cap={} delete={} seed={seed}: tracked={tracked} real={bytes} entries={entries} files={files} tmp={tmp}",
            c.max_size, c.lru_cap, c.delete
        )
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn tracked_state_matches_disk_under_concurrency() {
    let cfgs = [
        Cfg {
            max_size: 100_000,
            lru_cap: 1000,
            delete: false,
        },
        Cfg {
            max_size: 3000,
            lru_cap: 1000,
            delete: false,
        },
        Cfg {
            max_size: 3000,
            lru_cap: 1000,
            delete: true,
        },
        Cfg {
            max_size: 100_000,
            lru_cap: 5,
            delete: false,
        },
        Cfg {
            max_size: 100_000,
            lru_cap: 1000,
            delete: true,
        },
        // Limits below many of the blobs (50-450 B): oversized puts mixed with evicting ones.
        Cfg {
            max_size: 300,
            lru_cap: 1000,
            delete: false,
        },
        Cfg {
            max_size: 150,
            lru_cap: 1000,
            delete: true,
        },
    ];
    let seeds: u64 = std::env::var("STRESS_SEEDS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(20);
    let (mut bad, mut total) = (vec![], 0);
    for c in &cfgs {
        for seed in 0..seeds {
            total += 1;
            bad.extend(run(c, seed).await);
        }
    }
    assert!(
        bad.is_empty(),
        "{}/{total} runs drifted:\n{}",
        bad.len(),
        bad.join("\n")
    );
}

#[tokio::test]
async fn startup_scan_beyond_capacity_deletes_the_overflow() {
    let dir = TempDir::new().unwrap();
    for k in ["AC", "CAS"] {
        std::fs::create_dir_all(dir.path().join(k)).unwrap();
    }
    for i in 0..5 {
        std::fs::write(dir.path().join("CAS").join(format!("{i:064x}")), [0u8; 100]).unwrap();
    }
    let b = DiskBackend::with_lru_capacity(dir.path().to_path_buf(), 100_000, 2)
        .await
        .unwrap();
    let (bytes, files, _) = on_disk(dir.path());
    assert_eq!(
        (b.current_size(), b.tracked_entries().await),
        (bytes, files)
    );
    assert_eq!(files, 2);
}
