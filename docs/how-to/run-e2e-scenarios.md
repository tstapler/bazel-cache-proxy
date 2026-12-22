# Run the end-to-end Bazel scenarios

Real Bazel (via bazelisk, 9.3.1, as `tstapler/stapler-squad` uses) builds a synthetic workspace
against the real `bazel-cache-proxy` binary. The GitHub Actions cache service is replaced by
`fake-gha` ([`crates/bazel-cache-proxy-e2e`](../../crates/bazel-cache-proxy-e2e)), which speaks
the same Twirp, block-blob and download protocol and can inject faults. Assertions read Bazel's
build event protocol (remote cache hits, locally executed actions, test results), the proxy's
`/admin/stats` and what the fake service holds, never only an exit code.

```
scripts/e2e/run.sh                 # all scenarios (builds the proxy and the fake first)
scripts/e2e/run.sh 02-degraded-restore 07-pr-readonly
E2E_PR21=1 scripts/e2e/run.sh      # also the scenarios that need PR #21 (see below)
```

Needs `bazelisk` (or a `bazel` that is bazelisk), `jq`, `curl`, `openssl`, `python3`, `flock`.
One scenario runs at a time (fixed ports 18777 for the fake, 19090 and 19190 for proxies, one
Bazel at a time); scratch is `$E2E_ROOT` (default `~/.cache/bcp-e2e-run`, about 2 GiB per scenario,
Bazel output bases are removed on exit, logs and stores stay for debugging). Pass `PROXY_BIN` and `FAKE_BIN` to test a binary you built yourself.

## Workspace

`tests/bazel-e2e` has 150 leaf genrules, 15 group and aggregate genrules, 10 genrules that depend
on `salt.txt` (edit it to change only those 11 actions), 24 `sh_test` targets and incompressible
outputs of 40 MiB, 300 MiB and six of 3 MiB: 233 non-internal actions in all. The 300 MiB output
is larger than `max_pack_bytes`, the 40 MiB one larger than the 32 MiB upload block.
Every build uses a brand-new `--output_base`, so nothing is served from Bazel's own state, and
the CI flags of `stapler-squad`'s `.bazelrc` (`--remote_timeout=3s`, `--remote_retries=1`,
circuit breaker `failure` with threshold 10 over 60 s, `--remote_download_toplevel`).

## Scenarios

| Script | Proves | Needs PR #21 |
|---|---|---|
| `01-cold-warm` | Cold build, flush, a new proxy process with an empty store restores, rebuild executes 0 actions with a remote hit for every action the cold build ran and 0 AC/CAS misses, byte-identical outputs (toplevel); the same with `--remote_download_minimal` (no outputs downloaded, so no hash check). | no |
| `02-degraded-restore` | Three packs deleted from the service: Bazel still builds correctly, no CAS 404 follows an AC hit (`cas_get.miss == 0`), `dangling_ac_dropped` counts the withheld results, the circuit breaker stays closed, the next flush heals the chain. | yes (on main it fails with `cas_miss=3`) |
| `03-flush-under-failure` | Every pack create declined: flush answers 503 and publishes nothing; two packs declined: 200 with `partial`, `packs_failed`, `blobs_pending`; storage quota: consistent chain. After each, a restore never serves a result without its outputs and a later flush converges to 0 executed actions. | yes |
| `04-concurrent-writers` | Two runs from one base manifest flushing one after the other (4a) and at the same instant (4b), then a third run restoring: nothing dropped, `cas_get.miss == 0`; with PR #21 both runs' work survives 4a, on main at least one run's does (documented last-writer-wins). | partly |
| `05-pruner-current` | `tools/ci/prune-actions-caches.py` of `stapler-squad` (pinned commit, unmodified, behind a `gh api` shim over the fake's REST endpoints) leaves a fresh three-run chain alone, removes only the two superseded manifests when everything is 8 days old but the newest chain was just restored, and an idle chain disappears cleanly into a cold start. | no |
| `05-pruner-legacy` | Replays the pruner before `stapler-squad#2172` (keeps the newest two packs of each flush): packs go (12 of 22 entries in one run), Bazel still passes with identical outputs; with PR #21 no CAS 404, `dangling_ac_dropped` counts the loss and a flush heals it. The hit rate is printed (18/233 with PR #21). | partly |
| `06-shutdown-flush` | SIGTERM while Bazel is building: Bazel still passes, the proxy exits within `shutdown_flush_timeout_secs`, the shutdown flush leaves a manifest a new run restores with no dropped packs; with a service stalled for 15 s per request the proxy gives up at the 35 s timeout and nothing inconsistent is left. | no |
| `07-pr-readonly` | `upload = false` and `BAZEL_CACHE_PROXY_UPLOAD=false` runs get every unchanged action from main's chain (222 hits, only the 11 salted actions run), `/admin/flush` reports `skipped_reason`, and the service sees no `CreateCacheEntry` call and no new key. | no |
| `08-eviction-pressure` | `max_local_bytes` just below the working set: builds stay correct (with `--experimental_remote_cache_eviction_retries=5`, the documented mitigation), the cache keeps serving, and after 600 MiB of churn the store stays within 6% of its limit and above 60% of it, so accounting neither undercounts nor overcounts. The proxy exposes no tracked-size counter; accounting is checked against `du`. | CAS-miss check only |

Scenarios that need PR #21 print `SKIP` and pass unless `E2E_PR21=1`. In CI they run when the
repository variable `E2E_PR21` is `true` or the `enable_pr21` input of a manual dispatch is set;
flip the variable (or delete `needs_pr21` and the `E2E_PR21` conditionals) once #21 is on main.

## CI

[`.github/workflows/e2e-bazel.yml`](../../.github/workflows/e2e-bazel.yml) builds the binaries once,
then runs one job per scenario (each under 15 minutes) nightly, on manual dispatch and on pull
requests that touch `crates/`, `scripts/e2e/`, `tests/bazel-e2e/` or the workflow. The
`real Actions cache` jobs run the same round trip as `01` against the live service with the key
prefix `exp-e2e-<run>` (`scripts/e2e/real-gha.sh cold|warm`) and delete their entries
afterwards. Most scenarios append their headline numbers to the job summary; skipped ones say so there.

## Known limits found while writing these

- A blob larger than `max_local_bytes` evicts the whole local store: with a 200 MiB limit and the
  300 MiB output, the store held 312 bytes after a cold build and the next build had 0 hits.
- Two flushes at the same instant cannot see each other, so with PR #21 only one run's work
  survives (04b asserts consistency, not survival). Runs that finish apart merge.
- With PR #21, a manifest create declined by quota answers HTTP 500 with
  "... and 2 suffixed variants already exist", although the chain stays consistent.
- A plain LRU under a cyclic scan larger than the store keeps almost nothing (2 of 233 hits in 08),
  by design.
