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

| Script | Proves |
|---|---|
| `00-harness-controls` | Negative controls: one build against a refused cache address with a failing test shows that the circuit-breaker grep, failing-test count, hit and executed counts, hash comparison and numeric guards each FAIL when the property is false. `bazel_publish` fails when results are not uploaded, and passes a build during which the proxy is frozen for 8 s. |
| `01-cold-warm` | Cold build, flush, a new proxy process with an empty store restores, rebuild executes 0 actions with a remote hit for every action the cold build ran and 0 AC/CAS misses, byte-identical outputs (toplevel); the same with `--remote_download_minimal` (no outputs downloaded, so no hash check).  |
| `02-degraded-restore` | Three packs deleted from the service: Bazel still builds correctly, no CAS 404 follows an AC hit (`cas_get.miss == 0`), `dangling_ac_dropped` counts the withheld results, the circuit breaker stays closed, the next flush heals the chain.  |
| `03-flush-under-failure` | Every pack create declined: flush answers 503 and publishes nothing; two packs declined: 200 with `partial`, `packs_failed`, `blobs_pending`; storage quota: consistent chain. After each, a restore never serves a result without its outputs and a later flush converges to 0 executed actions.  |
| `04-concurrent-writers` | Two runs from one base manifest flushing one after the other (4a) and at the same instant (4b), then a third run restoring: nothing dropped, `cas_get.miss == 0`; with PR #21 both runs' work survives 4a, on main at least one run's does (documented last-writer-wins).  |
| `05-pruner-current` | `tools/ci/prune-actions-caches.py` of `stapler-squad` (pinned commit, unmodified, behind a `gh api` shim over the fake's REST endpoints) leaves a fresh three-run chain alone, removes only the two superseded manifests when everything is 8 days old but the newest chain was just restored, and an idle chain disappears cleanly into a cold start.  |
| `05-pruner-legacy` | Replays the pruner before `stapler-squad#2172` (keeps the newest two packs of each flush): packs go (12 of 22 entries in one run), Bazel still passes with identical outputs; with PR #21 no CAS 404, `dangling_ac_dropped` counts the loss and a flush heals it. The hit rate is printed (18/233 with PR #21).  |
| `06-shutdown-flush` | SIGTERM while Bazel is building: Bazel still passes, the proxy exits within `shutdown_flush_timeout_secs`, the shutdown flush leaves a manifest a new run restores with no dropped packs; with a service stalled for 15 s per request the proxy gives up at the 35 s timeout and nothing inconsistent is left.  |
| `07-pr-readonly` | `upload = false` and `BAZEL_CACHE_PROXY_UPLOAD=false` runs get every unchanged action from main's chain (222 hits, only the 11 salted actions run), `/admin/flush` reports `skipped_reason`, and the service sees no `CreateCacheEntry` call and no new key.  |
| `08-eviction-pressure` | `max_local_bytes` just below the working set: builds stay correct (with `--experimental_remote_cache_eviction_retries=5`, the documented mitigation), the cache keeps serving, and after 600 MiB of churn the store stays within 6% of its limit and above 60% of it, so accounting neither undercounts nor overcounts. The proxy exposes no tracked-size counter; accounting is checked against `du`.  |
| `09-oversized-blob` | A blob larger than `max_local_bytes` is rejected with 413 and evicts nothing: the ten small blobs written before it are still served, and a blob that fits is still accepted ([#23](https://github.com/tstapler/bazel-cache-proxy/issues/23)). |
| `10-visibility-lag` | The service answers a miss for a just-finalized pack for six lookups (`lookup_lag` fault), past the old five-probe window: the flush waits it out (up to about 7.85 s per pack, within the shared 15 s budget), is not partial, and every blob is served after a restore. No Bazel. |
| `11-incomplete-rewrite` | Four runs leave four half-full packs; a fifth must rewrite the cache (4 + 3 packs > `max_packs`) and loses one pack of the rewrite. The old chain stays whole: every blob and action result of runs 1-4 is still served after a restore (the flush used to drop the oldest packs to fit the incomplete rewrite, losing 2 of 4 blobs). No Bazel. |
| `12-staggered-visibility` | The service serves each pack only 4 s after it was finalized (`visible_after_ms` fault) and eight packs are saved in well under that: the flush verifies after all saves, so it is not partial and every blob is served after a restore. No Bazel. |
| `13-restore-over-limit` | The restored cache (24 MB) is larger than `max_local_bytes` (10 MiB), as when stapler-squad's 11.6 GB cold set met an 8 GiB limit and the hit rate fell to 0.0: the store shrinks by whole actions, so about 10 or more of 40 action results are still served and every served one has all its outputs. No Bazel. |
| `14-value-eviction` | The same over-limit restore, but every fourth of 40 actions took an hour to build and the rest a second: the default `value` policy keeps all 10 hour-long ones (and every served action has all its outputs); `eviction_policy = "lru"` keeps only the newest, so at most 6 of them. No Bazel. |
| `15-sweep-unreachable` | Opening after a restore deletes the 6 restored CAS blobs no action result reaches, and the rewrite (`max_packs = 2`) leaves them out (`blobs_swept`), keeps every output file and stdout blob an action result names, and keeps a blob written in the sweeping run whose action result has not arrived. After a restore the swept blobs answer 404. No Bazel. |

## CI

[`.github/workflows/e2e-bazel.yml`](../../.github/workflows/e2e-bazel.yml) builds the binaries once,
then runs one job per scenario (each under 15 minutes) nightly, on pushes to main, on manual dispatch and on pull
requests that touch `crates/`, `scripts/e2e/`, `tests/bazel-e2e/` or the workflow. The
`real Actions cache` jobs (about 400 MiB written to the shared repository cache each time, capped at 600 MiB by the script, entries deleted by an `always()` cleanup job) never run on pull requests, only on schedule, push to main and dispatch. They run the same round trip as `01` against the live service with the key
prefix `exp-e2e-<run>` (`scripts/e2e/real-gha.sh cold|warm`) and delete their entries
afterwards. Most scenarios append their headline numbers to the job summary;.

## Known limits found while writing these

- Two flushes at the same instant cannot see each other, so only one run's work
  survives (04b asserts consistency, not survival). Runs that finish apart merge.
- A manifest create declined by quota answers HTTP 500 with
  "... and 2 suffixed variants already exist", although the chain stays consistent.
- A plain LRU under a cyclic scan larger than the store keeps almost nothing (2 of 233 hits in 08),
  by design.
- Fake service gaps: it requires a non-empty `Authorization: Bearer` token but does not check the
  token, Azure headers (`x-ms-version`, block ids) or key reservation between Create and Finalize;
  `quota_bytes` declines creates, whereas GitHub evicts old entries over its limit (rate limiting is
  modelled separately as `twirp_fail` with status 429); entries have no branch scoping. The
  `real Actions cache` jobs cover the protocol details; scoping is untested.
- The 3 s Bazel remote timeout can trip the circuit breaker on a loaded runner. `bazel_run` logs the load
  and retries a build once only when the breaker message appears and the proxy shows no dangling
  drops and no CAS misses.
- Bazel drops an upload that exceeds `--remote_timeout` with only a warning. Builds whose results a
  later step replays (`build_chain`, the damaged build of `05-pruner-legacy`) use `bazel_publish`:
  a 60 s timeout, plus a check that every executed action's result reached the proxy.
