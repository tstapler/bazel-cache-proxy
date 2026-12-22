# Use the proxy in GitHub Actions

1. Export the cache credentials with an action (`crazy-max/ghaction-github-runtime`, pinned to a
   SHA). Plain `run:` steps do not get `ACTIONS_RESULTS_URL` / `ACTIONS_RUNTIME_TOKEN`.
2. Start `bazel-cache-proxy serve --config proxy.toml` in the background and wait for `/healthz`
   (up to a minute: the restore finishes before the listener binds).
3. Pass `--remote_cache=http://127.0.0.1:9090/cache` to Bazel.
4. After the build, publish the cache (see "Shutting down" below).

## Shutting down

Do not rely on the proxy's SIGTERM flush inside a job: nothing guarantees the runner stops a
background step's process gracefully (not verified for every runner version). Flush explicitly
in a final step:

```yaml
- name: Publish cache
  if: always()               # also after a failed or cancelled build
  continue-on-error: true    # a cache upload problem must not fail the build
  timeout-minutes: 10        # hard stop for the step
  run: |
    curl -sS --fail-with-body --max-time 540 -X POST http://127.0.0.1:9090/admin/flush | tee flush.json
    curl -fsS http://127.0.0.1:9090/admin/stats | tee -a "$GITHUB_STEP_SUMMARY"
```

- `/admin/flush` is idempotent; a second call (or the SIGTERM flush) reports `no new blobs`.
- Keep `curl --max-time` below the step's `timeout-minutes` so the failure is the readable one.
- On cancellation `if: always()` steps still run, but GitHub force-stops the job after a short
  grace period, so a large upload may be cut off. The next run then restores the previous manifest and
  republishes, so nothing is corrupted.
- If you stop the proxy yourself (`kill -TERM`), it flushes bounded by
  `shutdown_flush_timeout_secs` (default 120; a gha `flush_deadline_secs` must leave 30 s of it) and exits 1 if that fails. The stats line is
  logged either way: `grep 'bazel-cache-proxy stats:' proxy.log`.
- A flush that could publish only some packs still answers 200: check `partial`, `warnings` and `blobs_pending` ([partial flushes](../reference/configuration.md#partial-flushes)). `--fail-with-body` prints the reason when it answers 5xx.
- Read the flush JSON: `skipped_reason` says why nothing was published, and `incomplete` flags a
  manifest that may omit something (the next run repairs it).
- Hit rate and timings are in `/admin/stats` ([fields](../reference/stats.md)); `ac_get.hit_rate`
  is the build's cache hit rate.

Choose `prefix` per job type; hits are keyed by Bazel's action digests, so sharing across
unrelated workflows wastes budget rather than causing wrong results.

Keep pull requests from fork or untrusted branches read-only (`BAZEL_CACHE_PROXY_UPLOAD=false`).
A working end-to-end example is [`scripts/gha-proof.sh`](../../scripts/gha-proof.sh) driven by
[`.github/workflows/gha-cache-proof.yml`](../../.github/workflows/gha-cache-proof.yml).
