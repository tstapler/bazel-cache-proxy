# Configuration reference

TOML file passed with `serve --config <file>`; environment variables prefixed `BAZEL_CACHE_`
override top-level keys (figment). `BAZEL_CACHE_PROXY_UPLOAD` also starts with that prefix and is
ignored by the config loader; it is read separately. Validate with `validate-config --config <file>`.

| Key | Default | Meaning |
|---|---|---|
| `http_addr` | `127.0.0.1:9090` | HTTP listener (`/cache/{ac,cas}/<sha256>`, `/healthz`, `/readyz`, `/metrics`, `GET /admin/stats` ([fields](stats.md)), `POST /admin/flush`) |
| `grpc_addr` | `127.0.0.1:9091` | gRPC listener (REAPI cache + ByteStream) |
| `metrics_path` | `/metrics` | Prometheus scrape path |
| `shutdown_flush_timeout_secs` | `120` | Longest the final flush at shutdown may take; on expiry the proxy logs the error and exits with status 1 |
| `backend.type` | required | `disk`, `s3`, `gcs`, `sqlite`, `gha`, `layered` |

## `backend.type = "gha"`

| Key | Default | Meaning |
|---|---|---|
| `prefix` | `bazel` | Key prefix. Include OS/arch/workflow so unrelated caches stay apart |
| `root` | `$RUNNER_TEMP/bazel-cache-proxy` | Local working cache |
| `max_local_bytes` | `4 GiB` | LRU bound for the local cache. A single blob larger than this is rejected without evicting anything: HTTP 413 (gRPC `FAILED_PRECONDITION`, which Bazel does not retry). Bazel does not retry it but still counts it as a failure toward its remote-cache circuit breaker, bounded by the number of oversized blobs per breaker window; the blob is not stored or published. A blob that fits only after eviction removes the fewest entries needed, oldest first |
| `eviction_policy` | `"value"` | What the local cache drops when it is over `max_local_bytes`, at runtime and when a restore overflows it. `"value"` drops whole actions (the action result and the outputs only it names) lowest rebuild-cost-per-byte first, using the execution time Bazel records in the result's `ExecutedActionMetadata`; an inflation clock makes entries that are never hit age out, and an action without timings is ranked by recency, so a store with no timings behaves like LRU. `"lru"` is the previous behaviour (oldest first) and is the rollback. Also accepted by `backend.type = "disk"` |
| `max_pack_bytes` | `200 MiB` | Uncompressed size per pack (built into a scratch file under `<root>/.pack-tmp` and uploaded in blocks; not held in memory) |
| `max_blob_bytes` | `0` (= `max_pack_bytes`) | Largest single blob to persist; one above `max_pack_bytes` gets a pack of its own (streamed through a scratch file; upload memory is about 4 x 32 MiB, independent of the blob size). Needs scratch disk under the cache root: about the blob's compressed size while building and uploading, and up to four downloaded packs (about 1 GiB of compressed pack size in flight, one pack minimum) on restore. An upload gives up after 30 minutes. Larger blobs are served locally but not persisted (a blob above `max_local_bytes` is rejected with 413 on upload, so the effective limit is the smaller of the two; a warning is logged at startup when `max_blob_bytes` or `max_pack_bytes` exceeds `max_local_bytes`), and action results that reference them (including files inside an output directory's `Tree`) are not persisted either. Values above 2 GiB are rejected |
| `max_packs` | `24` | When a manifest would list more packs, the whole cache is rewritten as fresh packs. At least 2 (one pack for blobs, one reserved for action results); smaller values are rejected. A rewrite that produces no packs never replaces the published chain |
| `compression_level` | `9` | zstd level (1-22) of packs written from now on. Packs already in the cache are read whatever their level, and a run with another setting restores them unchanged. Measured on 1.06 GiB of real Bazel outputs for a Go repository (mostly Go `.a` archives and test binaries, six packs of about 180 MiB, one thread): level 3 packs 277.9 MB (compress 6.5 s, decompress 1.1 s); 9 with window 27, 230.1 MB (20.1 s, 1.2 s); 12 with window 27, 225.7 MB (46.4 s, 1.5 s); with the zstd CLI, 19 with window 27 reaches 194.1 MB but takes 422 s per GB, longer than `flush_deadline_secs` for a full rewrite. A pack being built is not interrupted by the deadline, so keep the level where one pack (about 200 MiB) compresses in well under the deadline; at the default, roughly 20 s per GiB, so a single `max_blob_bytes` blob of 2 GiB is about 40 s or more. Levels above 12 with a window need much more time and memory |
| `compression_window_log` | `27` | log2 of the zstd window for new packs, with long-distance matching; `0` keeps the level's default window (what releases before this setting wrote). 10 to 27: 27 (128 MiB) is the largest window an unmodified zstd decoder accepts, so packs stay readable by older releases. Decompressing needs about 128 MiB; compressing needs at least that plus the match tables (not measured, more at higher levels). A shared dictionary was tried and gained under 0.02% on packs of this kind, so there is none |
| `sweep_unreachable` | `true` | After the restore, before the proxy serves anything, CAS blobs that no restored action result reaches (through output files, `stdout`/`stderr` digests or the files of an output `Tree`) are deleted locally, so the next rewrite no longer republishes them. Skipped when the run does not upload, the restore was partial or degraded, the store has no action results, or any action result cannot be traced (undecodable, unreadable, oversized, a missing `Tree`, a `root_directory_digest`). Anything stored without an action result (build-event artifacts, repository-cache or downloader entries keyed by digest, CAS-only use alongside a few action results) is dropped at the next run's open and must be fetched or uploaded again; set `false` to keep such blobs. The published chain shrinks only when a rewrite happens; the next flush that publishes reports the count as `blobs_swept`. A peer run that published an action result naming a swept blob before this run's rewrite leaves that action result without its blob; it is then a cache miss, never a wrong answer |
| `flush_deadline_secs` | `240`, lowered to `shutdown_flush_timeout_secs - 30` | Longest one flush spends uploading CAS packs. Packs not uploaded by then stay pending for the next flush and the response is a partial success (see [Partial flushes](#partial-flushes)). An explicit value must be between 1 and `shutdown_flush_timeout_secs - 30` (the margin is for the visibility probes and the manifest publish): otherwise the config is rejected at startup and by `validate-config`, because a shutdown flush cut off mid-upload orphans packs. `0` (no limit) is rejected. With a gha backend `shutdown_flush_timeout_secs` must exceed 30 |
| `upload` | `true` | Publish on flush. `BAZEL_CACHE_PROXY_UPLOAD` set to `false`, `0`, `no` or `off` forces `false` |

Credentials: `ACTIONS_RESULTS_URL` and `ACTIONS_RUNTIME_TOKEN`. When absent the proxy logs a
warning and serves a local-only disk cache.

Cache entries written per flush: `<prefix>-pack-<run>-<attempt>-<nonce>-f<flush>-<n>` (one or
more) and `<prefix>-manifest-<run>-<attempt>-<nonce>-f<flush>`. The nonce is random per process,
so concurrent jobs never collide on a key.

A manifest key that contains `-full` lists only packs uploaded by that flush, so that manifest does
not reference entries created before those packs. This says nothing about other manifests, including
one a concurrent run has yet to publish.

Validation: `prefix` must match `[A-Za-z0-9._-]{1,128}`; `max_packs >= 1`; `max_pack_bytes >= 1 MiB`; `max_blob_bytes <= 2 GiB`.
An action result whose outputs are not in the local cache yet is held back and retried on a later flush; a corrupt one is dropped. Concurrent runs are merged: packs a peer published during a flush are listed in the manifest, and the manifest is republished (a few times at most) if a peer's hides ours.
A blob larger than `max_pack_bytes` is served locally but never persisted (a warning is logged).

## Partial flushes

A flush publishes as much as it can instead of failing outright. Blobs go out newest first. Action results
travel in their own small pack, uploaded last and exempt from the deadline and failure-streak
cut-offs; one `max_packs` slot is reserved for it, and it holds only results whose blobs are in
the chain (just uploaded or published earlier), so a cut-off flush never publishes a result
without its outputs. Results that fit ride in the last blob pack instead of getting a pack of their own (fewer, smaller rewrites). Held-back results (aged out after a few flushes) and blobs left out for lack of room are offered again by the next flush. A pack that fails to build or upload is skipped; after three failures in a row (packs already in flight still finish), or
once `flush_deadline_secs` is spent, the remaining packs are left for the next flush. When the
cache to rewrite needs more than `max_packs` packs, the oldest packs are left out.

`POST /admin/flush` then answers `200` with `"partial": true`, `packs_failed`, `blobs_pending`
(blobs not published, still on local disk) and `warnings` (one reason per failed pack). If no
pack at all could be published the answer is `503` (or `500` for a local I/O error) with the
reason in the body and in the proxy log (`flush failed: ...`); use `curl --fail-with-body` to see
it. A blob whose own single-blob pack fails three uploads with an error that names the blob (HTTP 400, 413 or 422; not 401, 403, 429, network or disk errors) is quarantined for 10 minutes: it stays in the local cache and is served, but is not published (logged as `quarantined`; `blobs_quarantined` in the flush report and in [stats](stats.md)). A blob already in the published chain is never kept out of a rewrite. A rewrite that only partly succeeds keeps the packs it would have replaced, and the next
flush repeats the whole rewrite.

## Dangling action results

A cached action result is served only if every blob it names (output files, stdout, stderr, the
`Tree` of each output directory and the files inside it, when the tree is at most 1 MiB) is in the
local store. Otherwise the lookup is a miss, so Bazel never sees an
action-cache hit followed by a CAS 404 (which counts towards its remote-cache circuit breaker).
The entry is hidden, not deleted, and the verdict is reused for 5 seconds while the entry is unchanged (so a large `Tree` is not re-read per request); an output that arrives within that window becomes visible after it. The check does not promote the outputs in the local LRU. This covers entries restored from packs whose blobs were evicted, and entries whose blobs the
local LRU evicted later. Only local files are consulted. Counted in `dangling_ac_dropped`
([stats](stats.md)).

## Shutdown flush

The shutdown flush is given an absolute cut-off a little before `shutdown_flush_timeout_secs`, and the time it waits for another flush's lock counts against it. No CAS pack is started within a reserve (up to 30 s) before the cut-off, to leave time for the action-result pack and the manifest. A pack already uploading runs on, and if it ends too close to the cut-off (within 5 s at most) the action-result pack is left out and the flush reports partial; the manifest republish and the rewrite-after-a-peer rounds are skipped once the cut-off is near. The hard timeout remains the backstop.

After a `POST /admin/flush` in which nothing failed or was cut off, the shutdown flush does nothing unless something was written since: what did not fit in `max_packs` would not fit a second time, and trying would rewrite the whole cache while the process is exiting.

Packs are compressed and uploaded up to four at a time (no more than the cores), and one at a time under the shutdown cut-off.
