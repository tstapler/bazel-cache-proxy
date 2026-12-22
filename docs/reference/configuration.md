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
| `max_local_bytes` | `4 GiB` | LRU bound for the local cache |
| `max_pack_bytes` | `200 MiB` | Uncompressed size per pack (built into a scratch file under `<root>/.pack-tmp` and uploaded in blocks; not held in memory) |
| `max_blob_bytes` | `0` (= `max_pack_bytes`) | Largest single blob to persist; one above `max_pack_bytes` gets a pack of its own (streamed through a scratch file; upload memory is about 4 x 32 MiB, independent of the blob size). Needs scratch disk under the cache root: about the blob's compressed size while building and uploading, and up to four downloaded packs (about 1 GiB of compressed pack size in flight, one pack minimum) on restore. An upload gives up after 30 minutes. Larger blobs are served locally but not persisted, and action results that reference them (including files inside an output directory's `Tree`) are not persisted either. Values above 2 GiB are rejected |
| `max_packs` | `24` | When a manifest would list more packs, the whole cache is rewritten as fresh packs |
| `flush_deadline_secs` | `240` | Longest one flush spends uploading packs. Packs not uploaded by then stay pending for the next flush and the response is a partial success (see [Partial flushes](#partial-flushes)). `0` = no limit. Keep it below `curl --max-time` and `shutdown_flush_timeout_secs` |
| `upload` | `true` | Publish on flush. `BAZEL_CACHE_PROXY_UPLOAD` set to `false`, `0`, `no` or `off` forces `false` |

Credentials: `ACTIONS_RESULTS_URL` and `ACTIONS_RUNTIME_TOKEN`. When absent the proxy logs a
warning and serves a local-only disk cache.

Cache entries written per flush: `<prefix>-pack-<run>-<attempt>-<nonce>-f<flush>-<n>` (one or
more) and `<prefix>-manifest-<run>-<attempt>-<nonce>-f<flush>`. The nonce is random per process,
so concurrent jobs never collide on a key.

Validation: `prefix` must match `[A-Za-z0-9._-]{1,128}`; `max_packs >= 1`; `max_pack_bytes >= 1 MiB`; `max_blob_bytes <= 2 GiB`.
An action result whose outputs are not in the local cache yet is held back and retried on a later flush; a corrupt one is dropped. Concurrent runs are merged: packs a peer published during a flush are listed in the manifest, and the manifest is republished (a few times at most) if a peer's hides ours.
A blob larger than `max_pack_bytes` is served locally but never persisted (a warning is logged).

## Partial flushes

A flush publishes as much as it can instead of failing outright. Blobs go out newest first, CAS
blobs before action results (so a cut-off flush does not publish results whose outputs are
missing). A pack that fails to build or upload is skipped; after three failures in a row, or
once `flush_deadline_secs` is spent, the remaining packs are left for the next flush. When the
cache to rewrite needs more than `max_packs` packs, the oldest packs are left out.

`POST /admin/flush` then answers `200` with `"partial": true`, `packs_failed`, `blobs_pending`
(blobs not published, still on local disk) and `warnings` (one reason per failed pack). If no
pack at all could be published the answer is `503` (or `500` for a local I/O error) with the
reason in the body and in the proxy log (`flush failed: ...`); use `curl --fail-with-body` to see
it. A rewrite that only partly succeeds keeps the packs it would have replaced, and the next
flush repeats the whole rewrite.

## Dangling action results

A cached action result is served only if every blob it names (output files, stdout, stderr, the
`Tree` of each output directory and the files inside it, when the tree is at most 1 MiB) is in the
local store. Otherwise the lookup is a miss and the entry is deleted, so Bazel never sees an
action-cache hit followed by a CAS 404 (which counts towards its remote-cache circuit breaker).
This covers entries restored from packs whose blobs were evicted, and entries whose blobs the
local LRU evicted later. Only local files are consulted. Counted in `dangling_ac_dropped`
([stats](stats.md)).
