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
| `max_blob_bytes` | `0` (= `max_pack_bytes`) | Largest single blob to persist; one above `max_pack_bytes` gets a pack of its own (streamed through a scratch file; upload memory is about 4 x 32 MiB, independent of the blob size). Needs scratch disk under the cache root: about the blob's compressed size while building and uploading, and up to four downloaded packs (about 1 GiB of uncompressed pack size in flight, one pack minimum) on restore. An upload gives up after 30 minutes. Larger blobs are served locally but not persisted, and action results that reference them (including files inside an output directory's `Tree`) are not persisted either. Values above 2 GiB are rejected |
| `max_packs` | `24` | When a manifest would list more packs, the whole cache is rewritten as fresh packs |
| `upload` | `true` | Publish on flush. `BAZEL_CACHE_PROXY_UPLOAD` set to `false`, `0`, `no` or `off` forces `false` |

Credentials: `ACTIONS_RESULTS_URL` and `ACTIONS_RUNTIME_TOKEN`. When absent the proxy logs a
warning and serves a local-only disk cache.

Cache entries written per flush: `<prefix>-pack-<run>-<attempt>-<nonce>-f<flush>-<n>` (one or
more) and `<prefix>-manifest-<run>-<attempt>-<nonce>-f<flush>`. The nonce is random per process,
so concurrent jobs never collide on a key.

Validation: `prefix` must match `[A-Za-z0-9._-]{1,128}`; `max_packs >= 1`; `max_pack_bytes >= 1 MiB`; `max_blob_bytes <= 2 GiB`.
An action result whose outputs are not in the local cache yet is held back and retried on a later flush; a corrupt one is dropped. Concurrent runs are merged: packs a peer published during a flush are listed in the manifest, and the manifest is republished (a few times at most) if a peer's hides ours.
A blob larger than `max_pack_bytes` is served locally but never persisted (a warning is logged).
