# bazel-cache-proxy

A Bazel remote cache (HTTP and gRPC) whose storage can be the **GitHub Actions cache**, so a CI
job gets a persistent `--remote_cache` with no cache server, cloud account or paid runner.

[![CI](https://github.com/tstapler/bazel-cache-proxy/actions/workflows/ci.yml/badge.svg)](https://github.com/tstapler/bazel-cache-proxy/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue)](#license)

> Status: pre-1.0. The GitHub Actions backend is exercised by a real two-job run on every
> relevant PR ([proof workflow](.github/workflows/gha-cache-proof.yml)), but it relies on an
> undocumented GitHub protocol (see [Limitations](#limitations)).

## How it works

Inside a job the proxy serves Bazel from a local disk cache on loopback. At startup it restores
the newest *manifest* from the GitHub Actions cache and unpacks the *packs* it lists; on
shutdown (or `POST /admin/flush`) it uploads only the blobs written during this job as new
pack(s) plus a new manifest (or, every `max_packs` packs, a fresh copy of the whole cache). GitHub cache entries are immutable and the service allows
[200 uploads per minute per repository](https://docs.github.com/en/actions/reference/workflows-and-actions/dependency-caching),
so one entry per Bazel blob does not scale; a few packs per job do.
Design rationale: [docs/explanation/design.md](docs/explanation/design.md).

Other backends: local disk, S3, GCS, SQLite, and a layered L1/L2 combination.

## Install

No release has been published yet. Until then, build from source:

```sh
cargo install --git https://github.com/tstapler/bazel-cache-proxy --locked bazel-cache-proxy
```

From the first release on, prebuilt Linux (static musl) and macOS binaries are on the
[releases page](https://github.com/tstapler/bazel-cache-proxy/releases), with a shell installer:

```sh
curl --proto '=https' --tlsv1.2 -LsSf https://github.com/tstapler/bazel-cache-proxy/releases/latest/download/bazel-cache-proxy-installer.sh | sh
```

or `brew install tstapler/tap/bazel-cache-proxy`. How releases are cut: [RELEASE.md](RELEASE.md).

## Quickstart (GitHub Actions)

`run:` steps do not receive the cache credentials, so export them with a small action first.

```yaml
steps:
  - uses: actions/checkout@v5
  - uses: crazy-max/ghaction-github-runtime@v3   # pin to a SHA in real use
  - name: Start cache proxy
    run: |
      # download a release binary (or cargo install --git ... --locked) and write the config
      cat > proxy.toml <<'TOML'
      [backend]
      type = "gha"
      prefix = "bazel-linux-ci"   # distinct per workflow/job; only [A-Za-z0-9._-]
      TOML
      ./bazel-cache-proxy serve --config proxy.toml > proxy.log 2>&1 &
      # restore runs before the listener binds, so allow time for a large cache
      for _ in $(seq 300); do curl -fsS localhost:9090/healthz && break; sleep 0.2; done
  - run: bazel build --remote_cache=http://127.0.0.1:9090/cache //...
  - name: Publish cache
    if: always()
    continue-on-error: true
    timeout-minutes: 10
    run: |
      curl -fsS --max-time 540 -X POST localhost:9090/admin/flush
      curl -fsS localhost:9090/admin/stats | tee -a "$GITHUB_STEP_SUMMARY"
```

The flush response says what was uploaded; `skipped_reason` explains a no-op (nothing new, uploads
disabled, or an earlier restore error that makes publishing unsafe, which also logs a warning).
Equivalent `.bazelrc` line: `build:ci --remote_cache=http://127.0.0.1:9090/cache`.
Set `BAZEL_CACHE_PROXY_UPLOAD=false` (or `upload = false`) on pull requests that should read
the cache but not write it. More: [docs/how-to/use-in-github-actions.md](docs/how-to/use-in-github-actions.md).

## Observability

`GET /metrics` (Prometheus): `bazel_cache_lookups_total{op,kind,result}`,
`bazel_cache_put_total{kind}`, `bazel_cache_put_bytes_total{kind}`. `POST /admin/flush` returns
a JSON report (packs, blobs, bytes uploaded, compacted or not, `partial`/`warnings`). Startup logs
how many packs and blobs were restored. `GET /admin/stats` and a `bazel-cache-proxy stats: {json}` log
line at shutdown give hit rates, bytes and flush/restore timings; see [docs/reference/stats.md](docs/reference/stats.md).

## Security defaults

Loopback bind only (`127.0.0.1:9090` HTTP, `:9091` gRPC), no authentication. That includes `/admin/flush` and `/admin/stats`: keep `http_addr` on loopback. The runtime token
and signed storage URLs are never logged. See [SECURITY.md](SECURITY.md).

## Limitations

- The GitHub cache upload/download protocol is not a documented public API
  ([toolkit source](https://github.com/actions/toolkit/tree/main/packages/cache) is the
  reference); it can change.
- Repository budget is 10 GB by default and shared with every other cache; entries unused for
  7 days are evicted. Packs are built into and restored through scratch files under
  `<root>/.pack-tmp` (default cap 200 MiB uncompressed per pack).
- Cache scoping follows GitHub's rules: pull-request runs write to their own merge-ref scope
  and read the base branch's.
- **Last writer wins per prefix.** Two jobs that start from the same manifest each publish a
  manifest listing the old packs plus their own; the newer manifest hides the other's new
  packs (they become garbage until evicted). Give concurrent jobs (matrix legs) distinct
  `prefix` values, or let only one of them upload.
- Memory and disk: packs are streamed (tar, zstd, 32 MiB upload blocks, four in flight), so memory
  does not grow with `max_pack_bytes` or `max_blob_bytes`, but the default zstd window (`compression_window_log = 27`) costs about 128 MiB per decoder (up to four at once on restore) and at least that per compressor; set `compression_window_log = 0` on a small runner. Peak scratch disk under `<root>/.pack-tmp`: one pack being built on flush (plus the store
  itself), and on restore up to four downloaded packs, at most about 1 GiB of compressed pack
  size in flight (one pack is always allowed, so a 2 GiB blob alone can use a few GiB). With
  `max_blob_bytes` near 2 GiB on a ~14 GB runner, budget the store plus roughly 2 to 3 packs. A blob larger than `max_pack_bytes`
  becomes its own pack.
- Pack keys end in `-f<flush>-<index>`. A repo-side cache pruner that groups keys by stripping the
  trailing number sees one family per flush and keeping "the newest N per family" deletes the rest
  of the flush, so the manifest lists packs that are gone (observed in `tstapler/stapler-squad`,
  fixed in tstapler/stapler-squad#2172). Exempt `-pack-`/`-manifest-` keys from such rules.
- Each compaction (every `max_packs` packs) leaves the old packs and manifests in the
  repository budget until GitHub evicts them.
- `--remote_cache_compression` is accepted but has no effect over HTTP (Bazel sends uncompressed
  blobs; CI runs the smoke test with it and `--remote_download_toplevel`).
- `max_local_bytes` (default 4 GiB) bounds the local cache once builds write to it; a restored
  chain larger than that is not trimmed until the first write.
- With `eviction_policy = "lru"` AC and CAS entries are evicted independently, so an AC entry can
  outlive blobs it references; the default `"value"` evicts an action result with the outputs only it
  names, lowest rebuild cost per byte first (`docs/reference/configuration.md`).
  With `--remote_download_toplevel` set `--experimental_remote_cache_eviction_retries=5` so Bazel
  recovers instead of failing.
- Blobs larger than `max_pack_bytes` (default 200 MiB) are never persisted.

## Tests

| Layer | What | Where |
|---|---|---|
| Unit and component | Packs, manifests, transport (mocked service), disk accounting | `cargo test --workspace` (CI: Test) |
| Bazel smoke | Two builds against a disk backend, flags a CI `.bazelrc` sets | `scripts/bazel-smoke.sh` (CI: Bazel smoke) |
| Real GitHub cache | Cold then warm on fresh runners; 300 MiB and 1 GiB blobs | `gha-cache-proof.yml`, `gha-large-blob-proof.yml`, `e2e-bazel.yml` (`real Actions cache`) |
| End-to-end scenarios | Real Bazel 9.3.1 + the proxy + a fake cache service with fault injection (gaps: docs/how-to/run-e2e-scenarios.md): cold/warm, degraded restore, flush failures, concurrent writers, the repo's cache pruner, shutdown flush, read-only PR runs, eviction | `scripts/e2e/`, `e2e-bazel.yml`; [how to run](docs/how-to/run-e2e-scenarios.md) |

## Documentation

- [Run the end-to-end scenarios](docs/how-to/run-e2e-scenarios.md)
- [Use it in GitHub Actions](docs/how-to/use-in-github-actions.md)
- [Configuration reference](docs/reference/configuration.md)
- [Design and prior art](docs/explanation/design.md)

## License

Dual-licensed under [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.
See [CONTRIBUTING.md](CONTRIBUTING.md) to contribute.
