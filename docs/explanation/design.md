# Design and prior art

## Why packs, not one entry per blob

Facts from GitHub's [caching docs](https://docs.github.com/en/actions/reference/workflows-and-actions/dependency-caching):
entries are immutable per key; 10 GB per repository by default; least-recently-accessed
eviction when over the limit ("cache thrashing" is called out); 200 uploads and 1500 downloads
per minute per repository; entries unused for 7 days are removed.

A Bazel build issues hundreds to thousands of blob writes. One entry per blob would exhaust the
upload limit in seconds (the first design in this repo did exactly that, throttled to 200/min),
and each lookup would cost a Twirp round-trip. Packs make a job cost a handful of entries.

## Manifest chain

Restore: look up the newest `<prefix>-manifest-*` (restore-key prefix match returns the most
recently created), download the packs it lists, unpack into the disk cache. Flush: upload
new blobs as new packs, then the new manifest (last, so it never points at a missing pack).
Past `max_packs` the whole local cache is republished. A pack the service evicted is dropped from
the chain on restore and the next flush publishes a manifest without it, keeping surviving packs.
Before publishing, a flush merges in packs from a newer manifest written by a concurrent run
(verified to exist), and every pack it uploads must be served back before the manifest names it.
Action results are only persisted together with outputs that will be persisted.
Unpacking accepts only `ac/<64 hex>` and `cas/<64 hex>` regular files and verifies CAS content
against its name.

## Prior art

- [bazel-contrib/setup-bazel](https://github.com/bazel-contrib/setup-bazel): caches Bazel's
  disk/repository caches as whole `actions/cache` archives; no remote cache protocol.
- [tsawada/bazel-github-actions-cache](https://github.com/tsawada/bazel-github-actions-cache):
  HTTP cache on the legacy API (README lists compression and gRPC as TODO).
- [Silic0nS0ldier/bazel-github-actions-cache-v2](https://github.com/Silic0nS0ldier/bazel-github-actions-cache-v2):
  loopback HTTP cache on cache v2 with an optional packs mode; same conclusion about entry rates.
- [buchgr/bazel-remote](https://github.com/buchgr/bazel-remote): self-hosted, S3/GCS proxy
  backends, no GitHub backend.

## Why not just `actions/cache` on a disk cache

That is simpler and needs no proxy. The proxy adds: Bazel serving only what a build asks for,
incremental publish (new blobs only, instead of re-archiving the whole disk cache), and
hit/miss counters. It costs one more process per job and an undocumented-protocol dependency.

## Large entries: streaming and block upload

A single multi-gigabyte `Put Blob` has no retry granularity and, without an `x-ms-version`
header, falls under the oldest service limits, so large entries follow `actions/toolkit`
(`uploadCacheArchiveSDK` in `packages/cache/src/internal/uploadUtils.ts`: the Azure SDK's
`uploadFile` with 32 MiB blocks, concurrency 4, 128 MiB single-shot threshold; defaults in
`options.ts`). Entries over 32 MiB are uploaded as `Put Block` calls (fixed-width base64 ids,
four in flight) followed by one `Put Block List`. Every storage request retries 5xx, 429, 408
and transport errors with exponential backoff; a failed block is re-sent alone. Timeouts are
per request and scale with size (30 s plus bytes at 256 KiB/s); the client has no whole-request
timeout, only connect and read-stall timeouts, because a 1 GB transfer outlasts any fixed value.

Memory stays flat: a pack is built by streaming each blob through tar and zstd into a scratch
file, uploaded from that file block by block, and restored by streaming the download to a scratch
file that is unpacked entry by entry (CAS digests are verified while copying). The scratch
directory `<root>/.pack-tmp` is emptied on startup. This is why `max_blob_bytes` may go up to
2 GiB; the remaining cost is scratch disk, not RAM, apart from the zstd window (default 2^27: about 128 MiB per decoder, at least that per compressor).

Bounds and failure handling:

- The client has no whole-request timeout and `read_timeout` applies to the download client only:
  it also bounds the wait for response headers, which for an upload includes sending the body.
- One entry's upload has a 30 minute deadline across blocks and retries; a 403 logs that the
  signed URL may have expired. Cancelling the flush cancels the upload at its next await; a pack
  build already running in `spawn_blocking` cannot be cancelled, so `main` ends the runtime with
  a 5 s `shutdown_timeout`.
- Packs are written with a zstd checksum, and entries are staged and made visible only after the
  whole stream verified. An AC entry must decode as an `ActionResult` (the persist side drops
  ones that do not), and entries above 64 MiB (AC) or 2 GiB (CAS) are rejected.
- Only a corrupt archive drops a pack from the chain. A local I/O error while unpacking (disk
  full, permissions) keeps the pack listed and blocks publishing for that run.
- A retried `CreateCacheEntry` whose first reply was lost answers "exists" for an entry that was
  never finalized; the save is repeated under `key-a1`, `key-a2` before failing the flush.
- A 404 or 410 on the signed download URL counts as a missing pack (dropped from the chain),
  not as a transient error.
- Restore downloads run in spawned tasks (up to four, and at most about 1 GiB of compressed pack
  size in flight) while earlier packs unpack, applied in manifest order. Measured with a fake
  transport that delays each fetch by 400 ms, 8 packs of 24 MiB, release build: 985 ms before,
  916 ms after; the gain is small because unpack, not the network, dominates that setup.

The `gha-cache-proof` workflow's `large-blob` job runs 300 MiB and 1 GiB incompressible blobs
through the real service (cold, then warm on a fresh runner with a sha256 check).
