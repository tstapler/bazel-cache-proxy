# Cache statistics

The proxy counts client-facing traffic and prints the totals in one log line at shutdown. The same
numbers are served live at `GET /admin/stats` (HTTP listener). Both carry the same JSON object,
so a CI job can report the hit rate without scraping `/metrics`.

```
bazel-cache-proxy stats: {"schema":1,"ac_get":{"hit":41,"miss":3,"hit_rate":0.93},...}
```

Grep for the prefix `bazel-cache-proxy stats:` in the proxy log and parse the rest as JSON, or
`curl -fsS localhost:9090/admin/stats`. The line is logged after the shutdown flush attempt,
including when the flush fails or times out.

## Fields

`schema` is `1`; fields are only ever added within a schema version. Counters cover the whole
process lifetime and both protocols (HTTP and gRPC).

| Field | Meaning |
|---|---|
| `ac_get`, `cas_get` | `{hit, miss, hit_rate}` for reads: HTTP `GET`, gRPC `GetActionResult`, `BatchReadBlobs`, ByteStream `Read`. `hit_rate` is `null` before the first lookup. **`ac_get.hit_rate` is the number to watch**: Bazel asks the action cache first, so it is the build's cache hit rate. |
| `ac_contains`, `cas_contains` | Same shape for existence checks: HTTP `HEAD`, gRPC `FindMissingBlobs`. A hit means "already stored", so a high rate here means uploads were skipped, not that the build was fast. |
| `ac_puts`, `cas_puts` | Successful writes. |
| `bytes_stored` | Logical bytes of successful writes. |
| `bytes_served` | Bytes actually read out of the backend by clients. |
| `errors` | Backend errors (not misses). |
| `flushes`, `flush_failures`, `flush_ms` | Number of flush calls (`POST /admin/flush` and the shutdown flush), failed ones, and total time. |
| `flush_packs_uploaded`, `flush_blobs_uploaded`, `flush_bytes_uploaded` | Sum of the `FlushReport` fields over successful flushes. |
| `flush_partial` | Flushes that published only part of what was pending (`partial` in the flush report); they are not counted in `flush_failures`. |
| `dangling_ac_dropped` | Action results withheld (once per entry version, not deleted) because an output blob is not in the local store; a lookup that would have been an action-cache hit followed by a CAS 404. A large number after a degraded restore means the restored packs did not hold the outputs. |
| `blobs_quarantined` | Blobs taken out of publishing after repeated permanent upload failures of their own pack. |
| `compactions` | Flushes that rewrote the whole cache instead of appending packs (the "merged" case). |
| `restore_ms`, `restore_packs`, `restore_blobs`, `restore_bytes` | The GHA backend's startup restore: time, packs applied, blobs unpacked, pack bytes. All zero on a cold start or a non-GHA backend. |
| `restore_packs_dropped` | Packs discarded during restore because they held invalid entries; the next flush republishes. |
| `restore_degraded` | `1` if the restore had to discard or rebuild anything. |

A restore that fails outright serves a cold cache and is reported by a warning in the log, not
by these counters.

`/admin/*` endpoints are unauthenticated; leave `http_addr` bound to loopback.
