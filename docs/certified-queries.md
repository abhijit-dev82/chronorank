# Certified queries

Use the PostgreSQL registry with a managed ownership epoch when callers need an exact score or a leaderboard they can revisit. The gateway accepts HTTP requests. Each gRPC call identifies the logical scope, ownership epoch, immutable data revision, group and UTC interval. A point query calls its key's owner. A leaderboard calls every distinct owner and merges one validated contribution per owner. [Partition ownership and replica failover diagram](ha-query.svg)

## Publishing a revision

Start the shared gateway, stage the manifest, and run the archiver and registered workers against its fixed source topic. Activate the epoch after the workers reach the cutover offsets. A trusted source coordinator can then register a publication using the write credentials in `CHRONORANK_REGISTRY_DSN`. The coordinator must know all Kafka partitions' exclusive offsets, the archived history floor, and the event-time watermark through which that source considers its input complete. Kafka end offsets and the worker's clock alone cannot establish the watermark.

For example, a coordinator could supply the following document for a two-partition source. Supply actual UTC times and offsets when publishing. Set expiry later than both the publication end and the current time.

```json
{
  "scope":"fabric","epoch":3,"topic":"flow-samples","metric_id":"json:bytes",
  "offsets":{"0":8172,"1":6241},
  "start":"2026-12-06T08:00:00Z","end":"2026-12-06T12:00:00Z",
  "watermark":"2026-12-06T12:00:00Z","expires":"2026-12-06T13:00:00Z"
}
```

From `services/`, register the document and give clients the resulting token. Applications can call `readcut.Publish` directly. Registering the same certificate returns the same token. The token binds the scope, epoch, topic, score projection, exact offsets, interval, watermark and expiry. A later correction at the same minute produces a new revision. Keep the archive append-only and retain all certified rows throughout the token lifetime. The supplied archiver commits rows and its contiguous partition cursor together.

```sh
revision=$(go run ./cmd/rankcut < publication.json)
curl -G http://localhost:8090/v2/top --data-urlencode scope=fabric \
  --data-urlencode revision="$revision" --data-urlencode group=tenant-11 \
  --data-urlencode window=15m --data-urlencode k=10
curl -G http://localhost:8090/v2/point --data-urlencode scope=fabric \
  --data-urlencode revision="$revision" --data-urlencode group=tenant-11 \
  --data-urlencode window=15m --data-urlencode key=flow-17
```

Both endpoints accept an optional minute-aligned RFC3339 `end`, defaulting to the certificate's exclusive end. An omitted `group` selects the all-groups rollup. Each successful response includes `revision`, `ownership_epoch`, `complete`, `watermark`, `start`, `as_of` and sorted `entries` with metadata. Point responses also include `found`. A covered empty interval has an empty board. A covered absent key has `found:false`. An observed zero has `found:true` and a score of zero. Exact lookup also returns observed keys below the Top-K cutoff.

| HTTP | Meaning |
| --- | --- |
| 400 | Malformed query parameters. |
| 404 | Unknown revision for this scope. |
| 409 | The watermark or source cut cannot cover the query, the epoch has changed, or a legacy query targeted a managed scope. |
| 410 | The revision expired or the interval predates retained history. |
| 429 | The gateway already admitted 32 concurrent requests. |
| 502 | A worker returned invalid data, an incompatible projection or the wrong owner. |
| 503 | A required shard or the writable registry is unavailable, or ownership/membership changed during the read. |
| 504 | The query deadline expired. |

## Replica selection and bounds

The gateway caches up to 256 route plans for 250 ms. A read uses one active epoch and accepts only live, ready instances registered for that epoch. Direct point lookup can succeed while an unrelated shard is unavailable. A missing owner fails the whole leaderboard. The gateway rereads the writable primary before returning results, including on a cache hit. A registry outage therefore fails closed. Cached routes never authorize returning partial data.

Each gateway allows eight active worker calls across callers. Waiting calls receive slots in FIFO order; a strict query can issue up to two calls concurrently. Per-owner attempts share the HTTP deadline and are capped at two. An unavailable, lagging or replaced replica can be retried only at the same revision. If a previously accepted instance is withdrawn just before validation, the gateway uses the spare attempt for that owner and validates again. Results from other owners stay pinned. A concurrent epoch or membership change invalidates the read. A committed ownership cutover requires a publication for the new epoch.

## Cold and warm worker reads

Each managed worker caches two immutable minute views. On a cache miss it reads the certificate, checks its manifest and projection, and replays the exact archived offset vector from a repeatable-read transaction. Kafka and the live ranker can advance during the replay. The worker checks physical key placement and verifies the archive reached all requested offsets before certifying the view. Each worker admits one concurrent rebuild with up to eight cold callers including the builder. Cached readers continue independently. Use a gateway deadline long enough for the largest intended cold rebuild. A timed-out cold query can be retried at the same token. A coordinator can warm replicas before handing the token to clients.

A cold read can scan the full retained interval in the shared topic and materialize all owned keys and groups. Two retained publications increase worker memory, and concurrent readers can briefly retain older generations. Warm point lookups access the requested key in minute buckets. Configured minute boards use their precomputed Top-K, and other minute-aligned intervals fold immutable scores. The rolling gateway benchmark measures hot publications and separately exercises PostgreSQL archive recovery in `TestPostgresPinnedArchiveAcrossReplacement`.

[Gateway benchmark](gateway-benchmark.md) · [Worker protocol](../services/api/worker/v1/worker.proto)
