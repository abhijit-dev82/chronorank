# Recovering a certified worker read

A managed worker keeps two immutable query views and one mutable ranker for advancing between compatible publications. A cache hit uses the pinned immutable view. For a new pin the worker looks up the producer certificate, checks the scope, active worker manifest and metric, and tries these sources in order.

| Source | Work to reconstruct the target |
| --- | --- |
| Compatible in-process ranker | Apply newly included Kafka offsets. When event time advances, also read previously archived observations in the newly covered time interval. |
| Compatible checkpoint in PostgreSQL | Restore the exact millisecond index, minute aggregates and labels, then perform the same delta replay. |
| Original sample archive | Rebuild both indexes from the full certified interval and exclusive offset vector. |

Both replay queries use the same PostgreSQL repeatable-read transaction as the archive cursor check. Each contributing record belongs to exactly one of two sets. It either has a newly included offset, or it was already below the old cut and its event time has just entered the window. This handles late corrections and observations archived early. Physical key placement is validated across every partition. The result must still cover the requested interval and its certificate must still be live.

An anchor binds the complete ordered partition-owner map, scope, epoch, shard, topic, projection, retention, configured windows, MaxK and format. Its source cut must be at or before the target in event time and in **every** partition offset. The retained coverage floors must agree after expiration. The loader verifies the certificate digest, checksummed checkpoint and embedded position, published end and watermark. An older pin can use an older compatible checkpoint or full replay.

Apply the example worker's archive schema with `flowrank -mode init` when upgrading. Workers with write access to `flow_rank_checkpoints` share recovery state through the archive database. A worker attempts to save a checkpoint after full replay, then at a five-minute advance, 4,096 additional source offsets, or expiry of the previous save position. Two anchors of up to 32 MiB each are retained per layout. Successful saves prune expired anchors. Missing, unavailable, oversized, corrupt and incompatible checkpoints fall back to the sample archive. A missing certificate, an archive cursor behind the required cut, or a replay error produces an explicit failure. Keep the source archive append-only through certificate expiry.

One builder runs per worker. Up to eight concurrent cold callers, including that builder, can be admitted. Callers requesting the same revision share a build and its outcome. A waiting caller can cancel independently. If the building caller cancels, peers can retry that pin. Hot reads and the live Kafka consumer proceed independently. Memory also includes the retained sample index, any views held by active requests, and temporary checkpoint encoding/decoding allocations. The 32 MiB cap applies to each **serialized** artifact.

## PostgreSQL worker benchmark

Apple M4 Pro, 48 GiB RAM, macOS arm64, Go 1.26.0, GOMAXPROCS=4, PostgreSQL 17.6 on a local Unix socket. Results below are from the worker's TopK RPC handler and include SQL certificate lookup on a miss, materialization and constructing a complete Top-10 response. Network transport, Kafka and gateway time are outside this measurement.

The single-partition fixture uses 512 keys, 32 groups, a 5-minute ranking and a global rollup. Four observations per event-time second produce 3,600 or 14,400 rows. Each measured pin adds eight late records at the same end. A separate writer continuously commits one PostgreSQL archive record per transaction beyond the measured cuts. A second reader queries the cached pin during the adjacent rebuild. Each cell covers 100 requests with nearest-rank percentiles. The baseline uses the same worker and millisecond precision, with full replay on each cache miss. Replacement creates a worker with empty process-local state and an existing database connection pool. The evicted case builds two later cuts before requesting the older one again.

| History | Path | Request | p50 ms | p95 ms | p99 ms | Sample rows | Checkpoint bytes |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: |
| 15m | Full replay | Adjacent | 7.08 | 7.86 | 7.92 | 3,608 | 0 |
| 15m | Checkpoint | Adjacent | 0.32 | 0.53 | 0.58 | 8 | 0 |
| 15m | Full replay | Evicted | 6.71 | 7.59 | 7.84 | 3,608 | 0 |
| 15m | Checkpoint | Evicted | 3.63 | 3.83 | 4.06 | 8 | 168,336 |
| 15m | Full replay | Replacement | 6.82 | 7.73 | 8.00 | 3,608 | 0 |
| 15m | Checkpoint | Replacement | 3.39 | 3.68 | 3.74 | 8 | 168,336 |
| 60m | Full replay | Adjacent | 24.41 | 26.07 | 26.32 | 14,408 | 0 |
| 60m | Checkpoint | Adjacent | 0.35 | 0.51 | 0.64 | 8 | 0 |
| 60m | Full replay | Evicted | 23.60 | 25.53 | 25.76 | 14,408 | 0 |
| 60m | Checkpoint | Evicted | 11.36 | 11.89 | 12.09 | 8 | 670,105 |
| 60m | Full replay | Replacement | 24.61 | 26.28 | 27.41 | 14,408 | 0 |
| 60m | Checkpoint | Replacement | 11.33 | 11.92 | 11.96 | 8 | 670,105 |

| History | Path | Cached p99 µs | Peak Go heap MiB¹ | Peak worker RSS MiB | Committed archive writes/s |
| --- | --- | ---: | ---: | ---: | ---: |
| 15m | Full replay | 50.50 | 7.8 | 28.9 | 5,718 |
| 15m | Checkpoint | 15.33 | 6.3 | 27.6 | 5,556 |
| 60m | Full replay | 37.75 | 25.5 | 47.9 | 5,672 |
| 60m | Checkpoint | 11.42 | 19.0 | 41.4 | 5,872 |

¹ HeapAlloc sampled every 5 ms. RSS is the process maximum reported by macOS time. Both exclude PostgreSQL memory. The hot path had 100–2,439 samples per run. PostgreSQL used the sample primary key for the eight-row offset tail at both history sizes. EXPLAIN ANALYZE recorded five shared-buffer hits at 15m and four at 60m in checkpoint mode. Increasing history by 4× increased checkpoint bytes by about 4×. At 60m the median replacement dropped from 24.61 ms to 11.33 ms. Tail latency varied between runs. In an earlier 60m run replacement p99 reached 26 ms. Profile representative shard sizes and database latency before setting a production deadline.

## Reproduce

From `examples/flowrank` with a writable test PostgreSQL database, run each configuration in its own process. On Linux, use GNU time's `-v` for maximum RSS. The opt-in measurement creates and cleans up its archive topic and certificates.

```sh
export FLOWRANK_TEST_DSN='postgres://flowrank:flowrank@localhost/flowrank?sslmode=disable'
go test -c -o /tmp/chronorank-worker.test ./cmd/flowrank
for history in 15 60; do
  for mode in full checkpoint; do
    GOMAXPROCS=4 FLOWRANK_HISTORY_MIN=$history FLOWRANK_COLD_BENCH=$mode \
      /usr/bin/time -l /tmp/chronorank-worker.test -test.v -test.run '^TestMeasureCertifiedWorker$'
  done
done
```
