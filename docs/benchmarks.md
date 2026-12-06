# Minute ranking benchmarks

See the [publication, historical query, checkpoint and statistics benchmarks](ranking-benchmarks.md) for the minute engine and managed service.

With 960,000 distinct tenant-flow pairs over four hours, attaching 94 bytes of fixed JSON metadata per flow raised the minute ranker’s live heap from **171 to 353 MiB**. A published 15-minute board took about **112 ns** to look up and traverse in either case. Producing its 60-row JSON response took **21 µs** without metadata and **66 µs** with metadata. [Four-hour workload and results](#four-hours-and-1000-tenants)

## High-cardinality 5-minute and 15-minute reads

One group received 90,000 synthetic events in 30 minutes, cycling through 60,000 distinct keys. Contributions used 64–1,500 original bytes multiplied by a sampling rate of 1,000. Both readers returned identical ordered Top-100 entries. The windows ended at 09:07 UTC so the 15-minute query crossed a UTC quarter-hour boundary. The original engine merged timestamped data at query time; the minute engine published each window before the read. [Matched reader benchmark](../pkg/chronorank/minute_bench_test.go)

| Trailing interval | Distinct keys in interval | Original `Engine.Rolling` | Original allocations | `MinuteRanker.View().Top` | Minute allocations |
| --- | ---: | ---: | ---: | ---: | ---: |
| 5m | 15,000 | 948 µs | 139/op | 37.9 ns | 0/op |
| 15m | 45,000 | 2.36 ms | 274/op | 38.0 ns | 0/op |

Each result is the median of three 300 ms benchmark means. Each iteration loads the current view, looks up a board, and accumulates the length of each key and its score. Setup and publication are outside the read timer. The original engine also caches UTC-aligned quarter-hour boards. The minute engine extends that constant-time lookup to configured windows ending at every published minute.

## Four hours and 1,000 tenants

The probe sends **407,812 sFlow-like samples per 15 minutes across 1,000 tenants**, round-robin, for **6,524,992 samples per four hours**. Each contribution has an estimated byte count and a 16-byte directional IPv4 flow key. A single `MinuteRanker[int64]` publishes 5m, 15m, 1h and 4h SUM boards for each tenant every UTC minute, capped at 100 winners. The probe measures per-tenant boards in one process. An all-tenant board, additional replicas, network calls and ingestion services are outside these measurements. [Probe source](../cmd/benchmarks/minute/main.go)

The recurring workload reuses four keys per tenant throughout the run. The short-lived workload introduces four new keys per tenant per minute. In each metadata run, **every sample** supplies a fixed, flow-specific object like `{"dst_port":443,"exporter":"leaf-0042","ingress":"if-0007","region":"dc-02","transport":"tcp"}`. Each object occupies 94 encoded bytes. The generator parses it once per distinct flow and reuses the immutable value.

### Memory and publication

| Four-hour profile | Distinct tenant-flow pairs | Metadata per flow | Live heap after GC | Peak process RSS | WriteBatch / simulated minute | Publish / simulated minute |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Recurring | 4,000 | None | 74.72 MiB | 131.44 MiB | 1.10 ms | 2.17 ms |
| Recurring | 4,000 | 94 B | 75.52 MiB | 131.47 MiB | 1.77 ms | 2.55 ms |
| Short-lived | 960,000 | None | 170.82 MiB | 370.28 MiB | 1.11 ms | 88.29 ms |
| Short-lived | 960,000 | 94 B | 352.63 MiB | 705.88 MiB | 2.58 ms | 107.47 ms |

In the short-lived workload, metadata added **181.81 MiB of live heap**, about **199 bytes per retained flow** including indexing and allocator overhead. In the recurring workload it added **0.80 MiB**. Peak RSS varied more across processes. For short-lived flows it ranged from 326.52–371.33 MiB without metadata and 684.83–706.41 MiB with metadata.

### Query latency

| Profile | Window | Winners per tenant | Published read, no metadata | Published read, metadata | JSON response, no metadata | JSON response, metadata | Response bytes, no metadata → metadata |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Recurring | 5m | 4 | 19.85 ns | 19.38 ns | 1.53 µs | 4.05 µs | 309 → 733 |
| Recurring | 15m | 4 | 20.10 ns | 20.02 ns | 1.51 µs | 4.08 µs | 309 → 733 |
| Short-lived | 5m | 20 | 53.00 ns | 52.50 ns | 6.74 µs | 20.23 µs | 1,249 → 3,369 |
| Short-lived | 15m | 60 | 112.01 ns | 112.15 ns | 21.05 µs | 65.63 µs | 3,609 → 9,969 |

A **published read** loads the current view, looks up one tenant and window, and visits each winner’s key and score. All entries already carry their immutable metadata. A **JSON response** also copies the entries, renders the binary keys as hex, and encodes the worker board with its metric ID, UTC publication time and each winner’s metadata. Payload copying and serialization account for the larger difference in this second measurement. These are single-reader means over repeated requests to published boards. End-to-end HTTP/gRPC latency and tail percentiles require a service-level load test.

### Measurement conditions

Runs used an Apple M4 Pro, Go 1.24.4 on darwin/arm64, `GOMAXPROCS=2`, `GOGC=100`, and a 1 GiB Go soft memory limit. Each fresh process filled 240 simulated minutes, then ingested and published 30 more minutes (815,624 samples) to exercise eviction. Peak RSS covers ingestion and publication, including fixture generation. Post-GC heap is sampled after releasing the input batch and its flow references. The write and publish timings exclude fixture generation.

Each table entry is the median across **three fresh processes per configuration**, run serially with the order reversed on the second repetition. Each process timed two million published reads and 10,000 JSON responses per window across all tenants. An independent full sort checked scores, tie order and metadata for three tenants at every configured width. All 12 runs passed, and the score checksums matched across each metadata pair. [Individual measurements](benchmark-metadata-4h.csv)

## Reproduce

Build the probe once, then run each of the four configurations as a separate process. For three replicates, repeat the four commands, reversing the order on the second pass.

```sh
go build -o /tmp/chronorank-minute ./cmd/benchmarks/minute
export TZ=UTC GOGC=100 GOMEMLIMIT=1GiB
/tmp/chronorank-minute
/tmp/chronorank-minute -metadata
/tmp/chronorank-minute -churn
/tmp/chronorank-minute -churn -metadata
```

The separate single-group Top-100 microbenchmark runs with the following command.

```sh
go test -run '^$' -bench '^BenchmarkMinuteHotWindows$' -benchmem -benchtime=300ms -count=3 ./pkg/chronorank
```
