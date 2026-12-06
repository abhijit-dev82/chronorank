# Publication, exact queries and recovery

Runs on an Apple M4 Pro, macOS/arm64. The library benchmarks used Go 1.24.4. The timings measure synthetic input on this host. Replay, metadata decoding and network calls are included only where stated.

## Write acknowledgments at rollover (#1)

Both builds used the same publication harness. The baseline was commit `1400081`. Each row is the median of three fresh processes, alternating build order, with `GOMAXPROCS=4`. Each process prefills 15 minutes, feeds 8,192 contributions per minute in uncontended batches of 128, and measures 80 rollovers. At each rollover eight writers race publication, issuing four batches of 16. The acknowledgment percentiles cover those 2,560 batches per process. Publication p99 is based on 80 samples. The hot profile uses one group, the groups profile stripes keys across 128 groups, churn replaces every prefill key each minute, and late sends the concurrent batches two minutes behind the prefill minute.

| Profile | Build | Ack p50 (µs) | Ack p99 (µs) | Ack p99.9 (µs) | Publish p50 (ms) | Publish p99 (ms) |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| hot | before | 0.58 | 2419.4 | 2517.1 | 2.20 | 2.52 |
| hot | after | 1.00 | 37.6 | 81.8 | 2.35 | 2.87 |
| groups | before | 0.75 | 3877.7 | 4137.7 | 3.45 | 4.13 |
| groups | after | 1.21 | 56.3 | 103.8 | 3.55 | 4.08 |
| churn | before | 0.62 | 4473.5 | 4851.1 | 3.98 | 4.86 |
| churn | after | 0.96 | 36.3 | 52.5 | 4.36 | 5.18 |
| late | before | 2.67 | 2482.3 | 2570.2 | 2.21 | 2.52 |
| late | after | 0.96 | 56.5 | 85.5 | 2.57 | 3.27 |

The mixed rate counts the 512 concurrent events per round divided by elapsed time through completion of both writes and publication. Steady writes cover only the prefill batches. The read loads the published five-minute board and visits its first row. Allocation counts are process-wide deltas for a measured round and include the harness.

| Profile | Build | Mixed events/s | Steady ns/event | Read ns/op | Bytes/round | Allocs/round |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| hot | before | 225,107 | 57.1 | 6.5 | 25,075 | 48 |
| hot | after | 214,708 | 67.0 | 6.3 | 26,162 | 56 |
| groups | before | 145,579 | 64.8 | 6.8 | 758,645 | 560 |
| groups | after | 143,506 | 83.9 | 7.0 | 759,757 | 567 |
| churn | before | 126,231 | 59.6 | 6.4 | 75,028 | 53 |
| churn | after | 116,707 | 70.6 | 6.4 | 75,855 | 59 |
| late | before | 220,628 | 59.0 | 6.5 | 11,725 | 34 |
| late | after | 196,065 | 69.0 | 6.1 | 457,794 | 90 |

Moving heap selection and corrected-group copying off the write lock reduces p99 acknowledgments in all four profiles. Correcting a large, already published group increases allocation substantially because the previous immutable minute still belongs to pinned readers. Cached reads remain about 6–8 ns in this fixture. To reproduce, run `GOMAXPROCS=4 go run ./cmd/benchmarks/publication -profile hot` with each profile. To time the baseline, copy the same harness into a checkout of `1400081` before building.

## Historical ranges and below-cutoff keys (#2, #3, #4)

One group receives the same 512 keys each minute, with 60 minutes retained and K=10. Each mixed operation ingests a minute, publishes, reads a five-minute board 64 times, and requests one 37-minute board. Medians of three 200 ms runs, four logical Go processors.

| Configured widths | 37-minute read | Bytes / allocs per read | Mixed events/s | Bytes / allocs per mixed operation |
| --- | ---: | ---: | ---: | ---: |
| 5m, 15m | 343 µs | 27,768 / 5 | 1,012,016 | 87,320 / 40 |
| All 60 widths | 13.1 ns | 0 / 0 | 151,377 | 163,552 / 229 |

At this query frequency the two-width configuration ingested 6.7 times as many events per second. Caching a width accelerates reads ending at the publication boundary. Queries for a different historical end still fold the relevant retained minutes.

A separate K=1 point benchmark read a key below the cutoff across 15 occupied minutes. Median lookup cost was 339 ns with 16 keys per minute, 347 ns with 1,024 and 331 ns with 65,536. All three used zero allocations. The lookup performs one group/key lookup per occupied minute in the interval. Revision, coverage and data are read from one pinned view.

```sh
GOMAXPROCS=4 go test ./pkg/chronorank -run '^$' -bench 'BenchmarkMinute(RangeStrategies|PointCardinality)' -benchmem -benchtime=200ms -count=3
```

## Ownership, managed queries and recovery (#7, #8, #5)

Single-owner Kafka partition admission measured 48.8–55.7 ns/op with zero allocations. At K=1 the replay fixtures return the global winner at 12, verify replica deduplication, and detect a misplaced contribution before ranking. Cutover checks cover old and replacement failures plus concurrent activation and rollback. [Routing contract and migration procedure](../services/ownership/README.md)

Across three 12,000-request mixed runs, the strict gateway served all 36,000 requests during rolling replica replacement. Client p95/p99 were 2.28/3.03 ms, compared with 3.40/5.21 ms on the original gateway. The original point-query approximation fetched Top-100 from every owner. The strict request contacts one owner. These are gateway timings on a warm worker fixture; cold archive reconstruction has its own cost. [Setup, queue times, failure rates and reproduction](gateway-benchmark.md)

An aggregate checkpoint holding 32,768 closed observations and 1,024 open observations occupied 9,978 bytes for recurring keys and 227,558 bytes for unique keys. Restore including leaderboard reconstruction took 0.28 ms and 3.61 ms respectively. [Capture, restore and replay benchmark](minute-recovery.md#measured-recovery)

## Measuring ranking state (#6)

These are fresh processes with 407,812 synthetic contributions per 15 minutes across 1,000 groups, 240-minute retention, four configured widths, K=100, and no metadata. Each process measured 30 minutes after the initial four-hour fill. The stable profile repeats four keys per group. Churn generates four new keys per group per minute. Both retained 240 minute buckets, 240,000 bucket/group pairs and 960,000 bucket/group/key entries. The benchmark checks selected boards against an independent event oracle.

| Four-hour profile | Rolling-table entries | Published rows | Heap after GC | Peak process RSS | Publish wall time / minute |
| --- | ---: | ---: | ---: | ---: | ---: |
| Stable | 16,000 | 16,000 | 74.94 MiB | 130.75 MiB | 2.62 ms |
| Churn | 1,280,000 | 280,000 | 171.07 MiB | 365.55 MiB | 90.51 ms |

Both runs admitted 7,340,616 events over the full 270 simulated minutes. They created 1,080,000 bucket-key entries and expired 120,000. Incremental integer SUM stores an additional score for each active group/key in each configured width. The `WindowKeys` gauge exposes most of the difference between these profiles. `PublishedRows` counts only returned winners. Storage also includes maps, strings, metadata, raw event pages where applicable, and shared or pinned generations. Estimate a deployment by measuring heap and RSS at two or more representative cardinalities using its own key and metadata sizes. These counts alone do not determine bytes per flow. A held view or checkpoint keeps old aggregates live after eviction, while RSS may remain near an earlier high-water mark after GC.

A separate 512-event batch benchmark publishes after each batch across 16 groups. Median of five 300 ms runs for the minute engine and three runs for the raw engine. The collecting case continuously polls `Stats` on a concurrent goroutine and yields on each iteration.

| Backend / collection | Events/s | Publish µs/op | Bytes/op | Allocs/op |
| --- | ---: | ---: | ---: | ---: |
| Minute, disabled | 2,678,898 | 148.2 | 74,545 | 201 |
| Minute, enabled | 2,663,984 | 147.0 | 74,656 | 202 |
| Minute, continuous polling | 2,063,683 | 189.2 | 74,656 | 202 |
| Raw, disabled | 4,150,726 | 76.7 | 103,243 | 32 |
| Raw, enabled | 4,112,418 | 76.5 | 103,355 | 33 |

Enabling statistics costs one sample allocation per publication. Enabling collection reduced median throughput by about 0.6% on the minute engine and 0.9% on the raw engine in these runs. Continuous polling consumes CPU even though the read is lock-free. An exporter can collect once per publication or on its regular scrape interval.

```sh
go run ./cmd/benchmarks/minute -stats
go run ./cmd/benchmarks/minute -stats -churn
GOMAXPROCS=4 go test ./pkg/chronorank -run '^$' -bench '^BenchmarkMinuteStatistics$' -benchmem -benchtime=300ms -count=5
GOMAXPROCS=4 go test ./pkg/chronorank -run '^$' -bench '^BenchmarkRawStatistics$' -benchmem -benchtime=300ms -count=3
```

## Verification

The root module passed `make check` with Go 1.22.12 and 1.26.11. The protobuf adapter, services and flowrank example passed vet and race-detector tests. The statistics benchmark also ran with `-race` in all five modes, including continuous concurrent collection. Performance tables above use ordinary builds.

With PostgreSQL and a real Kafka broker, `TestManagedKafkaPostgresCertifiedRanking` produced records into two partitions, recovered from the archive and live source, certified the cut, and returned the global winner at 12 and a zero-score key below the leaderboard cutoff. The same run exercised JSON and protobuf recovery, shared registry failover, failed replacement and rollback, and reconstruction of an old revision by a fresh worker.

```sh
make check
go -C adapters/protobuf test -race ./...
# Point these variables at disposable PostgreSQL and Kafka instances.
CHRONORANK_TEST_DSN="$TEST_DSN" go -C services test -race -count=1 ./...
FLOWRANK_TEST_DSN="$TEST_DSN" FLOWRANK_TEST_BROKER="$TEST_BROKER" go -C examples/flowrank test -race -count=1 ./...
GOMAXPROCS=4 go test -race ./pkg/chronorank -run '^TestConcurrentStatsCollection$' -bench 'Benchmark(Minute|Raw)Statistics' -benchtime=100ms
```
