# Minute ranking benchmarks

On an Apple M4 Pro with Go 1.24.4 (darwin/arm64), reading a published Top-100 for a 5-minute or 15-minute window took **about 38 ns with zero allocations**, including visiting all 100 entries. In a separate four-hour, 1,000-tenant experiment using the public `MinuteRanker[int64]` API, peak process RSS was **119 MiB** for recurring keys and **321 MiB** for short-lived keys. The profiles below describe the input, read boundary and cost of producing the boards.

## High-cardinality 5-minute and 15-minute reads

One group received 90,000 synthetic events in 30 minutes, cycling through 60,000 distinct keys. Contributions used 64–1,500 original bytes multiplied by a sampling rate of 1,000. Both readers returned identical ordered Top-100 entries. The windows ended at 09:07 UTC so the 15-minute query crossed a UTC quarter-hour boundary. The original engine merged timestamped data at query time; the minute engine published each window before the read. [Matched reader benchmark](../pkg/chronorank/minute_bench_test.go)

| Trailing interval | Distinct keys in interval | Original `Engine.Rolling` | Original allocations | `MinuteRanker.View().Top` | Minute allocations |
| --- | ---: | ---: | ---: | ---: | ---: |
| 5m | 15,000 | 948 µs | 139/op | 37.9 ns | 0/op |
| 15m | 45,000 | 2.36 ms | 274/op | 38.0 ns | 0/op |

Each result is the median of three 300 ms benchmark means. Each iteration loads the current view, looks up a board, and accumulates the length of each key and its score. Setup and publication are outside the read timer. The original engine also caches UTC-aligned quarter-hour boards. The minute engine extends that constant-time lookup to configured windows ending at every published minute.

## Four hours and 1,000 tenants

The load generator submitted **407,812 samples per 15 minutes across all tenants**, distributed evenly in event time and round-robin across tenants. Four hours represent 6,524,992 contributions. The ranker retains minute totals. Every minute it published 5m, 15m, 1h and 4h boards for all tenants, each capped at 100 entries. The key was a 16-byte binary string representing a directional IPv4 five-tuple. Each normalized contribution was an `int64` estimated byte count. [Capacity probe](../cmd/benchmarks/minute/main.go)

| Four-hour profile | Recurring keys | Short-lived keys |
| --- | ---: | ---: |
| Key distribution per tenant | Same 4 flows throughout | 4 new flows each minute |
| Total distinct tenant-flow pairs in 4h | 4,000 | 960,000 |
| Heap after GC | 76 MiB | 168 MiB |
| Peak process RSS through publication | 119 MiB | 321 MiB |
| WriteBatch wall time / simulated minute | 1.21 ms | 1.12 ms |
| WriteBatch process CPU / simulated minute | 1.18 ms | 1.12 ms |
| Publish wall time / simulated minute | 2.30 ms | 50.94 ms |
| Publish process CPU / simulated minute | 2.27 ms | 52.01 ms |
| 5m lookup and traversal | 11.9 ns (4 rows) | 22.1 ns (20 rows) |
| 15m lookup and traversal | 11.6 ns (4 rows) | 53.9 ns (60 rows) |

Each column is one fresh process with `GOMAXPROCS=2` and a 1 GiB Go soft memory limit. Each process filled 240 minutes, then measured the following 30 minutes of writes and publications. CPU is user plus system time across the process; timed application work excludes fixture generation and includes GC that happened during those calls. Peak RSS includes warm-up. Post-load read means include 200,000 sequential lookups per width across all tenants. The probe validated final scores and tie order in every window for three tenants against independent event regeneration and full sorting.

These are ranker measurements on ordered synthetic data. A deployment also pays for key decoding, replay I/O, concurrent clients and late corrections. An uneven distribution or more than four new flows per tenant per minute changes memory and publication cost. Test with per-tenant flow churn from the intended feed before setting a production memory limit or a tail-latency target.

## Reproduce

```sh
go test -run '^$' -bench '^BenchmarkMinuteHotWindows$' -benchmem -benchtime=300ms -count=3 ./pkg/chronorank
GOMEMLIMIT=1GiB go run ./cmd/benchmarks/minute
GOMEMLIMIT=1GiB go run ./cmd/benchmarks/minute -churn
```
