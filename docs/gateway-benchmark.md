# Distributed read benchmark

Three 12,000-request runs per implementation used an Apple M4 Pro, Darwin/arm64, Go 1.26.0, 14 Go execution threads and PostgreSQL 17.6 on a local Unix socket. The table reports the median of the three run-level metrics. Queue time sums all shard-slot waits for each HTTP request. Concurrent waits overlap in wall time.

| HTTP path | Client p95 | Client p99 | Shard queue / request | Registry reads / request | Non-200 responses / 36,000 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Original v1, commit `1400081` | 3.397 ms | 5.211 ms | 2,507 µs | 2.000 | 12 |
| Updated gateway, v1 compatibility path | 3.659 ms | 4.959 ms | 2,575 µs | 2.000 | 13 |
| Updated gateway, strict v2 | 2.283 ms | 3.031 ms | 234 µs | 1.011 | 0 |

Twelve concurrent HTTP clients alternate between a five-minute Top-10 and finding a low-ranked key. V1 fetches Top-100 across all four owners for the lookup attempt and may omit the key. V2 routes the exact point read to one owner and returns the score even when the key falls below the cutoff. This difference in work is part of the comparison. For v2 the registry performs one final validation on each query. Route-cache fills, lease changes and final-validation retries account for the remainder.

Four logical shards start with two live gRPC replicas each, ranked data for 128 distinct keys per shard, and a hot publication. A background writer submits 16 events per shard and republishes each live ranking every five milliseconds. The measured runs processed 29,824–33,920 concurrent events for original v1 and 18,880–20,928 for v2. The fixed-size v2 runs finished sooner. Halfway through each run a standby process becomes ready, the primary loses readiness, and its gRPC server stops. V2 can replace the withdrawn contribution at the original revision, including when withdrawal happens after the initial RPC returns.

The PostgreSQL registry, HTTP clients, gRPC transports, replica withdrawal and background ranking writes are real. The benchmark's worker handler serves a warm immutable Top-K fixture or an exact indexed point at the fixed revision. It excludes Kafka, cross-host latency, archive scan time, and large-cardinality worker query CPU. The archive replay and replacement correctness test uses real PostgreSQL and fresh worker caches. Cold scans can dominate the first read and exceed a tight deadline. The latency percentiles include all responses, including failures.

## Reproduction

Use a disposable writable PostgreSQL database accessible through `CHRONORANK_TEST_DSN`. The benchmark creates randomized scopes and removes their registry data on completion. Run from the repository root.

```sh
repo=$(pwd)
baseline=$(mktemp -d)
git archive 14000810c38f2f5e55f55d9e6a5862b47503418f services | tar -x -C "$baseline"
cp services/internal/query/gateway_benchmark_test.go "$baseline/services/internal/query/"
git -C "$baseline" apply "$repo/services/internal/query/testdata/v1-benchmark.patch"
(cd "$baseline/services" && go test -run '^$' -bench BenchmarkGatewayClients -benchtime=12000x -count=3 ./internal/query)
(cd services && go test -run '^$' -bench BenchmarkGatewayClients -benchtime=12000x -count=3 ./internal/query)
(cd examples/flowrank && FLOWRANK_TEST_DSN="$CHRONORANK_TEST_DSN" go test -race -run TestPostgresPinnedArchiveAcrossReplacement ./cmd/flowrank)
```

The historical patch adds counters around semaphore waits and registry reads, plus the v1 benchmark adapter. The workload and replacement driver are shared with the updated gateway. [Workload](../services/internal/query/gateway_benchmark_test.go) · [Original instrumentation](../services/internal/query/testdata/v1-benchmark.patch)
