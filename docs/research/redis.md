# Redis and Valkey sorted sets

## When is an existing sorted-set service the simpler choice?

### Takeaway

A shared leaderboard for fixed UTC periods fits one sorted set per active interval. A deployment already operating Redis or Valkey can expose updates to multiple processes, and Redis offers configurable restart recovery. Exact arbitrary event-time boundaries and simultaneous multi-period publication require additional application design.

### Cited Findings

- Redis and Valkey can return the first K members in O(log M + K) for M members. Redis ascending range breaks score ties by ascending member bytes. Reversing the range also reverses ties. Negating scores and reading ascending matches ChronoRank's score-descending, member-ascending order. [Redis ZRANGE](https://redis.io/docs/latest/commands/zrange/) · [Valkey ZRANGE](https://valkey.io/commands/zrange/)
- An application can update each relevant period with ZINCRBY for SUM or ZADD GT for MAX with conventional positive scores. With the negated-score encoding, use negated increments and ZADD LT for MAX. Each update is logarithmic in members. Redis scores use binary64, which can represent every integer through ±2⁵³. Higher int64 totals can lose distinctions between rankings. [ZINCRBY](https://redis.io/docs/latest/commands/zincrby/) · [ZADD](https://redis.io/docs/latest/commands/zadd/)
- Absolute expiry can remove each whole bucket after its retention deadline. ZUNION supports combining whole sets with SUM or MAX. Redis documents O(N + M log M), where N is total input cardinality and M is the merged cardinality. A transaction can group updates to multiple periods on one server. [EXPIREAT](https://redis.io/docs/latest/commands/expireat/) · [ZUNION](https://redis.io/docs/latest/commands/zunion/) · [Transactions](https://redis.io/docs/latest/develop/using-commands/transactions/)
- Redis supports RDB snapshots and append-only logging. Recovery point and latency depend on configuration, including AOF fsync policy. The comparison harness disables persistence, which has no bearing on crash recovery evidence. [Redis persistence](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/) · [Harness](../../internal/benchmarks/redis/redis_bench_test.go)

### Inferences

- Choose shared sorted sets for aligned periods when existing operational tooling, centralized updates and multi-client reads matter. A late event uses its original period keys after validating the horizon. Separate writer commands can expose inconsistent period versions unless the application coordinates them.
- A 15-minute per-member total discards the timestamp detail needed to distinguish 10:04:59 from 10:05:00 inside a shifted five-minute interval. Fine buckets can be sufficient if the contract allows rounding. Exact boundaries need raw timestamped contributions or a different representation that preserves sufficient temporal detail. A whole-bucket union cannot reconstruct them.

### Gaps

- The independent operations comparison does not benchmark Valkey or establish multi-node durability, p99 latency, throughput under contention, or the cost of exact rolling queries in Redis.

## What evidence compares aligned reads at the same result size?

### Takeaway

The optional harness tests the cost to synchronously obtain and inspect the same 100 ranked keys and scores. Setup, ingest, durability, and rollovers are outside the timed region.

### Cited Findings

- The fixture uses 10,000 entity IDs and four 15-minute buckets, one contribution per entity per bucket at score 1 + i mod 31. ChronoRank's aligned path checks all 100 entries. Redis is preloaded with the matching hourly totals, then fetched through one persistent Unix socket, one outstanding request, with all 100 RESP2 pairs decoded and checked against a full-sort oracle. More than 100 entities tie for the best score, so cross-engine tie behavior affects the result. [Comparison harness](../../internal/benchmarks/redis/redis_bench_test.go) · [Library benchmark fixture](../../pkg/chronorank/bench_test.go)

- On an Apple M4 Pro, darwin/arm64, Go 1.24.4 and Redis 8.8.0, three 500 ms trials produced ChronoRank means of 142.3, 143.2 and 145.5 ns/op (median 143.2 ns/op). Redis means were 21.346, 21.068 and 21.241 µs/op (median 21.241 µs/op). All 100 pairs matched the independent ordering on every iteration. These are means within trials, not individual latency percentiles. [Comparison harness](../../internal/benchmarks/redis/redis_bench_test.go)

Reproduce on a Unix host with Go and `redis-server` on PATH, from the repository root. The harness creates an owner-only temporary directory and socket, disables TCP, and tears down its subprocess.

```sh
go test -tags redisbench -run '^$' -bench '^BenchmarkAligned$' -benchmem -benchtime=500ms -count=3 ./internal/benchmarks/redis
```

### Inferences

- This is a comparison of the two consumption paths available to a Go application. The Redis result includes crossing a process boundary and decoding the wire result, and the embedded call returns an already published immutable view. Adding a network API around ChronoRank changes that comparison.

### Gaps

- Local per-operation averages cannot establish p99, cross-host latency, persistence or failover behavior. Replay the same production trace and measure equivalent RPC-to-RPC results for a choice between two deployed services.
