# Durable and embedded ranking alternatives

## Which existing database can implement the exact event-time contract?

### Takeaway

PostgreSQL with a retained event table is the first baseline for a service that already runs PostgreSQL and needs arbitrary historical windows, crash recovery, or an audit trail. Its query cost depends on qualifying rows and distinct keys. Local database throughput was not measured in this investigation. [Aggregate functions](https://www.postgresql.org/docs/current/functions-aggregate.html) · [Write-ahead logging](https://www.postgresql.org/docs/current/wal-intro.html)

### Cited Findings

- Half-open time filters and grouping express the required result directly. PostgreSQL timestamps have microsecond resolution. A signed bigint event-time column storing Unix nanoseconds preserves finer event boundaries within the representable epoch range. PostgreSQL returns numeric for SUM(bigint), so the two implementations agree on unoverflowed integer sums. Byte keys can represent Go strings even if the bytes are not valid UTF-8. [Date/time types](https://www.postgresql.org/docs/current/datatype-datetime.html) · [Binary data types](https://www.postgresql.org/docs/current/datatype-binary.html) · [Aggregates](https://www.postgresql.org/docs/current/functions-aggregate.html)
- A B-tree on the time column supports range lookup. Range partitioning can prune excluded time partitions and retire history by detaching a partition. The planner can choose a sequential or bitmap scan depending on the fraction read. [Index types](https://www.postgresql.org/docs/current/indexes-types.html) · [Table partitioning](https://www.postgresql.org/docs/current/ddl-partitioning.html) · [Query plans](https://www.postgresql.org/docs/current/using-explain.html)
- With normal durable commit settings, WAL supports restart recovery. A query at the default Read Committed isolation level sees commits visible to its statement snapshot. A late row committed to a retained period is eligible for the next raw-event query on that period. [WAL](https://www.postgresql.org/docs/current/wal-intro.html) · [Transaction isolation](https://www.postgresql.org/docs/current/transaction-iso.html)

### Inferences

For an equivalent integer query, bind `$1 = start_ns = end_ns - 300000000000`, `$2 = end_ns`, and `$3 = K`. Retain the key as raw bytes, use finite scores, and compare within the shared non-overflowing numeric range. Change SUM to MAX to switch modes. The same statement handles aligned past hours by changing the endpoints. [SQL grouping](https://www.postgresql.org/docs/current/tutorial-agg.html) · [ORDER BY and LIMIT](https://www.postgresql.org/docs/current/queries-limit.html)

```sql
CREATE TABLE score_event (
    at_ns bigint NOT NULL,
    entity_key bytea NOT NULL,
    score bigint NOT NULL
);
CREATE INDEX score_event_time_idx ON score_event (at_ns);

SELECT entity_key, SUM(score) AS total
FROM score_event
WHERE at_ns >= $1 AND at_ns < $2
GROUP BY entity_key
ORDER BY total DESC, entity_key ASC
LIMIT $3;
```

A plausible plan reads the matching range, aggregates by entity, then orders the grouped results and returns K. An index locates the time interval. Dense periods still require processing qualifying contributions and tracking groups, even for K=1. Check `EXPLAIN (ANALYZE, BUFFERS)` on a real trace. For repeated aligned reads, maintain per-bucket sums/maxima or cache complete answers, and include the cost of updating invalidated buckets in comparisons. Preserve raw rows for partial edges. Time partitions may contain the same keys, so aggregate those keys across partitions before truncating. [PostgreSQL query plans](https://www.postgresql.org/docs/current/using-explain.html) · [Timescale real-time aggregates and late updates](https://www.tigerdata.com/docs/learn/continuous-aggregates/real-time-aggregates)

### Gaps

There is no deployment trace specifying read mix, cardinality, disk budget or tail latency. SQL latency, storage, and operating cost rankings remain unmeasured. A no-op update for duplicate events requires a deliberately chosen event identity and unique constraint. The illustrative table treats every row as a distinct contribution.

## When would an existing materialized or managed leaderboard fit?

### Takeaway

A TimescaleDB continuous aggregate can accelerate repeated time buckets over a durable event table. Nakama's score submissions and reset schedules cover game-season leaderboards. The counters.dev Go client documents a particularly close trailing SUM/best leaderboard API for fixed windows. [Timescale](https://www.tigerdata.com/docs/learn/continuous-aggregates/real-time-aggregates) · [Nakama](https://heroiclabs.com/docs/nakama/concepts/leaderboards/best-practices/) · [Counters Go API](https://pkg.go.dev/github.com/counters-dot-dev/counters.dev-sdk/go#WindowLeaderboard)

### Cited Findings

- TimescaleDB real-time aggregates can combine materialized summaries with the newest raw rows. New historical rows in an already materialized bucket require the next covering refresh or a manual refresh. [Timescale real-time aggregates](https://www.tigerdata.com/docs/learn/continuous-aggregates/real-time-aggregates)
- Nakama keeps live rankings and supports configured best, incremental, decremental and set operations with scheduled expiry. Caller-selected arbitrary historical event-time bounds are a different query contract from a reset board. [Leaderboard lifecycle](https://heroiclabs.com/docs/nakama/concepts/leaderboards/best-practices/)
- The counters.dev Go SDK lists 1h, 6h, 12h, 1d, 7d, and 30d trailing leaderboards. SUM and best modes overlap ChronoRank. Its documented start floors to a rollup boundary, and its query parameters expose a window selector. The repository describes the Go module as a client for a separate service. [Go API](https://pkg.go.dev/github.com/counters-dot-dev/counters.dev-sdk/go#WindowLeaderboardParams) · [SDK repository](https://github.com/counters-dot-dev/counters.dev-sdk)

### Inferences

First consider a managed leaderboard when the service's named periods and boundary policy match the product. Exact `[t−5m,t)` with nanosecond edge inclusion and an arbitrary historical `t` does not match the documented counters.dev read contract. SQL plus a raw event table covers those semantics. [Window response and parameter types](https://pkg.go.dev/github.com/counters-dot-dev/counters.dev-sdk/go#WindowLeaderboard) · [PostgreSQL aggregates](https://www.postgresql.org/docs/current/functions-aggregate.html)

### Gaps

Hosted availability, pricing, late-write enforcement, endpoint performance, and any SLA for the managed example were not tested. The survey is a shortlist.

## Which existing Go techniques cover the embedded use case?

### Takeaway

A sliding HeavyKeeper sketch fits approximate, positive-frequency trend detection under a constrained memory budget. Its public update and query contract omits timestamps, signed scores and MAX. Go's internal multi-resolution time series is architectural prior art for the ring layout. [Sliding sketch API](https://pkg.go.dev/github.com/keilerkonzept/topk/sliding) · [Go time-series API](https://pkg.go.dev/golang.org/x/net/internal/timeseries)

### Cited Findings

- The sketch configures K, window size in ticks, width, depth and bucket history. `Add(item, increment uint32)` estimates counts, and the caller advances ticks. Its API exposes the current estimated ranking. [Sketch implementation and examples](https://github.com/keilerkonzept/topk) · [Go API](https://pkg.go.dev/github.com/keilerkonzept/topk/sliding)
- The internal Go package accepts timestamped contributions and documents approximation for queries that cut bucket edges. Its exported query methods sum observations over time. [Go time-series API](https://pkg.go.dev/golang.org/x/net/internal/timeseries#TimeSeries.Range)

### Inferences

Evaluate the sketch on recall@K and count error for a real skew distribution if the application only needs frequent items such as hot URLs. A negative adjustment, event timestamp correction, or maximum price requires different state. Build ChronoRank for the narrower combination of precise edges, signed SUM/MAX and in-process published reads. [Sliding API](https://pkg.go.dev/github.com/keilerkonzept/topk/sliding)

### Gaps

The alternatives have different accuracy contracts. This review establishes neither equal-work speed ratios nor the absence of another Go implementation.
