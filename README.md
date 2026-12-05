# chronorank

ChronoRank is a zero-dependency Go library for ranking opaque keys by SUM or MAX over a configurable event-time horizon. Use `MinuteRanker` for frequently read, grouped leaderboards with minute-aligned endpoints. Use `Engine` for arbitrary historical endpoints with nanosecond precision. Both expose immutable snapshots for lockless reads.

```sh
go get github.com/abhijit-dev82/chronorank
```

## Grouped 5-minute and 15-minute boards

The zero-value `MinuteConfig` retains four hours and publishes 5m, 15m, 1h and 4h Top-100 boards. Retention and windows are configurable in whole minutes. A single ranker serves independent groups. Call `Publish` at your chosen UTC minute boundary; every board in the returned view covers `[end-width, end)`. The event-time head advances on writes and publication. A repeat publication at the same boundary picks up late contributions still inside retention.

```go
r, err := chronorank.NewMinuteRanker[int64](chronorank.MinuteConfig{
    Retention: 4 * time.Hour,
    Windows:   []time.Duration{5 * time.Minute, 15 * time.Minute, 4 * time.Hour},
    MaxK:      100,
})
if err != nil { return err }
end := time.Now().UTC().Truncate(time.Minute)
_, err = r.WriteBatch([]chronorank.WindowEvent[int64]{
    {At: end.Add(-time.Minute), Group: "east", Key: "checkout", Score: 50},
    {At: end.Add(-8*time.Minute), Group: "east", Key: "uploads", Score: 80},
})
if err != nil { return err }
if err := r.Publish(end); err != nil { return err }
view := r.View()
five, err := view.Top("east", 5*time.Minute)
if err != nil { return err }
fmt.Println(five.At(0)) // {checkout 50}
```

Integer SUM updates running totals as minutes enter and leave each window. MAX and floating-point SUM recompute from retained minute aggregates at publication. A bounded heap selects the best K entries. Holding a view pins one atomic publication across every group and window. A publication may briefly delay writers; readers continue to use the previous view. [Runnable grouped example](minute_example_test.go)

## Arbitrary-endpoint engine

```text
Write / WriteBatch
        |
        v
  single writer        UTC period     primary slots    overflow
  maps[key]score          15m               96             1   + event log
  per dirty slot           1h               24             1
                           6h                4             1
                          24h                1             1
        |
        | flush: clone dirty maps, share immutable base log prefixes
        v
  ordered publisher ---- bounded heap ----> immutable generation
                                                   |
                                      atomic pointer swap
                                                   |
                                        View / Aligned / Rolling
```

The diagram shows the default 24-hour configuration. `Config.Retention` accepts multiples of 15 minutes up to 24 hours. A four-hour engine maintains 15-minute, hourly and four-hour buckets. The writer updates every configured level per event. A slot stores its UTC bucket start and uses `floor(epochSeconds / bucketSeconds) mod primarySlots` for lookup. A 24-hour horizon ending at 10:07 can intersect both yesterday's and today's 10:00 bucket. The overflow slot preserves the older bucket through this overlap. The base ring stores contributions in 256-record pages. A snapshot shares the pages and captures its visible record count. Expiration clears the writer's map for reuse and releases its reference to the pages. Readers holding an older view can finish against that generation.

Go's internal `timeseries` package uses multiple resolutions and documents approximate range totals at partial bucket boundaries. The Go `topk/sliding` package uses a HeavyKeeper sketch for approximate frequency ranking. Chronorank retains per-key totals and timestamped contributions to support exact event inclusion for signed scores and late arrivals. [Go time series](https://pkg.go.dev/golang.org/x/net/internal/timeseries) · [Sliding HeavyKeeper](https://pkg.go.dev/github.com/keilerkonzept/topk/sliding)

### Raw-event quickstart

```go
package main

import (
	"fmt"
	"log"
	"time"

	"github.com/abhijit-dev82/chronorank"
)

func main() {
	e, err := chronorank.New[int64](chronorank.Config{Mode: chronorank.Sum, MaxK: 10})
	if err != nil {
		log.Fatal(err)
	}
	defer e.Close()

	at := time.Now().Add(-time.Minute)
	_, err = e.WriteBatch([]chronorank.Event[int64]{
		{At: at, Key: "red", Score: 6},
		{At: at, Key: "blue", Score: 9},
		{At: at, Key: "red", Score: 5},
	})
	if err != nil {
		log.Fatal(err)
	}
	if err := e.Flush(); err != nil {
		log.Fatal(err)
	}

	view := e.View()
	leaders, err := view.Rolling(view.AsOf(), 5*time.Minute)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(leaders.At(0)) // {red 11}
}
```

| Interface | Contract |
| --- | --- |
| `Writer[T]` | `Write` acknowledges one accepted event. `WriteBatch` returns the count of accepted leading events and the first error. `Flush` makes previously acknowledged writes visible. |
| `LocklessReader[T]` | `AsOf`, `Aligned`, and `Rolling` read published data. Use `engine.View()` to pin multiple queries to the same generation. |
| `Snapshot[T]` | `Len` and `At` traverse ranked entries without copying. `Entries` returns a caller-owned slice. Ties use ascending key bytes. |
| `DistributedMerger[T]` | `HeapMerger[T]{}` implements the interface. The stand-alone `MergeTopK` function accepts sorted, key-disjoint shard results. |

`Config{}` selects `Sum`, `MaxK=100`, a 100 ms target `FlushInterval`, and the system clock. `Max` retains the highest score per key, including negative scores. `Config.Now` supplies a clock for replay or tests. The engine accepts timestamps in `[now-Retention, now]` and clamps backward clock steps. `Close` publishes outstanding writes, stops the workers, and leaves the final generation readable.

## Implementation and query costs

`engine.go` coordinates ingestion and publication. `ring.go` owns the slots, `reader.go` implements the window queries, `rank.go` selects Top-K, and `merge.go` combines shard results.

| Operation | Semantics and cost |
| --- | --- |
| `Aligned(at, period)` | One wait-free O(1) lookup for the configured UTC bucket containing `at`. The current bucket includes events through `AsOf`, even at that instant. A bucket starting before the retention cutoff returns `ErrExpired`. |
| `Rolling(end, width)` | Returns `[end-width, end)`, with nanosecond boundaries. The entire interval must be retained and `end` must be at or before `AsOf`. A window matching one aligned bucket reuses its cached ranking. For other intervals, combine all keys in complete base buckets, scan events in up to two partial buckets, then select Top-K. Work and scratch space depend on the data in the interval. |
| Ingest and publish | One expected O(1) map update per level and accepted event. At publication the writer copies each dirty map, then a separate goroutine ranks its M keys in O(M log(K+1)) time. Clean bucket views are shared. Writes can queue behind copying or explicit flushes. |

## Tests and benchmarks

```sh
go test ./...
go test -race ./...
go test -bench=. -benchmem -run='^$' ./...
```

Tests exercise wrap-around, idle expiration, late writes, snapshot lifetime, and concurrent reads, writes, and shutdown. A reference event log checks rolling results. Read benchmarks report aligned and rolling latency at two key counts. Write benchmarks report events/s for individual writes, batches, and batches with periodic synchronous publication.

The minute-ranker benchmark uses 407,812 synthetic weighted samples per 15 minutes across 1,000 tenants, checks rankings against an independent oracle, and measures memory with a full four hours of history. [Production minute-ranker results](reports/Minute%20ranking%20benchmarks.md)

The following raw-engine reference measurements (default 24h layout, before configurable retention) are medians from three 700 ms runs on an Apple M4 Pro using Go 1.24.4 for darwin/arm64 and `MaxK=100`.

| Workload | Result |
| --- | ---: |
| Aligned lookup, 10,000 keys | 11.6 ns/op, 0 allocations |
| Rolling 50m, 1,000 keys per base bucket | 122 µs/op |
| Rolling 50m, 10,000 keys per base bucket | 1.20 ms/op |
| Acknowledged single writes | 1.43 million events/s |
| Batches of 256 | 6.88 million events/s |
| Batches of 256 with a synchronous flush every 4,096 events | 2.21 million events/s |

The read workload has four populated base buckets. The write workload rotates the event clock by 15 minutes every 4,096 events across 8,192 keys. Only the last row includes publication in the timed write loop. Use `go test -run='^$' -bench=. -benchmem -benchtime=700ms -count=3` to reproduce the measurements.

## Running a ranking service

`rankquery` is the HTTP front end for regional rankings. A client chooses a region, a window and K. The service queries the workers assigned to that region in parallel and merges their local Top-K results for the same completed UTC minute. The example below requests the ten highest-scoring flows across all tenants in Region 1.

```sh
go run ./cmd/rankquery -routes examples/flowrank/routes.example.json
# From a second terminal, with the ranking workers running:
curl -fsS 'http://127.0.0.1:8090/v1/top?region=region-1&window=15m&k=10'
```

Each example worker consumes one Kafka topic and publishes both tenant and region-wide flow totals. On restart it recovers contributions and per-partition next offsets from one PostgreSQL snapshot, catches up to Kafka, then serves rankings. Kafka and PostgreSQL drivers live in the worker example module. The query service and the ranking library use the standard library. [Worker setup, regional routing and recovery](examples/flowrank/README.md)

For multi-tenant flow dashboards, the sizing note models a four-hour horizon from admitted sample rate and flow churn and includes measured process CPU and memory. [Sizing multi-tenant flow rankings](reports/Sizing%20multi-tenant%20flow%20rankings.md)

- **Memory.** `MaxK` limits each published leaderboard. Mutable maps track every key, and the base ring retains up to 97 intersecting buckets for boundary queries. `MaxEventsPerBucket` defaults to unlimited. A positive limit rejects excess events with `ErrBucketFull`. On a 64-bit system each raw record occupies 32 bytes. At 1,000 events/s, one day of records alone takes about 2.6 GiB, before key bytes, maps, partially filled pages, and views held by readers. Coarse aggregates expire when their entire bucket leaves the horizon.
- **Freshness and recovery.** Compare `AsOf()` with wall time to measure publication lag. Periodic ticks can coalesce when ranking is busy. A service that needs restart recovery can rebuild the retained interval from a durable event log. Retrying an accepted `Sum` event counts it again. For a partial batch failure, the returned count identifies the first unaccepted event.
- **Numeric precision.** Scores may be `int64`, `float64`, or named types based on either. Inputs must be finite. Sums use Go arithmetic, including `int64` wraparound, floating-point overflow, and rounding that can differ when partial sums are grouped. Integer scores in a known range suit rankings that require reproducible totals.
- **Sharding.** Route every event for a key to one owner. Query all shards with the same mode and at least K local results where available. Pin each shard's view and choose an entire query interval retained by every shard. A full 24-hour scatter-gather requires the same `AsOf` across shards. Coordinate input offsets and publish against a shared logical clock when the result must reflect a consistent cut of late-arriving data. `MergeTopK(shards, k)` uses O(S + K log(S+1)) work for S shards. If a key's sum is split across shards, it can miss every local Top-K and still win globally. [Druid's discussion of local TopN aliasing](https://druid.apache.org/docs/latest/querying/topnquery/#aliasing)

## Project maintenance

The contributor guide covers local checks, pull requests, and tagging a Go release. Changes accumulate in the changelog until the first release. [Contributing](CONTRIBUTING.md) · [Changelog](CHANGELOG.md) · [Security reporting](SECURITY.md) · [MIT license](LICENSE)
