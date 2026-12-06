# chronorank

ChronoRank is a zero-dependency Go library for ranking opaque keys by SUM or MAX over a configurable event-time horizon. Use `MinuteRanker` for frequently read, grouped leaderboards and enable its optional event index for millisecond-precision range and point queries. Use `Engine` for arbitrary historical endpoints with nanosecond precision. Both expose immutable snapshots for lockless reads.

```sh
go get github.com/abhijit-dev82/chronorank/pkg/chronorank
```

## Repository layout

Applications import `github.com/abhijit-dev82/chronorank/pkg/chronorank`. The public package exposes both ranking engines. Go restricts imports under `internal/` to code within this repository's module path.

| Location | Responsibility |
| --- | --- |
| [pkg/chronorank](pkg/chronorank) | Public Go API, executable usage examples, tests and microbenchmarks |
| [pkg/metric](pkg/metric) and [adapters/protobuf](adapters/protobuf) | Numeric score selection by JSON field path or protobuf message descriptor |
| [internal/ring](internal/ring) | Hierarchical rings, timestamped events and atomic publication for arbitrary endpoints |
| [internal/minute](internal/minute) | Sparse minute buckets and grouped trailing-window leaderboards |
| [internal/topk](internal/topk) and [internal/score](internal/score) | Heap selection, sorted shard merging and shared aggregation rules |
| [services/cmd/rankquery](services/cmd/rankquery) | HTTP query gateway with a [gRPC worker API](services/api/worker/v1) |
| [examples/flowrank/cmd/flowrank](examples/flowrank/cmd/flowrank) | Kafka/PostgreSQL worker command in the [example module](examples/flowrank) |
| [charts/chronorank](charts/chronorank) | Managed v2 Helm deployment with two scopes, warm shard replicas and a shared query service |
| [cmd/benchmarks](cmd/benchmarks) | Executable benchmarks for sizing the minute ranker and raw engine |
| [internal/benchmarks/redis](internal/benchmarks/redis) | Optional comparison with Redis sorted sets |
| [docs](docs) | [Architecture diagrams](docs/architecture.md), [engine evaluation](docs/evaluation.md) and [benchmark results](docs/benchmarks.md) |

## Choose the periods and score field

For a Kafka worker ranking flows by packet count, run the following from `examples/flowrank` after setting up the [archive and broker](examples/flowrank/README.md).

```sh
go run ./cmd/flowrank -mode serve -engine rings -retention 4h \
  -periods 5m,15m,30m -score-field counters.packets
```

This creates three UTC-aligned ring levels per active group. A JSON observation with `"counters":{"bytes":1500,"packets":3}` contributes **3** to its flow's score. The HTTP query `window=15m` returns the last 15 completed minutes even between UTC quarter hours. For high-cardinality dashboards, `-engine minute` (the default) uses the same period list to publish trailing boards from shared minute aggregates. [Worker setup, including binary protobuf](examples/flowrank/README.md#select-the-periods-and-score)

Across regions, send the metric's event time as RFC 3339 with `Z` or an explicit numeric offset. The worker normalizes it to UTC before ranking or archiving. Window boundaries and the query response's `as_of` use UTC.

Embedded applications can configure the raw engine and field extractor independently.

```go
engine, err := chronorank.New[int64](chronorank.Config{
    Retention: 4 * time.Hour,
    Periods:   []time.Duration{5 * time.Minute, 15 * time.Minute, 30 * time.Minute},
})
if err != nil { return err }
defer engine.Close()

score, err := metric.NewJSONInt64("counters.packets")
if err != nil { return err }
packets, err := score(payload)
if err != nil { return err }
return engine.Write(chronorank.Event[int64]{At: at, Key: flow, Score: packets})
```

Import `metric` from `github.com/abhijit-dev82/chronorank/pkg/metric`. Compile the selector once at startup. For generated or dynamic protobuf messages the optional adapter resolves the field against a message descriptor. Both extractors support integer and floating-point rankers. [Runnable JSON example](pkg/metric) · [Protobuf example and presence rules](adapters/protobuf)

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
entry := five.At(0)
fmt.Println(entry.Key, entry.Score) // checkout 50
```

Integer SUM updates running totals as minutes enter and leave each window. MAX and floating-point SUM recompute from retained minute aggregates at publication. A bounded heap selects the best K entries. Holding a view pins one atomic publication across every group and window. Publication detaches changed minutes under the writer lock. Writers can acknowledge new batches while the publisher ranks the captured data. [Runnable grouped example](pkg/chronorank/minute_example_test.go)

## Query a pinned minute or recover a ranker

Use a source-supplied event-time watermark when clients need complete results. A local revision identifies one publication on the same ranker and changes after a late correction at the same end. Pin a view once to read its coverage, ranking and exact key scores together.

```go
if err := r.PublishWithWatermark(end, sourceWatermark); err != nil { return err }
view := r.View()
start := end.Add(-37 * time.Minute)
if err := view.Coverage(start, end); err != nil { return err }
board, err := view.Range("east", start, end)
if err != nil { return err }
entry, found, err := view.Lookup("east", "checkout", start, end)
```

`Range` ranks complete per-key aggregates over a retained half-open interval. The default configuration accepts minute-aligned endpoints. Set `MinuteConfig.MillisecondPrecision` to query exact millisecond boundaries, including a single millisecond. `Lookup` returns metadata and an observed score even below the Top-K cutoff. An observed zero has `found=true`. Before the first publication reads return `ErrUnpublished`. Past the retention boundary they return `ErrExpired`, and a missing or lagging watermark makes `Coverage` return `ErrIncomplete`. Existing callers can use `Publish`, `Top`, `Range` and `Lookup` with observed data alone. [Precision, storage and four-hour measurements](docs/millisecond-windows.md)

To checkpoint a minute ranker, coordinate ingestion and source offsets, then call `cut := r.Checkpoint(nextOffsets)`. Resume writes once capture returns. Persist `cut.WriteTo(w)` to a fresh artifact and commit it atomically before acknowledging those offsets. On restart, `RestoreMinuteRanker[int64](reader)` returns a new ranker and its opaque next-offset bytes. Replay the suffix from those offsets. Minute-only checkpoints use version 1. With millisecond precision enabled, version 2 also stores the per-key event index. Restore supports both versions. Restore reads the complete artifact into memory. Release old checkpoints and views when their readers finish. [Checkpoint format, storage examples and recovery benchmarks](docs/minute-recovery.md)

Set `CollectStats: true` in either engine configuration, then call `sample, enabled := r.Stats()`. The sample contains publication-time bucket, group, key and result counts, write and eviction counters and publication duration. `Accepted`, `Late` and `Rejected` start a new lifetime on restore. Group and key names never become labels. [Benchmark results and counter interpretation](docs/ranking-benchmarks.md)

For distributed queries, managed scopes use versioned partition ownership and a shared PostgreSQL registry. Producers route each key to its assigned partition before ingestion. Use a producer-certified revision with `/v2/top` and `/v2/point` to query exact cross-shard results. A point read contacts its logical owner, and a board merges one successful reply per required owner. [Managed ownership and migration](services/ownership/README.md) · [Publishing a revision and querying it](docs/certified-queries.md) · [Repeatable comparisons across scopes](docs/multi-scope-reads.md)

## Return fixed metadata with a ranked key

Both engines accept an optional JSON object describing the entity being ranked. For example, a flow can carry its protocol, destination port and endpoint labels. Embedded Go callers can parse the object once and reuse the immutable value on subsequent observations.

```go
labels, err := chronorank.ParseMetadata([]byte(`{"protocol":"tcp","destination_port":443}`))
if err != nil { return err }
err = engine.Write(chronorank.Event[int64]{At: at, Key: flowID, Score: bytes, Metadata: labels})
```

After publication, `snapshot.At(i).Metadata.Bytes()` returns a caller-owned copy of the winning key's JSON. Ranking still uses score and key. A held snapshot retains its original metadata through eviction, and the shard merger carries each winner's object through to the response.

The writer shares the encoded object across observations of the same key. Raw ring buckets hold references for their annotated keys. The minute ranker keeps one metadata index per group that uses metadata. The four-hour benchmark compares retained memory, lookup time and JSON response time with and without a fixed object on each flow. [Measurements for 1,000 tenants](docs/benchmarks.md#four-hours-and-1000-tenants)

Supply the same metadata on every observation for a retained key, including late events. The minute ranker compares keys within each group. A different object, or switching between absence and presence, returns `ErrMetadataConflict` before that observation updates the score. After the last observation expires, the key can receive new metadata. Object member order and whitespace are ignored, array order and JSON number spellings are preserved. [Kafka input and HTTP examples](examples/flowrank/README.md#ranked-entry-metadata)

## Arbitrary-endpoint engine

![A four-hour wheel of 5m, 15m and 30m rings, the slots updated by a 10:17 sample, and the path from published slots to a distributed Top-K.](docs/ring-ranking.svg)

A write updates the score for its key in one UTC-aligned slot at every configured resolution. The finest slot also records the event timestamp. On flush, the writer detaches changed score maps. The publisher computes Top-K for each changed slot using a bounded heap and atomically exposes the complete generation. Aligned reads return a cached leaderboard. A rolling query with partial edges uses the base slots' raw events to include exactly the contributions inside the requested interval. [Full-size ring hierarchy](docs/ring-ranking.svg) · [Rollover and overflow diagram](docs/ring-layout.svg) · [Worked rankings and memory ownership](docs/architecture.md)

Go's internal `timeseries` package uses multiple resolutions and documents approximate range totals at partial bucket boundaries. The Go `topk/sliding` package uses a HeavyKeeper sketch for approximate frequency ranking. Chronorank retains per-key totals and timestamped contributions to support exact event inclusion for signed scores and late arrivals. [Go time series](https://pkg.go.dev/golang.org/x/net/internal/timeseries) · [Sliding HeavyKeeper](https://pkg.go.dev/github.com/keilerkonzept/topk/sliding)

### Raw-event quickstart

```go
package main

import (
	"fmt"
	"log"
	"time"

	"github.com/abhijit-dev82/chronorank/pkg/chronorank"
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
	entry := leaders.At(0)
	fmt.Println(entry.Key, entry.Score) // red 11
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

The ring package owns ingestion, slot reuse and publication. Its reader plans aligned and rolling queries. Both engines use the same bounded Top-K selector. [Ring engine](internal/ring) · [Query implementation](internal/ring/reader.go) · [Ranking heap](internal/topk)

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

The minute-ranker benchmark uses 407,812 synthetic weighted samples per 15 minutes across 1,000 tenants, checks rankings against an independent oracle, and measures memory with a full four hours of history. [Production minute-ranker results](docs/benchmarks.md)

The following raw-engine reference measurements (default 24h layout, before configurable retention) are medians from three 700 ms runs on an Apple M4 Pro using Go 1.24.4 for darwin/arm64 and `MaxK=100`.

| Workload | Result |
| --- | ---: |
| Aligned lookup, 10,000 keys | 11.6 ns/op, 0 allocations |
| Rolling 50m, 1,000 keys per base bucket | 122 µs/op |
| Rolling 50m, 10,000 keys per base bucket | 1.20 ms/op |
| Acknowledged single writes | 1.43 million events/s |
| Batches of 256 | 6.88 million events/s |
| Batches of 256 with a synchronous flush every 4,096 events | 2.21 million events/s |

The read workload has four populated base buckets. The write workload rotates the event clock by 15 minutes every 4,096 events across 8,192 keys. Only the last row includes publication in the timed write loop. Use `go test -run='^$' -bench=. -benchmem -benchtime=700ms -count=3 ./pkg/chronorank` to reproduce the measurements.

## Running a ranking service

`rankquery` routes each request by `scope`, a name you assign to a set of shards. A scope can identify a fabric, cluster, or application. The worker configuration selects the metric used to rank keys. To find the ten highest-scoring flows in `fabric-a`, the gateway sends a gRPC `TopK` request to each shard configured for that scope, pins all requests to the same completed UTC minute, and returns the merged Top-10 as HTTP JSON.

Workers can register their scope, stable shard ID and gRPC address with a running gateway. For high availability, run multiple gateways with `-registry-backend postgres` and the same `CHRONORANK_REGISTRY_DSN`. Two warm workers with the same shard ID and different `-replica-id` values each consume the shard's full topic. The gateway retries an unavailable replica and accepts one leaderboard per logical shard. A single gateway can persist membership with `-registry-state`. The `-routes` option below loads a static configuration. [HA setup and failover example](examples/ha/README.md) · [Worker registration](examples/flowrank/README.md#register-workers-automatically)

```sh
go -C services run ./cmd/rankquery -routes ../examples/flowrank/routes.example.json
# From a second terminal, with the ranking workers running:
curl -fsS 'http://127.0.0.1:8090/v1/top?scope=fabric-a&window=15m&k=10'
```

Each example worker consumes one Kafka topic and publishes both per-tenant and all-tenant flow totals for its shard. On restart it recovers contributions and per-partition next offsets from one PostgreSQL snapshot, catches up to Kafka, then serves rankings. The gateway and worker use Go 1.26 or newer and share the versioned protobuf service. The ranking library supports Go 1.22 and uses the standard library. [Worker RPC](services/api/worker/v1) · [Worker setup, scope routing and recovery](examples/flowrank/README.md)

For multi-tenant flow dashboards, the sizing note models a four-hour horizon from admitted sample rate and flow churn and includes measured process CPU and memory. [Sizing multi-tenant flow rankings](docs/capacity.md)

- **Memory.** `MaxK` limits each published leaderboard. Mutable maps track every key. With the default 24h horizon and 15m base period, up to 97 intersecting base buckets are retained for boundary queries. `MaxEventsPerBucket` defaults to unlimited. A positive limit rejects excess events with `ErrBucketFull`. On a 64-bit system each raw record occupies 32 bytes. At 1,000 events/s, one day of records alone takes about 2.6 GiB, before key bytes, maps, partially filled pages, and views held by readers. Coarse aggregates expire when their entire bucket leaves the horizon.
- **Freshness and recovery.** Compare `AsOf()` with wall time to measure publication lag. Periodic ticks can coalesce when ranking is busy. A service that needs restart recovery can rebuild the retained interval from a durable event log. Retrying an accepted `Sum` event counts it again. For a partial batch failure, the returned count identifies the first unaccepted event.
- **Numeric precision.** Scores may be `int64`, `float64`, or named types based on either. Inputs must be finite. Sums use Go arithmetic, including `int64` wraparound, floating-point overflow, and rounding that can differ when partial sums are grouped. Integer scores in a known range suit rankings that require reproducible totals.
- **Sharding.** Route every event for a key to one owner. Query all shards with the same mode and at least K local results where available. Pin each shard's view and choose an entire query interval retained by every shard. A full 24-hour scatter-gather requires the same `AsOf` across shards. Coordinate input offsets and publish against a shared logical clock when the result must reflect a consistent cut of late-arriving data. `MergeTopK(shards, k)` uses O(S + K log(S+1)) work for S shards. If a key's sum is split across shards, it can miss every local Top-K and still win globally. [Druid's discussion of local TopN aliasing](https://druid.apache.org/docs/latest/querying/topnquery/#aliasing)

## Project maintenance

The contributor guide covers local checks, pull requests, and tagging a Go release. Changes accumulate in the changelog until the first release. [Contributing](CONTRIBUTING.md) · [Changelog](CHANGELOG.md) · [Security reporting](SECURITY.md) · [MIT license](LICENSE)
