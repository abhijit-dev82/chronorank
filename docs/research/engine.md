# Embedded Go ranking designs

## Which query workload benefits from maintaining four materialized leaderboards?

### Takeaway

ChronoRank wins on a frequently reused aligned snapshot. On our synthetic repeated-key stream, the hierarchy also helped an exact 50-minute query, while an ordered event log beat it for the five-minute query.

### Cited Findings

- New reproducible benchmark on Apple M4 Pro, darwin/arm64, Go 1.24.4. It generates 200,000 chronological, evenly spaced signed integer events over one hour, 1,000 cyclic keys, and Top-100. The baseline binary-searches a timestamp-ordered compact event log, sums the matching records, and runs the same bounded heap and tie order. ChronoRank and the baseline return identical full lists, checked before timing. Each timed operation traverses the 100 scores and key lengths. Both use a single reader over already-built immutable input. No network, serialization, ingestion, insertion of late data, or publication is timed. [Benchmark source](../../pkg/chronorank/compare_test.go)
- Median of five 300 ms runs per case. Rolling five minutes ending 11:55 UTC measured **338,426 ns/op** for ChronoRank and **230,662 ns/op** for the ordered log. Rolling 50 minutes ending 11:55 measured **1,149,072** and **1,769,860 ns/op** respectively. The aligned 11:45–12:00 interval measured **48.05** and **607,015 ns/op** respectively. Each rolling path allocated about 111,448 B/op and 21 allocations/op. Only the aligned ChronoRank path used zero allocations. Run `go test -run '^$' -bench '^BenchmarkWindowStrategies$' -benchmem -benchtime=300ms -count=5 ./pkg/chronorank` in the repository root. [Benchmark source](../../pkg/chronorank/compare_test.go)
- For the five-minute case ChronoRank scans 50,000 records in one partial bucket. The log locates the matching ~16,667 by binary search. For the 50-minute case ChronoRank scans two 50,000-event boundary buckets and merges two complete buckets of only 1,000 keys each. The log aggregates ~166,667 matching events. For the aligned 15-minute case ChronoRank reuses the rank computed at publication. [Benchmark fixture](../../pkg/chronorank/compare_test.go) · [Query planner](../../internal/ring/reader.go) · [Boundary scanner](../../internal/ring/ring.go)
- A second run changes only the synthetic entity population to 100,000 keys across the same 200,000 samples/hour, two observations per key. Each populated base bucket now has 50,000 distinct keys. Five-run medians for ChronoRank and the ordered log, respectively: **1.035 ms vs 0.985 ms** (rolling 5m), **7.866 ms vs 6.030 ms** (rolling 50m), and **47.11 ns vs 2.377 ms** (aligned 15m). Both rolling paths allocated about 1,749,688 bytes per 5m query and 6,992,184 bytes per 50m query. The published aligned lookup and local row traversal used zero allocations. All 100 rows matched in every case. Select just this case with `-bench '^BenchmarkWindowStrategies$/^keys=100000$'`. [Benchmark fixture and assertions](../../pkg/chronorank/compare_test.go)
- The often-cited 11.6 ns/op measures an aligned lookup and length check, whereas the new matched benchmark traverses the returned entries. Reading an immutable Top-K handle, iterating K entries, copying entries, and sending a remote response each have different costs. [Original benchmark](../../pkg/chronorank/bench_test.go) · [Snapshot methods](../../internal/topk/heap.go)

### Inferences

- For rare queries on naturally ordered data or a source that supplies a timestamp index, the log is a credible simpler choice. Out-of-order insertions require sorting/merging/index maintenance, which the baseline excludes. For applications needing only a small number of fixed UTC windows, a single writer plus score maps and published rankings at just those resolutions can avoid raw history entirely. As the fraction of reads hitting aligned snapshots grows, recurring publication work is more likely to pay off. Validate this against the actual read distribution.
- The measured five-minute query took 47% longer with ChronoRank, while the 50-minute query took 35% less time. These ratios apply to these timestamp boundaries, repetition rates and keys. The 15-minute result supports doing the ranking ahead of time. It does not establish that four levels or this implementation outperform every form of caching.
- On the high-cardinality synthetic stream, maintaining full-bucket key totals provides no per-bucket reduction because each key appears only once in each base bucket. The 50m outcome reverses, with ChronoRank taking about 30% more elapsed time than the ordered log. High cardinality can matter as much as read/write ratio. A collector should measure real per-window key repetition before adopting the rolling path for flow-level queries.

### Gaps

- No ingestion or concurrent-writer benchmark of sorted-log late insertion was run. Both fixtures are synthetic. Sustained mixed-workload tails, real key skew and real fabric traces need separate measurements.

## What does the full horizon cost?

### Takeaway

Event rate drives raw record memory and distinct key count drives aggregation and publication work. The public MaxK setting constrains results per bucket.

### Cited Findings

- On a 64-bit Go target with the supported score types, a compact event record contains an 8-byte offset, a 16-byte string header, and an 8-byte score. At a constant admitted rate R, a fully populated day therefore takes at least `32 × 86,400 × R` bytes of raw records alone. Rates of 100, 1,000, 10,000 and 100,000 events/s correspond to **0.26, 2.57, 25.75 and 257.49 GiB** respectively. This excludes strings, maps, pinned generations, partially filled pages and physical bucket alignment. [Event storage](../../internal/ring/ring.go)
- The base ring can hold 97 intersecting quarter-hours. It records every event including repeated keys. All four levels maintain complete per-key writer maps. Dirty buckets clone those maps on the single writer and pass detached copies to the publisher, which ranks them, retains full maps in base buckets for rolling queries, and drops the copied coarse maps after ranking. [Ring storage and publication](../../internal/ring/ring.go) · [Flush loop](../../internal/ring/engine.go)
- One late write in an otherwise clean, high-cardinality historical bucket can trigger a full map clone/re-rank at that level. Late writes spread over many slots can dirty many buckets in a flush. Clean buckets reuse the published views. While a publisher is busy the writer can coalesce periodic ticks, and forced flushes can block it. An old View retains the complete generation it references. [Snapshot lifetime](../../internal/ring/reader.go) · [Freeze and ranking](../../internal/ring/ring.go) · [Backpressure](../../internal/ring/engine.go)

### Inferences

- At 10,000 admitted events/s, a design requiring 24h of data in a single process with a 16 GiB memory budget can be rejected immediately. At smaller rates the payload bound is a feasibility screen; only measurement with realistic key lengths/cardinalities and pinned readers can establish peak RSS. Key-sharding distributes storage but preserves the aggregate payload floor.
- Even at small K, cloning a one-million-key daily map every 100 ms while new events arrive is significant work. Actual numeric throughput depends on load, allocator and GC. A workload dominated by aligned reads can remove this raw-storage cost by changing the design to aligned-only.

### Gaps

- Existing benchmarks contain no full-day wall-clock peak RSS, GC CPU fraction, generation lifetime distribution, or writer tail latency. [Memory/GC trade-offs](https://go.dev/doc/gc-guide)

## Is this ready to power a service?

### Takeaway

Pilot ChronoRank where the embedding service owns recovery, shards by entity, can afford the per-shard working set, and values repeated aligned reads. Persistent state, immediately visible writes, arbitrary-window query tails, or frequent hot five-minute reads materially change the decision.

### Cited Findings

- The write benchmarks rotate their synthetic clock by 15 minutes per 4,096 events, or ~393k retained events per synthetic day. The 2.21 million events/s result includes a synchronous flush every 4,096 writes over 8,192 keys; it does not measure 24h of that event rate, mixed concurrent clients, or latency percentiles. At a real continuous 2.21M/s, the raw one-day data alone would be roughly **5.56 TiB**. [Benchmark and description](../../pkg/chronorank/bench_test.go) · [Recorded medians](../../README.md)
- Admission and publication have different acknowledgments. Raw pointers, pages and totals live only in process. No WAL, checkpoints, event IDs for deduplication, RPC endpoint, routing, replication, or cluster watermark protocol are implemented. Accepted duplicate SUM messages count again. Key-disjoint shard Top-K merging is available. [Engine](../../internal/ring/engine.go) · [Shard helper](../../pkg/chronorank/rank.go) · [Service guidance](../../README.md)
- Lockless and wait-free describe obtaining an already-ranked aligned snapshot. General rolling calls can traverse variable numbers of records, allocate and incur GC work. A flush interval is a target; measure `now-AsOf()` and accepted-event-to-readable latency under load. [Reader paths](../../internal/ring/reader.go) · [Writer/publication coordination](../../internal/ring/engine.go) · [Go GC guide](https://go.dev/doc/gc-guide)

### Inferences

- Before choosing a service: record real ingestion QPS, peak entity cardinality, skew and lateness histogram, query rates by width and alignment, and target p99/freshness, RSS, recovery time and allowable loss. Load a full 24h trace, including at least one rollover and a late burst, then replay the target mixed load. Measure p50/p99 end-to-end reads and acknowledged writes, publish lag, max RSS/GC and rejection count. Check exact returned rows against a direct event scan and recover from a restart/duplicate delivery against the agreed loss and recovery targets.
- Select the simpler candidate that meets those targets on the same trace and deployment budget. For an application that already has durable events or a database, include a direct query there before introducing an additional copy and recovery protocol. If only fixed or five-minute windows matter, test maintaining the requested buckets directly before adopting the four-level hierarchy.

### Gaps

- Traffic mix, SLOs, configured memory budgets, durability requirements and production traces were not supplied. No p99, distributed ingestion completeness, crash recovery, or end-to-end service comparison is established by the current tests.
