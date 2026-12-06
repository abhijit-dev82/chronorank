# Sizing multi-tenant flow rankings

Size each ranker replica from the samples it admits, the number of distinct flow keys it sees per tenant, and the windows it publishes. A tenant with a million active flows can cost more than a hundred tenants with a thousand flows each. The figures below cover the ranking process. The sFlow decoder, database, Kafka, and API serialization have their own costs.

## Worked case for 1,000 tenants

**For 407,812 admitted flow samples every 15 minutes across 1,000 tenants, start the four-hour minute-aligned ranker pilot at 2 vCPU and 2 GiB per full replica.** The observed interval averages 453.12 samples/s. If that rate holds for four hours, the ranker receives 6,524,992 samples. An even split averages 27.19 samples per tenant per minute. The peak rate and distribution across actual tenants remain unknown.

In the four-hour `MinuteRanker` benchmark, four recurring flows per tenant used about **131 MiB peak RSS** with or without 94-byte flow metadata. With four new flows per tenant per minute (960,000 distinct keys over four hours), median peak RSS rose from **370 MiB to 706 MiB** when metadata was enabled. Live heap rose from **171 MiB to 353 MiB**. These measurements cover one ranker publishing per-tenant boards. The example service also maintains an all-tenant board. [Workload, results and reproduction](benchmarks.md#four-hours-and-1000-tenants)

The historical sizing prototype used that same record count, with 1,000 evenly active tenants and 5m, 15m, 1h and 4h Top-100 boards published once per minute. A board with fewer than 100 flows returns all its active flows. Each row below is a separate synthetic run on an Apple M4 Pro, Go 1.24.4, with `GOMAXPROCS=2` and `GOMEMLIMIT=1GiB`. Each run filled 240 minutes of state, measured the next 30 simulated minutes, and checked rankings against a full sort for the first and last tenant at every window size. [Sizing probe](../cmd/benchmarks/prototype/main.go)

| Flow identities at the supplied rate | Distinct tenant-flow pairs over 4h | Live heap after GC | Peak process RSS | CPU time per simulated minute |
| --- | ---: | ---: | ---: | ---: |
| Same 4 flows per tenant throughout | 4,000 | 62 MiB | 90 MiB | 1.5 ms |
| 4 new flows per tenant every minute | 960,000 | 140 MiB | 275 MiB | 35.3 ms |
| Every sample introduces a new flow | 6,524,992 | 607 MiB | 982 MiB | 126 ms |

The prototype’s every-sample-new run left approximately 2× headroom in a 2 GiB allocation. Measure that churn profile on the production ranker before relying on this margin. The 2 vCPU allowance provides room for bursts and replay. These measurements cover in-order, already decoded IPv4 samples and one published generation of results at a time. Replay against the target hardware with actual flow keys, tenant skew, lateness, concurrent readers, and peak input to establish the production allocation. If a restart must catch up four hours in 15 minutes with ongoing live ingest, the database or Kafka path must deliver roughly **7,703 samples/s** through consumption and application at this observed average.

```sh
GOMEMLIMIT=1GiB go run ./cmd/benchmarks/prototype -tenants=1000 -samples-per-15m=407812 -flows-per-tenant-minute=4
GOMEMLIMIT=1GiB go run ./cmd/benchmarks/prototype -tenants=1000 -samples-per-15m=407812 -flows-per-tenant-minute=4 -churn
GOMEMLIMIT=1GiB go run ./cmd/benchmarks/prototype -tenants=1000 -samples-per-15m=407812 -unique-per-event
```

With its default ring periods, the raw-event `Engine` accepts `Config.Retention` in 15-minute increments up to 24 hours. Explicit `Config.Periods` allow whole-minute retention up to the same limit. At this rate, four hours contain **199 MiB** of raw record payload. The 24-hour default retains 39,149,952 observations, with **1.17 GiB** of raw record payload before page rounding, flow keys, score maps, snapshots and GC.

## Convert fabric traffic to samples

Use the measured rate of admitted **flow samples**, including any intentional duplicate observations from different sampling points. If only traffic counters are available, estimate each observation point's samples/s as `observed bits/s ÷ (8 × average frame bytes × sampling divisor)`, then sum across points. The traffic counter and mean frame length must refer to the same layer. At 100 Gb/s of actual observed ingress traffic, an 800-byte mean frame and 1:1,000 sampling yield approximately **15,625 samples/s**, or **225 million samples in four hours**. Link capacity, packet rate, and sample rate are different quantities. [sFlow packet sampling](https://sflow.org/packetSamplingBasics/)

## Minute-aligned SUM profile

For per-tenant Top-100 boards at 5, 15, 60 and 240 minutes, retain one per-flow sum per tenant per minute, maintain running totals per tenant and window, and publish once per minute. The shipped `MinuteRanker` applies late writes to retained minutes and supports publishing the revised rankings for the same end time. The host service owns recovery and replay. The sizing prototype exercises in-order inputs at completed minute boundaries, with packed 16-byte IPv4 flow keys and positive scores.

Three kinds of retained data drive memory usage.

- Minute maps hold the sum of distinct **(tenant, flow, minute)** combinations across the last 240 completed minutes, plus the open minute as it fills.
- The four running-total maps hold the distinct **(tenant, flow)** keys in each of the four windows. Traffic that moves to new flows each minute makes these maps much larger.
- Published snapshots hold up to `100 × 4 × active tenants` entries per generation. Keys, map storage, and overlapping generations also consume memory. Raw records are unnecessary for this minute-aligned SUM model.

For example, if the tenant population introduces **100,000 distinct flows each minute** and none recur in later minutes, the minute maps retain 24 million entries. The running-total maps retain another 32 million across the four windows. At 16 bytes for the packed IPv4 flow key plus 8 for its score, those entries alone represent **1.25 GiB** before hash-table overhead, spare capacity, snapshots, or GC. Longer IPv6 or application keys change that calculation.

CPU depends on admitted samples, unique keys entering and expiring from each window, and how often all active keys are scanned to publish a ranked snapshot. A dashboard reader can reuse the published result. When using a different publication frequency, account separately for ingestion and ranking. CPU-seconds per simulated minute divided by 60 gives average occupied cores for the measured work. Peak publication latency and contention need a replay on the target machine.

### Historical prototype measurements

The prototype maintained 32 equally sized tenants and published 128 Top-100 boards each minute. These are medians from three fresh processes per row on an Apple M4 Pro, Go 1.24.4, darwin/arm64, `GOMAXPROCS=2`, with a 280 MiB Go soft memory limit. Each process warmed 240 simulated minutes, measured the next 30, and compared two tenants' results in every window with an independent full sort. CPU is process user plus system time per simulated minute. Peak RSS is the process high-water mark through the measurement, and includes the warmup. The hot path aggregates already decoded observations and uses a packed IPv4 key. [Sizing prototype](../cmd/benchmarks/prototype/main.go)

| Samples/s across all tenants | Distinct tenant-flow keys per minute | Distinct over 4h | Live heap after GC | Peak RSS | CPU time per minute |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2,048 | 4,096 recurring | 4,096 | 50 MiB | 71 MiB | 2.5 ms |
| 2,048 | 4,096 new each minute | 983,040 | 124 MiB | 155 MiB | 16.6 ms |
| 15,625 | 16,384 recurring | 16,384 | 204 MiB | 256 MiB | 15.2 ms |

For a pilot matching the last row, start with **2 vCPU and 1 GiB per ranker replica**. This provides about four times the measured process peak and CPU headroom for bursts. It is a trial allocation for minute-aligned, in-order ranking. The experiment excludes UDP/queueing, sFlow decoding, late corrections, database/Kafka replay, API serialization and overlapping client-held generations. The production minute ranker supports opaque string keys and uses its own storage layout. Its measured 1,000-tenant fixtures are documented separately. [Production minute benchmarks](benchmarks.md) Validate the pilot at actual tenant skew and the required recovery speed before choosing a production allocation.

```sh
GOMEMLIMIT=280MiB go run ./cmd/benchmarks/prototype
GOMEMLIMIT=280MiB go run ./cmd/benchmarks/prototype -churn
GOMEMLIMIT=280MiB go run ./cmd/benchmarks/prototype -samples-per-second=15625 -flows-per-tenant-minute=512
go run ./cmd/benchmarks/raw
```

## Raw-event engine

The raw-event `Engine` retains timestamped records for arbitrary rolling endpoints. Its retention defaults to 24 hours. Set `Config.Retention` to `4 * time.Hour` to shorten the storage horizon to four hours while continuing to serve narrower queries. Every retained sample requires 32 bytes of raw record payload on 64-bit systems, plus key contents, mutable and published maps, and query scratch space. For the illustrative 15,625 samples/s fabric, four hours of raw records alone would occupy **6.71 GiB**. At 24 hours the floor is **40.23 GiB per full copy**. These figures apply to raw retention, separately from the minute-aggregation prototype. [Storage implementation](../internal/ring/ring.go)

The historical raw-engine probe used a separate engine per tenant, 16 tenants, 4,096 reused string keys per tenant, Top-100, and one observation per key in each of 16 quarter-hours. Across three fresh processes, after 1,048,576 observations and a flush, the median live heap after GC was **167 MiB**. Peak RSS through rolling queries and repeated publications was **339 MiB**. With batched input, admission used **0.296 CPU-seconds** in total. A write plus flush for one already populated tenant took **0.994 ms of CPU**. An arbitrary-ended four-hour read used **2.08 ms of CPU per tenant query**. Publication was explicit in this test. At the library default of 100 ms, the number of tenants with dirty maps at each tick is important. This probe measured a four-hour fill at the 24-hour default. [Raw-engine probe](../cmd/benchmarks/raw/main.go)

## Production sizing inputs

Extract peak admitted samples/s, distinct flow keys per tenant per minute, and the four-hour unique count from the existing flow database. Keep the busiest tenant visible in these figures. Test with the real key representation, publication cadence, expected query fan-out, and overlapping readers. If every replica processes the entire fabric, budget a full copy per replica. For partitioned deployments, budget each worker for its assigned tenants including the busiest one.

During a four-hour restore, a 15-minute catch-up target while live traffic continues requires a gross rate of at least **17 times** live throughput under a constant arrival rate. At 15,625 samples/s that's about **266,000 samples/s**, including new arrivals. Measure read, decode, apply, and publish together before assigning resources for recovery. Follow peak RSS, CPU-seconds, p99 publication lag and dropped samples during normal operation and recovery. [Recovery design](evaluation.md#restore-four-hours-from-the-database-then-follow-kafka) · [Go memory and GC](https://go.dev/doc/gc-guide)
