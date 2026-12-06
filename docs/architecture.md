# How ChronoRank ranks events

ChronoRank has two entry points. Use `Engine` for aligned leaderboards and rolling queries whose endpoints can fall anywhere within a minute. Use `MinuteRanker` to serve frequently requested windows such as the last 5 or 15 completed minutes across many tenants. The embedded grouped ranker also supports an optional per-key event index for millisecond range and point queries. The legacy gateway reads minute-aligned windows from either worker backend. [Exact window storage and measured costs](millisecond-windows.md)

## From ring updates to a scope’s Top-K

![Three concentric rings cover four hours. A 10:17 sample updates slots 27, 9 and 4. The query reads the aligned 15m slot or combines four 5m buckets for a rolling Top-K.](ring-ranking.svg)

This example uses `-engine rings -retention 4h -periods 5m,15m,30m`. Read the wheel clockwise from 08:00 UTC. The outer ring has 48 five-minute slots, the middle ring has 16 fifteen-minute slots, and the inner ring has eight thirty-minute slots. The writer adds the 10:17 contribution directly to slots **27, 9 and 4**. The rows beside the wheel expand 10:00–10:30 to show how those slots line up. Each warm replica maintains its own hierarchy for each active tenant and one for all tenants. [Full-size diagram](ring-ranking.svg) · [Placement inside an HA worker](ha-query.svg) · [Ring writes and publication](../internal/ring/ring.go)

For the query ending at 10:32 UTC, shard 1 sums A’s contributions at 10:17 and 10:26 to get 9. B contributes 8 at 10:31. On shard 2, C contributes 10 at 10:21 and D contributes 5 at 10:25. Each key belongs to exactly one shard in the scope. The gateway takes C from shard 2, then A from shard 1, and returns those two entries. For an aligned 15-minute query ending at 10:30, B’s 10:31 contribution falls outside the interval and shard 1 reads A’s score of 9 directly from its cached slot. [Window lookup](../internal/ring/reader.go) · [Shard merge](../internal/topk/heap.go)

## From a raw event to an aligned leaderboard

Suppose an engine retains four hours and uses `SUM` with its default ring periods. At 10:07 UTC, key `red` contributes 6. One writer adds 6 directly to the key's score in **each** of three UTC buckets. Each level can therefore publish its own exact ranking, even when many small contributions add up to a winner across the longer bucket.

```mermaid
flowchart TD
    W["Writer receives red +6 at 10:07 UTC"]
    W --> Q["15m slot 8 · 10:00–10:15<br/>Update scores and append event"]
    W --> H["1h slot 2 · 10:00–11:00<br/>Update scores"]
    W --> F["4h slot 0 · 08:00–12:00<br/>Update scores"]
    Q --> C["Flush freezes dirty slots<br/>and shares clean bucket views"]
    H --> C
    F --> C
    C --> P["Publisher selects and orders Top-K<br/>for each changed slot"]
    P --> A["One atomic pointer swap<br/>publishes all levels together"]
    A --> X["Aligned query<br/>Return the slot's sorted snapshot"]
    A --> Y["Rolling query<br/>Read totals and clipped edge events"]
```

Each level has a fixed array of primary slots and one overflow slot. For period `p` in seconds, the UTC bucket number is `floor(epoch_seconds / p)`. Its slot index is that number modulo the level's primary-slot count, and its `window_start` is the bucket number multiplied by `p`. Readers check the timestamp tag before using the slot. [Ring implementation](../internal/ring)

![Three levels of primary slots and their overflow buckets at 14:07 UTC](ring-layout.svg)

| Retention | 15-minute slots | 1-hour slots | 6-hour slots | Full-retention slots | Extra overflow slots |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 hours | 16 | 4 | — | 1 × 4h | 3 |
| 24 hours (default) | 96 | 24 | 4 | 1 × 24h | 4 |

Each period has `ceil(retention / period)` primary slots. With default periods, choose retention in 15-minute increments up to 24 hours. At construction, applications can choose the exact levels to maintain with `Config.Periods`. For example, this configuration retains four hours and precomputes three aligned boards.

```go
cfg := chronorank.Config{
    Retention: 4 * time.Hour,
    Periods:   []time.Duration{5 * time.Minute, 15 * time.Minute, 30 * time.Minute},
}
```

| Configured period | Primary slots | Bucket receiving an event at 10:17 UTC |
| --- | ---: | --- |
| 5m | 48 | 10:15–10:20, including the raw event |
| 15m | 16 | 10:15–10:30 |
| 30m | 8 | 10:00–10:30 |

The list must be strictly increasing in positive whole minutes, with each period at most the retention. Custom retention can be any whole number of minutes from 1 through 1,440. The first period determines where timestamped events are stored and where the per-bucket event limit applies. Each additional period costs one score update per write and one extra level of storage. In this example, `Aligned(at, 30*time.Minute)` loads a precomputed result, while `Rolling(end, 4*time.Hour)` can still cover the entire retained interval.

**Who owns the data?** Only the writer mutates the slot's score map. At a flush it copies dirty maps and seals the visible length of each base bucket's event log. The publisher can then scan each changed map while the writer accepts more events. For a slot with M distinct keys, a bounded min-heap selects K winners in O(M log(K+1)) time. The publisher orders those winners by descending score, then ascending key for ties. A reader loads one immutable generation with one atomic pointer read. Aligned lookup is O(1) and allocates nothing. Base bucket views also retain complete scores and event logs for rolling queries.

**What happens on wrap?** At 14:07 the four-hour horizon begins at 10:07. Both the 10:00 and 14:00 quarter-hours map to slot 8. The newer quarter-hour occupies the primary slot and the still-retained older one occupies overflow. A late 10:09 event still updates the 10:00 bucket. Once the cutoff reaches 10:15, the writer can clear and reuse that score map and release its event pages. A reader holding an earlier generation can finish using its immutable view.

## A rolling query with two partial buckets

Take these six events from one UTC day and a published view as of 10:33. The aligned 15-minute bucket containing 10:07 gives **blue 9, red 6**. A 30-minute rolling query ending at 10:32 covers **[10:02, 10:32)** and gives **red 9, blue 8**.

| UTC bucket | Events | Contributions to the rolling query |
| --- | --- | --- |
| 10:00–10:15 | 10:01 blue +9, 10:07 red +6 | Scan the left edge. Include red +6. |
| 10:15–10:30 | 10:16 blue +7, 10:28 red +3 | Use the complete bucket's scores. Include blue +7 and red +3. |
| 10:30–10:45 | 10:31 blue +1, 10:32 red +20 | Scan the right edge. Include blue +1. The event exactly at 10:32 falls outside this window. |

The rolling reader merges scores for **every key** in complete base buckets, adds the events inside the clipped edges, and selects Top-K from those totals. A key below K in several buckets can still win overall. Work scales with the distinct keys in complete buckets and the events in up to two boundary buckets. When the requested interval exactly matches an aligned bucket, the reader can return its cached Top-K.

## How the gateway serves 5-minute and 15-minute rankings by scope

The default worker backend uses a sparse table indexed by UTC minute. Each minute contains scores by group and key. In the flow example a sample updates its tenant group and an all-tenant group for its shard. For integer `SUM`, publishing the next minute adds entering minute totals and subtracts expiring totals for each configured width. Late writes to retained minutes are incorporated at publication. `MAX` and floating-point `SUM` rebuild from the retained minute aggregates. One atomic swap exposes all group and window rankings for the same exclusive end time. [Minute aggregation](../internal/minute) · [Flow worker](../examples/flowrank)

With `-engine rings`, the worker maintains the configured physical ring hierarchy for each active tenant and a separate hierarchy for all-tenant shard totals. The service assigns each event to its UTC minute for the legacy board API. Publication flushes every group at the same logical minute and swaps one pointer to the set of pinned views. A window matching an aligned bucket returns its cached board. Other windows merge complete base buckets and clip the edges at read time. After a group's final event falls outside retention, publication releases its engine and goroutines. This backend retains event records and runs a writer and publisher per active group. [Worker implementation](../examples/flowrank/cmd/flowrank/boards.go)

### Legacy v1 routing

```mermaid
flowchart TD
    G["Gateway selects workers for scope fabric-a<br/>15m ending at 10:32 UTC"]
    C["Client"] -->|"HTTP GET /v1/top"| G
    G -->|"gRPC TopK"| A["Worker A<br/>Published Top-K for 10:17–10:32"]
    G -->|"gRPC TopK"| B["Worker B<br/>Published Top-K for 10:17–10:32"]
    A -.->|"Register scope + shard ID, renew lease"| G
    B -.->|"Register scope + shard ID, renew lease"| G
    A --> M["Check both end times and merge<br/>sorted lists with a max-heap"]
    B --> M
    M --> R["One Top-K for fabric-a"]
```

At 10:32:40 the gateway requests the completed window **[10:17, 10:32)** from each worker in the requested scope. Supplying a tenant selects that tenant's group on each worker. The default backend answers from precomputed boards. The gateway requires every worker to return the pinned minute and returns an error if one cannot serve it. Exact merging requires every contribution to a given ranked key in that scope to reach the same worker, including contributions from different tenants when querying the all-tenant board. [Query gateway](../services/cmd/rankquery) · [Worker RPC](../services/api/worker/v1)

In registration mode, the gateway persists the set of expected shard IDs. Each worker renews a lease for its address, process instance and readiness. With a shared PostgreSQL registry, every query pod reads the same logical shards and eligible replicas. It pins the query minute, retries a transient failure on another replica of the same shard, and admits one board per shard into the merge. A final registry read verifies the logical membership and the contributing instances. A leaderboard needs at least one ready replica of every expected shard. Explicit retirement shrinks its membership. Single-gateway file registration admits one worker per shard, and static mode reads the expected addresses at startup. [Worker registration lifecycle](../examples/flowrank/README.md#register-workers-automatically) · [HA topology and query trace](ha-query.svg) · [HA deployment and failover](../examples/ha/README.md)

## Managed query consistency

A minute publisher detaches the changes to closed buckets, then releases the writer lock. A writer arriving during ranking starts a new patch and can look up the previous aggregate in the frozen patch or base bucket. The publisher builds whole-group score tables, selects the winners and swaps one immutable generation. Pinned readers keep the scores, metadata, watermark and revision from that generation. A same-minute correction appears in the next publication.

![A signed read handle pins east E42 and west W17 for a one-millisecond interval. The Top-2 query retries east shard B on a replacement worker that restores a PostgreSQL checkpoint. A later lookup reaches only the owner of pine in each scope.](ha-query.svg)

### Pin the interval and both revisions

The client sends `POST /v2/handles` through the HTTP query Service. Pod 1 asks the shared PostgreSQL registry for a certificate in each scope covering **[10:15:05.250Z, 10:15:05.251Z)**. Both certificates end at 10:16:00Z and their source watermarks cover the requested end. An observation at .250Z counts. One at .251Z falls in the next millisecond.

| Scope | Revision | Ownership epoch | Membership generation | Exclusive Kafka offsets (P0, P1, P2, P3) | Partition owners |
| --- | --- | ---: | ---: | --- | --- |
| east | E42 | 7 | 12 | 120, 248, 60, 80 | A owns P0/P2, B owns P1/P3 |
| west | W17 | 3 | 8 | 90, 110, 70, 50 | D owns P0/P2, C owns P1/P3 |

Pod 1 signs handle **H** with the common interval and each scope’s revision, epoch and membership generation. E42 and W17 are short labels for the two immutable revision IDs. Each ID binds its own topic, offsets, metric, coverage, watermark and expiry. The scopes publish independently. H can be reused through either query pod until the earliest member expires. Each logical shard has two warm replicas that independently consume the scope’s Kafka topic, validate key placement and accumulate the keys their manifest assigns to them. [Full-size HA diagram](ha-query.svg) · [Handle API](multi-scope-reads.md) · [Partition ownership](../services/ownership/README.md)

### Top-2 through a replacement worker

1. The client sends `GET /v2/handles/top?handle=H&k=2` to pod 2 through the Service. Pod 2 verifies H and visits east, then west. Within each scope it calls every distinct shard owner over gRPC using that scope’s pinned revision and epoch and the original millisecond bounds.
2. East A0 returns **amber 19, moss 11** at E42. B0 fails. Pod 2 keeps A0’s reply and retries east B at E42 on B1, a ready replacement instance with an empty certified-view cache.
3. B1 loads the E42 certificate from the registry. In the PostgreSQL sample archive it finds an E41 checkpoint for east B with the same 10:16:00Z publication end and exclusive offsets **[120, 240, 60, 80]**. B1 verifies the checkpoint checksum, layout and source position. It checks the archive cursors and replays eligible records at P1 offsets **[240, 248)** in a repeatable-read transaction. With the three other offsets and the publication end unchanged, there is no further delta. B1 publishes its reconstructed view with E42’s watermark, applies the exact millisecond bounds and returns **iris 30, cedar 14**.
4. In west at W17, C0 returns **iris 21, cedar 16** and D0 returns **amber 24, moss 8**. For each scope the gateway validates the replies’ bounds, revision, projection and contributor identity, rechecks leases and merges one contribution per logical shard. It returns separate boards for **east (iris 30, amber 19)** and **west (amber 24, iris 21)**.

### Single-key lookup after a correction

East publishes E43. The client sends `GET /v2/handles/point?handle=H&key=pine` through the Service to pod 1. The gateway reads E42 and W17 from H. The normalized key `pine` hashes to P1 in each four-partition topic. Pod 1 therefore calls **east B1 at E42** and **west C0 at W17**. B1 can reuse the E42 view it just reconstructed. Each worker looks up the key in its pinned millisecond index, including keys below the Top-2 cutoff. The HTTP response reports `found=true` for each scope, with **east 3** and **west 7**.

Before returning either multi-scope response, the gateway checks both ownership epochs, logical membership generations and member expiries together on the writable registry. A change that invalidates a member makes the handle read incomplete. A worker lacking a compatible checkpoint can rebuild the same revision from retained samples. Failure to establish the requested cut produces an explicit error for that scope. [Certified query failures](certified-queries.md) · [Worker checkpoint recovery](cold-recovery.md)
