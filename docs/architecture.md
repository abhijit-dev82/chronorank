# How ChronoRank ranks events

ChronoRank has two entry points. Use `Engine` for aligned leaderboards and rolling queries whose endpoints can fall anywhere within a minute. Use `MinuteRanker` to serve frequently requested windows such as the last 5 or 15 completed minutes across many tenants. The embedded grouped ranker also supports an optional per-key event index for millisecond range and point queries. The legacy gateway reads minute-aligned windows from either worker backend. [Exact window storage and measured costs](millisecond-windows.md)

## From ring updates to a scope’s Top-K

![Three concentric rings cover four hours. A 10:17 sample updates slots 27, 9 and 4. The query reads the aligned 15m slot or combines four 5m buckets for a rolling Top-K.](ring-ranking.svg)

This example uses `-engine rings -retention 4h -periods 5m,15m,30m`. Read the wheel clockwise from 08:00 UTC. The outer ring has 48 five-minute slots, the middle ring has 16 fifteen-minute slots, and the inner ring has eight thirty-minute slots. The writer adds the 10:17 contribution directly to slots **27, 9 and 4**. The rows beside the wheel expand 10:00–10:30 to show how those slots line up. Each warm replica maintains its own hierarchy for each active tenant and one for all tenants. [Full-size diagram](ring-ranking.svg) · [HA worker deployment](ha-query.svg) · [Ring writes and publication](../internal/ring/ring.go)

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

![Two Helm query pods reach eight workers across east and west. A warm sibling serves the original pinned read after east loses a worker. A separate cutover transfers east P1 and P3 from b to c at epoch 2 while west serves epoch 1.](ha-query.svg)

### Pin the interval and both revisions

The managed Helm release runs two query pods, four worker StatefulSets with two replicas each, and an archiver per scope. The HTTP query Service sends each request to one gateway. Both gateways share the PostgreSQL registry, including its signing key, ownership manifests, certificates and ready replica leases. Each worker independently consumes all four partitions of its scope’s Kafka topic and ranks the keys that its manifest assigns to its owner. The archiver persists the observations and exclusive partition offsets in PostgreSQL. [Full-size HA diagram](ha-query.svg) · [Default Helm values](../charts/chronorank/values.yaml)

| Scope and topic | Active epoch | P0 and P2 | P1 and P3 |
| --- | ---: | --- | --- |
| east · `east-metrics` | 1 | owner a | owner b |
| west · `west-metrics` | 1 | owner d | owner c |

Pod 1 handles `POST /v2/handles` for east and west over one UTC millisecond, for example **[10:15:05.123Z, 10:15:05.124Z)**. A sample at the start counts. A sample at the end belongs to the next interval. Pod 1 signs **H0** with that interval and each scope’s certified revision, ownership epoch and logical membership generation. **E42** and **W17** are illustrative names for the initial east and west revision IDs. Each certificate fixes the topic, exclusive offsets, metric and event-time coverage for its scope. Either pod can serve H0 while its pins are valid. [Handle API and expiry](multi-scope-reads.md)

### Replay the same Top-2 and single-key reads through worker loss

1. The client asks pod 1 for the Top-2 in group `blue` using H0. The gateway calls the owners over gRPC and merges one board per owner within each scope. East returns **iris 30, amber 19**. West returns **amber 24, iris 21**. A point lookup for `pine` hashes to P1 in both topics, so it visits only east/b and west/c. The scores are **3** and **7**, both below their scope’s Top-2 cutoff.
2. A late east observation adds 100 to `pine` inside the pinned interval. East publishes E43 in the same ownership epoch. A fresh handle **H1** sees east **pine 103, iris 30** and the same west W17 board.
3. The Helm test deletes east/b replica 0 after replica 1 has caught up, then waits for replica 1 to be the sole ready sibling. The client repeats both H0 reads through pod 2. It selects east/b replica 1 with the original east E42 pin. Both boards, both point scores and the revision IDs match the original responses. The test compares the entire responses before and after the failure. [Helm acceptance test](../examples/ha/test-helm.sh)

A gateway can also retry a transient gRPC failure against another ready replica of the same owner with the original request. A worker that lacks the pinned view in memory can restore a compatible PostgreSQL checkpoint, replay the remaining archived records up to the certificate’s offsets and apply the requested millisecond bounds. If no compatible checkpoint exists, it can replay the retained archive. Before returning results, the gateway checks the pins against current registry state. [Replica retries](../services/internal/query/ha_test.go) · [Cold checkpoint recovery](cold-recovery.md)

### Move east P1 and P3 to a new owner

1. **Stage.** A Helm upgrade keeps east epoch 1 serving and starts epoch 2 workers for a and c. The east topic and partition numbers stay fixed. The first registration of the new logical owner c changes east’s membership generation, which can already invalidate the east member of an older handle.
2. **Activate.** The operator captures an exclusive offset for every east partition and waits for candidate owners to cover that barrier. The test checks both warm replicas of each candidate owner. `rankownership` then checks the expected active epoch and activates east epoch 2 in PostgreSQL. P0/P2 stay with a, and P1/P3 move from b to c. West keeps its epoch 1 map and its W17 certificate.
3. **Promote and resolve.** Helm removes the east epoch 1 worker sets. After publishing a certificate for east epoch 2, the client resolves a new handle **H2**. Its `pine` lookup reaches **east/c** and **west/c** at their respective pins and returns **103** and **7**. Its per-scope Top-2 boards match H1. A request using an invalidated east pin reports an incomplete handle read. [Ownership cutover and retirement](../charts/chronorank/README.md#move-partitions-while-the-service-is-running) · [Member statuses](multi-scope-reads.md#replay-a-handle)
