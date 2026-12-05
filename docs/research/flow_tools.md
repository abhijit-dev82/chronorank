# Choosing a fabric flow analytics tool

## Which platform answers a live top-talker question?

### Takeaway

Evaluate sFlow-RT if an operator wants the highest current traffic rates on a fabric link or observation boundary, or needs a threshold alert. It receives sFlow directly and provides a flow-definition and live top-flow API. The distributed engine's public license covers research and evaluation. The vendor lists separate production licensing. [Engine](https://sflow-rt.com/) · [Flow definitions](https://sflow-rt.com/define_flow.php) · [License](https://sflow-rt.com/license.php) · [Production licensing](https://sflow-rt.com/download.php)

### Cited Findings

- Definitions select packet fields, sampling-scaled byte rates, and a smoothing interval. The documented definition parameters track 5–20 largest flows and accept smoothing times between 0.2 and 600 seconds. The separate `activeFlows` result limit is a query parameter over the active flow data. [Flow definitions](https://sflow-rt.com/define_flow.php) · [API reference](https://sflow-rt.com/reference.php)
- The API combines data sources using options including max, sum, edge or core. The default cross-data-source aggregation is max. The topology guide uses a leaf/spine example and maps ports to sFlow agent addresses and interface indexes. [Active flows](https://sflow-rt.com/reference.php) · [Topology](https://sflow-rt.com/topology.php)

### Inferences

- A top rate smoothed over 300 seconds represents a different metric from a byte total over a specific past half-open interval. Successive lists of local winners can also omit a flow whose accumulated bytes win the full interval. Define the desired metric and observation boundary before choosing the engine. [Flow parameters](https://sflow-rt.com/define_flow.php)

### Gaps

No comparative collector latency, rank recall, or production pricing was measured. A custom application could persist additional records and implement a different query contract. The API description above concerns the supplied live-flow facility.

## Which platform answers a past five-minute byte-volume question?

### Takeaway

Akvorado with ClickHouse is the first end-to-end open-source option to evaluate for historical flow rankings when its observation timestamp meets the requirement. The project ingests sFlow/IPFIX/NetFlow, enriches the observations, writes to ClickHouse and supplies a UI. Its repository lists AGPLv3. [Akvorado](https://github.com/akvorado/akvorado) · [Architecture](https://github.com/akvorado/akvorado/blob/main/console/data/docs/80-design.md)

### Cited Findings

- Raw flows retain detailed fields. Consolidation can omit IP addresses and ports to control cardinality, and each resolution has a configurable retention. Long aggregate history is insufficient for a full 5-tuple after the raw data expires unless the required dimensions are also retained. [Schema design](https://github.com/akvorado/akvorado/blob/main/console/data/docs/80-design.md)
- The default timestamp is the UDP receive time. Documented alternative timestamp sources refer to NetFlow/IPFIX. A custom sFlow clock normalization policy needs a separate field or preprocessing path. [Input settings](https://github.com/akvorado/akvorado/blob/main/console/data/docs/50-configuration.md)
- The maintainer demonstrates weighted byte sums in ClickHouse. Akvorado's changelog identifies sFlow `Bytes` as layer-3 length. Byte totals should use a consistent length definition across platforms. [Worked SQL example](https://vincent.bernat.ch/en/blog/2023-akvorado-ddos-flowspec) · [Akvorado changelog](https://github.com/akvorado/akvorado/blob/main/console/data/docs/99-changelog.md#172---2023-02-12)

### Inferences

For one observation scope and a retained detailed interval, filter raw rows on `TimeReceived >= start AND TimeReceived < end`, group by directional source/destination address, protocol and ports, and order by `sum(toUInt128(Bytes) * SamplingRate) DESC` with a deterministic tie-break. This ranks the stored sampled estimates. Compare at the same timestamp resolution and with the same L2/L3 definition. Preserve tenant or tunnel context when private addresses overlap. [Example input fields](https://www.akvorado.net/) · [Schema](https://github.com/akvorado/akvorado/blob/main/console/data/docs/80-design.md)

### Gaps

No replay from this fabric was supplied. The available switch fields, L2/L3 counting scope, capture loss, real sample rates, load, time error around bucket boundaries and required drilldown retention remain to be measured.

## What does the Go library add?

### Takeaway

ChronoRank can answer repeated rankings over normalized observations inside an existing Go process. The calling system must decode, weight and assign timestamps, preserve the observation scope, and replay retained data on restart. A clock adapter can also feed ClickHouse if custom exporter timing is the only unmet requirement. [Engine contract](../../README.md) · [sFlow v5 datagram](https://sflow.org/SFLOW-DATAGRAM5.txt)

### Cited Findings

- sFlow v5 datagram uptime measures milliseconds since boot near transmission time, and subagents can track an independent clock. The datagram supplies no universal absolute time for the packet observations. [sFlow v5](https://sflow.org/SFLOW-DATAGRAM5.txt)
- ChronoRank calculates aligned 15-minute and longer ranks from a published snapshot. A five-minute request uses a rolling query and evaluates partial 15-minute buckets. Its score sums are publication-consistent for the accepted inputs. [ChronoRank query semantics](../../README.md)

### Inferences

Trial the durable collector with the same weighted observations first. Add ChronoRank if measured repeated queries or in-process read requirements justify duplicate state and the service can replay on restart. An uptime adapter, on its own, does not justify the ranking engine. [Akvorado input controls](https://github.com/akvorado/akvorado/blob/main/console/data/docs/50-configuration.md) · [ChronoRank](../../README.md)

### Gaps

The available package benchmark stops at in-process Go calls. It does not measure sFlow decode, ClickHouse or sFlow-RT on the same fabric traffic.
