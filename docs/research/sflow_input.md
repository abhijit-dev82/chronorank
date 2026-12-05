# sFlow v5 input semantics

## What time and identity should the adapter use?

### Takeaway

Record a defined UTC event timestamp before ranking. The base v5 datagram carries relative export uptime and can contain multiple samples.

### Cited Findings

- V5 transmits an agent address, sub-agent ID, per-sub-agent datagram sequence number, and an unsigned 32-bit uptime measured in milliseconds since boot at approximately transmission time. Uptime values may differ between sub-agents. The standard packet flow sample has no absolute packet timestamp. An agent can batch samples and must dispatch a sample within one second, before network or collector delay. The uptime field cycles every 2^32 milliseconds, about 49.71 days. [Datagram XDR](https://sflow.org/SFLOW-DATAGRAM5.txt) · [V5 specification §4](https://sflow.org/sflow_version_5.txt)
- The sample pool counts all packets eligible for sampling. Sample sequence/pool resets are linked. The sample drops counter covers detected resource-related loss at the agent, and an agent unable to detect drops may report zero. Flow-sample sequence numbering belongs to a sampling instance, which matters when multiple instances share a source. [Datagram XDR](https://sflow.org/SFLOW-DATAGRAM5.txt) · [Errata](https://sflow.org/developers/errata.php)

### Inferences

- For arrival-time windows, assign UTC at receive time and describe the scope. To estimate source export times, anchor extended uptime to a known boot epoch or collector UTC at receipt, accounting for transit delay, and keep per-agent/sub-agent state. Track sequence progression and receipt chronology when detecting wraps, reboots, replayed datagrams and reordering. A single smaller uptime is insufficient evidence of reboot. Persist the timestamp, original metadata, and restart epoch used in normalization for replay. This cannot recover individual packet times that were never exported.
- Count gap, duplicate and reorder rates on each identified datagram stream. Distinguish capture-to-receiver loss from sampler hardware/agent drops. Preserve per-instance sample sequence metadata and sampled-data-source identity. Deduplicate retransmitted copies before SUM. The engine's publication watermark tracks its processing clock; UDP gaps and stragglers mean neither that timestamp nor a successful Flush certifies input completeness.

### Gaps

- No representative switch datagrams, timestamps from a separate synchronization source, measured network delays, or deployment replay policy were supplied.

## What score corresponds to network traffic?

### Takeaway

Use explicit score units. One flow sample describes one packet observation, potentially via several flow records. Estimated packet and byte contributions depend on the sampling rate actually reported for that sample.

### Cited Findings

- Random sampling averages one observation per N eligible packets. The flow sample includes its sampling rate and an array of records describing the sampled packet. The sampling analysis distinguishes sample count, estimated population counts and estimated byte totals. Smaller classes, short intervals and varying frame sizes can yield substantial uncertainty. [Packet sampling analysis](https://sflow.org/packetSamplingBasics/) · [Flow-sample format](https://sflow.org/SFLOW-DATAGRAM5.txt)
- Raw packet-header data records carry original frame length, stripped bytes and captured header bytes separately. L2 frame length includes FCS octets and excludes framing bits, subject to hardware's reporting limitations. Separate decoded IP records report IP length. [Standard flow records](https://sflow.org/SFLOW-STRUCTS5.txt)

### Inferences

- For observation count emit `1`; for estimated packets emit the reported rate `N`; for estimated bytes of an L2 frame emit `N × original_frame_length` using checked arithmetic. For example, one 1,500-byte L2 sample at 1:1,000 contributes 1 observation, an estimated 1,000 packets or an estimated 1,500,000 L2 bytes, depending on the metric. Preserve raw sample counts and sampling rates for quality checks. Frame bytes and IP bytes are different measurements. Captured header length describes truncation, and adding stripped bytes to an already-original frame length can double-count encapsulation. Counters from periodic interface polling have different semantics from packet samples.
- A directional IP flow key can encode address family, source and destination addresses, protocol, and available source/destination ports with unambiguous field encoding and defined unknown/fragment handling. Preserve source/destination ordering; for top source talkers group by source address, for conversations specify direction policy. Include tenant/VRF or exporter/interface where the measurement scope requires it. Separate ranking engines or metric namespaces keep bytes, packets and sample counts distinct.

### Gaps

- Define byte layer, treatment of incomplete keys, sampler configuration, topology scope and handling of counter-only exports from the actual fabric.

## What service claim is justified?

### Takeaway

The ranking engine can exactly aggregate normalized observations within supported numeric range. Its answer inherits sampling uncertainty, the timestamp policy and the observation scope.

### Cited Findings

- Reference sFlow-RT supports topology-aware aggregation across edge access ports for traffic entering a fabric. Summing observations from every hop can count traffic at multiple points. [Topology-aware aggregation](https://sflow-rt.com/topology.php)
- Sample-count precision changes with the number of observations for a class. The sampling analysis shows large relative errors on small groups in short windows. [Packet sampling analysis](https://sflow.org/packetSamplingBasics/)

### Inferences

- Distinguish a per-interface traffic leaderboard from a network-wide unique-traffic estimate. For a whole-fabric ingress total, restrict it to a boundary such as access-edge ingress. Transport-level deduplication does not fix repeated observations along the route.
- Verify exact aggregate/Top-K equality for identical accepted normalized samples, then separately evaluate whether sFlow sampling recovers known top talkers from a reference packet trace. Measure Top-K overlap and rank reversals near the cutoff under realistic per-interface sampling and loss. Replay late and duplicate UDP, clock rollover/reboot, missing or truncated headers, rate changes and mixed source scopes. The generic core only needs timestamp/key/score; decoding, clock normalization, observation policy, quality and durable dedup/replay belong in a collector adapter.

### Gaps

- Real-device validation is needed to decide whether five-minute estimates are sufficiently stable for the user's decisions.
