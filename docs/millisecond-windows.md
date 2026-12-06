# Exact millisecond queries on a grouped ranker

Set `MinuteConfig.MillisecondPrecision` when building a ranker that serves intervals as short as one millisecond. `Retention`, cached window widths, and publication ends still use whole minutes. Pin one view for the board, individual keys, and source watermark.

```go
view := ranker.View()
start := view.AsOf().Add(-1500 * time.Millisecond)
end := start.Add(time.Millisecond)
if err := view.Coverage(start, end); err != nil { return err }
board, err := view.Range("tenant-7", start, end)
if err != nil { return err }
row, found, err := view.Lookup("tenant-7", "flow-42", start, end)
```

Endpoints identify absolute instants on the UTC millisecond grid. Each event belongs to its containing millisecond. An event at 10:00:00.123999999 falls within [10:00:00.123, 10:00:00.124). An event at the exclusive end belongs to the next interval. Query endpoints with finer precision return `ErrPeriod`. An empty [t,t) interval produces an empty board and an absent key. A covered key with score zero returns `found=true`. Use `Coverage` on the same view to distinguish an incomplete interval from an observed empty result. Its watermark can fall within a minute.

### Storage and arithmetic

The writer keeps each minute's aggregate score and immutable metadata per group/key. Enabling millisecond precision also keeps a per-key slice of score and millisecond-offset pairs in arrival order. Views share sealed minute data. A correction copies the affected group's key index and appends to a new slice for each changed key. Pinned readers keep the previous cut and its results. A zero SUM or a value below the current MAX can change a finer interval, so fine mode publishes those observations as corrections too.

Configured windows ending at `AsOf()` reuse cached boards. Historical queries fold complete minute aggregates and filter this event index in at most two partial minutes. For Top-K, each boundary scan visits observations for the requested group. A lookup visits boundary observations for just its key and one map entry per occupied interior minute. Metadata uses the same immutable per-key object in cached, range, and point results.

Floating-point SUM accumulates each included minute independently in arrival order, then adds those minute totals in chronological order. A partial minute uses the same rule on its included observations. For example, combining 1e16 from one minute with (-1e16 + 1) from the next yields 0 in float64. Applications requiring exact integer totals can use int64 within the range of their metric. Ties rank by ascending key bytes. Version 2 checkpoints preserve the event index and its unpublished tail. [Checkpoint compatibility and recovery](minute-recovery.md)

### Four-hour measurement

On an Apple M4 Pro, Go 1.24.4, darwin/arm64, the two fresh benchmark processes each used two logical Go processors. Each received 407,812 synthetic events per 15 minutes over 1,000 groups, retained four hours (6,524,992 events), and measured the next 30 minutes (815,624 writes). Each group receives four new flow keys per minute, with a 16-byte key, an integer byte estimate, and no metadata. K is 100 and the configured windows are 5m, 15m, 1h, and 4h. The post-GC heap includes the ranker and runtime. Peak RSS includes publication and runtime memory.

| Precision | Post-GC live heap | Peak process RSS | Write throughput | Publication wall time per simulated minute |
| --- | ---: | ---: | ---: | ---: |
| Minute | 171.03 MiB | 366.45 MiB | 16.17M events/s | 87.45 ms |
| Millisecond | 392.32 MiB | 815.06 MiB | 8.67M events/s | 90.05 ms |

The extra index cost 221.29 MiB at this volume. Its size grows with retained observations and distinct group/key pairs per minute. Batch write throughput measures time within admitted writes. Production capacity also depends on publication, metadata, source I/O, retained revisions, and query concurrency.

Each read cell is the mean of 20,000 calls round-robin across the groups on a single pinned view. The cached case ends at publication. Historical aligned queries end one minute earlier. Both endpoints of the partial query move forward by 17.123 seconds, keeping the requested duration fixed. For three sample groups, the harness checks both aligned and partial boards against a direct event scan. The board timing includes reading its first ranked entry. Point calls read one present key. Each result is a local in-process time from one run.

| Index | Interval | 5m board | 5m point | 15m board | 15m point |
| --- | --- | ---: | ---: | ---: | ---: |
| Minute | Cached trailing | 34 ns | 202 ns | 37 ns | 693 ns |
| Minute | Historical aligned | 2.49 µs | 232 ns | 10.87 µs | 682 ns |
| Millisecond | Cached trailing | 37 ns | 228 ns | 38 ns | 691 ns |
| Millisecond | Historical aligned | 2.55 µs | 239 ns | 9.89 µs | 694 ns |
| Millisecond | Historical, two partial edges | 3.13 µs | 257 ns | 12.26 µs | 849 ns |

```sh
go build -o /tmp/chronorank-minute ./cmd/benchmarks/minute
/tmp/chronorank-minute -churn -ranges
/tmp/chronorank-minute -churn -ranges -milliseconds
```
