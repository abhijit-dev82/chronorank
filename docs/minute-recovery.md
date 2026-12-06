# Checkpointing a minute ranker

A checkpoint captures the last published view and the writer's later changes, including the open minute, late corrections, the ingestion head, and opaque source-position bytes. Restore rebuilds the configured leaderboards. Readers immediately see the saved revision, exclusive endpoint, and completeness watermark. The next publication incorporates any pending changes.

Use the same coordinator that applies source batches to capture a checkpoint. Record the next unread position for each input partition after applying its accepted prefix. On a write error, only that prefix belongs in the position. Pin the checkpoint while source application is serialized, then release the coordinator before writing the artifact.

```go
// Called by the single ingestion coordinator, between batches.
cut := ranker.Checkpoint(nextOffsets)

// A separate storage worker can run this while ingestion continues.
if _, err := cut.WriteTo(destination); err != nil {
    return err
}
// Commit the complete artifact before acknowledging its recorded offsets.
```

```go
restored, nextOffsets, err := chronorank.RestoreMinuteRanker[int64](source)
if err != nil {
    return err
}
// Install restored and seek each input partition to its saved next offset.
```

For file storage, write a temporary file, sync it, rename it into place, and sync the parent directory. For blob storage, complete the object before updating the pointer to the latest checkpoint. Each consumer must read its exact saved source prefix, including its input identity and partition assignment. Keep the previous valid artifact until the newer one is durable.

## Format and cost

Both versions use a five-byte `CRMIN` magic number, a one-byte version, a Go gob stream containing the configuration, source position and minute aggregates, and a SHA-256 digest over all preceding bytes. The default minute-only writer emits version 1. The millisecond writer emits version 2 and includes the per-key score and millisecond-offset sequences in both the published cut and pending edits. Current readers accept both. An older v1 reader rejects the newer version. To serve partial minutes from a v1 archive, rebuild a fine-enabled ranker by replaying timestamped source data. Both numeric families retain their original precision. Restore requires the matching numeric family, accepts named score types with the same underlying type, and reports `ErrCheckpointVersion` for unknown versions or `ErrCheckpoint` for invalid artifacts. The checksum detects storage errors. Restore trusted artifacts from controlled storage and apply a size limit when reading them.

Capture shares closed published minutes and copies unsealed per-minute edits while holding the writer lock. Publishing and capture serialize with each other. Encoding performs all storage I/O after capture. The fine index shares sealed data and immutable slice prefixes at capture. A held checkpoint retains this data until released. Restore temporarily holds the encoded artifact and the aggregates in memory. If statistics collection was configured, restored cardinalities describe the restored state and the ingestion counters begin a new lifetime.

## Measured recovery

The benchmark ingests 32,768 completed observations plus 1,024 open-minute observations across eight groups. The recurring run cycles through 64 keys. The churn run introduces a new key for each observation. Each run measures an additional 1,024-event suffix. The timing below is the median of three ten-iteration runs on an Apple M4 Pro, Go 1.24.4, darwin/arm64. Capture is measured without competing writers or publishers. Restore includes rebuilding the 5-minute and 15-minute boards from the artifact. Suffix replay measures in-memory writes and excludes source I/O and subsequent publication.

| Key distribution | Checkpoint bytes | Capture | Encode to discard | Restore | Replay 1,024 |
| --- | ---: | ---: | ---: | ---: | ---: |
| Recurring | 9,978 | 4.36 µs | 154 µs | 283 µs | 57.5 µs |
| Churn | 227,558 | 23.3 µs | 1.36 ms | 3.61 ms | 80.2 µs |

```sh
go test ./pkg/chronorank -run '^$' -bench '^BenchmarkMinuteCheckpointRecovery$' -benchtime=10x -count=3
```
