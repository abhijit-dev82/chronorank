# Changelog

## Unreleased

- Moved engine and query implementations under `internal/` and documented slot reuse and snapshot publication in the [architecture guide](docs/architecture.md).
- Added a regional HTTP query service with tenant filtering, minute-aligned worker queries, and a merged Top-K across disjoint Kafka topic shards.

- Added grouped minute-aligned leaderboards with configurable retention, cached 5m and 15m reads, and incremental integer SUM expiry.
- Added configurable retention for arbitrary-endpoint engines and a PostgreSQL/Kafka recovery service example in its own module.
- Added UTC-aligned 15-minute, hourly, six-hour and daily leaderboards, plus rolling queries over any duration up to 24 hours.
- Added signed integer and floating-point SUM and MAX scores, deterministic ties, late-event ingestion, and an optional per-bucket event cap.
- Added immutable read views, batched writes, explicit publication barriers, and a key-disjoint shard merger.
