# Changelog

## Unreleased

- Added a [managed v2 Helm chart](charts/chronorank) with two example scopes, warm worker replicas, and an explicit epoch cutover procedure.

- Minute publication now ranks detached aggregates while writes proceed. Pinned views expose a revision, an optional source watermark, exact historical `Range` and below-cutoff `Lookup`. [Publication and query benchmarks](docs/ranking-benchmarks.md)
- Added opt-in single-owner routing with epoch-fenced migration, revision-pinned HTTP Top-K and point queries, and bounded replica failover. [Managed scope setup](services/ownership/README.md)
- Added versioned aggregate checkpoints with opaque source positions and opt-in publication statistics on both ranking backends. Use keyed fields when constructing `Config` and `MinuteConfig` literals. [Checkpoint and restore](docs/minute-recovery.md)

- Added optional immutable JSON metadata on observations and ranked entries, including PostgreSQL replay and gRPC and HTTP queries. Go callers using positional literals for `Event`, `WindowEvent`, or `RankEntry` should switch to named fields.

- Added a shared PostgreSQL shard registry for multiple query gateways, warm worker replicas with stable identities, and bounded gRPC failover that merges one board per logical shard. [Kubernetes example and failure test](examples/ha/README.md)

- Added gRPC worker self-registration and retirement. The query gateway persists expected shard IDs and returns HTTP 503 for a scope while any member is rebuilding or missing.

- The HTTP query gateway now uses gRPC to fetch Top-K from the shards assigned to a scope. Point the route file at the workers’ gRPC listeners when upgrading.

- Renamed the query routing parameter and response field to `scope`. Existing clients using `region` keep their v1 response format.

- Added configurable ring periods and worker score fields. Workers can rank JSON or binary protobuf metrics and replay the original payload from PostgreSQL.

- Moved the public library to `pkg/chronorank`. Existing callers should change their import from `github.com/abhijit-dev82/chronorank` to `github.com/abhijit-dev82/chronorank/pkg/chronorank`. Calls such as `chronorank.New` and `chronorank.NewMinuteRanker` continue to work with the new import.
- Moved engine and query implementations under `internal/` and documented slot reuse and snapshot publication in the [architecture guide](docs/architecture.md).
- Added a sharded HTTP query service with tenant filtering, minute-aligned worker queries, and a merged Top-K across disjoint Kafka topic shards.

- Added grouped minute-aligned leaderboards with configurable retention, cached 5m and 15m reads, and incremental integer SUM expiry.
- Added configurable retention for arbitrary-endpoint engines and a PostgreSQL/Kafka recovery service example in its own module.
- Added UTC-aligned 15-minute, hourly, six-hour and daily leaderboards, plus rolling queries over any duration up to 24 hours.
- Added signed integer and floating-point SUM and MAX scores, deterministic ties, late-event ingestion, and an optional per-bucket event cap.
- Added immutable read views, batched writes, explicit publication barriers, and a key-disjoint shard merger.
