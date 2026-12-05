# Recover a flow leaderboard from PostgreSQL and Kafka

This executable archives normalized flow samples in PostgreSQL and serves per-tenant leaderboards over the latest completed UTC minute. The default windows are 5m, 15m, 1h and 4h. The ranker returns HTTP 503 during its initial database load and Kafka catch-up. This example has its own Go module for the PostgreSQL and Kafka clients. The ranking library uses the Go standard library.

## Run locally

Run the following in this directory with Go 1.22 or newer and Docker Compose.

```sh
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic normalized-flows --partitions 2 --replication-factor 1
export FLOWRANK_DSN='postgres://flowrank:flowrank@127.0.0.1:5432/flowrank?sslmode=disable'
go run . -mode init
go run . -mode archive
```

Leave the archiver running. In a second terminal set the same `FLOWRANK_DSN` and start the HTTP service.

```sh
go run . -mode serve -retention 4h
```

In a third terminal, send a sample dated two minutes ago so it belongs to a completed minute. The Python command only generates the example JSON.

```sh
python3 -c 'import datetime as d, json; at=d.datetime.now(d.timezone.utc)-d.timedelta(minutes=2); print(json.dumps(dict(at=at.isoformat(),tenant="blue",flow="tcp-flow-a",bytes=1500000)))' |
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server localhost:9092 --topic normalized-flows
curl -fsS 'http://127.0.0.1:8080/top?tenant=blue&window=5m'
```

The HTTP response includes the exclusive window end and ranked entries. Periodic publication runs once per minute. Once published, the sample above contributes 1,500,000 bytes. Restart `serve` while `archive` continues and repeat the query within that window. Use `docker compose down` when finished.

## Recovery contract

1. The collector emits one normalized observation per record on one fixed, uncompacted Kafka topic. Its `at` is a stable RFC 3339 event timestamp, `tenant` and `flow` identify the group and key, and `bytes` is the estimated byte contribution. Normalize exporter uptime and sampling weight upstream. The sample contract requires event timestamps at or before the ranker's current UTC clock. The service fails on future timestamps. Use synchronized clocks and cover the full retained horizon in the archive.
2. For each partition, the archiver locks its cursor row and commits the observation and **next offset** in the same SQL transaction. A repeated offset is already archived. The sample primary key is `(topic, partition_id, source_offset)`. Each new partition must initially be readable from zero, or have a previously established, complete database prefix.
3. At startup, the service reads all partition cursors and the retained observations from one read-only PostgreSQL `REPEATABLE READ` snapshot. It includes the current open minute so the next publication can incorporate it. Concurrent archive commits fall outside that snapshot and are recovered from Kafka.
4. The service verifies the offsets against the broker's retained range, captures each partition's exclusive end, and starts an explicitly positioned reader at its database cursor. Once all partitions reach their captured ends, it publishes the ranks and enables HTTP reads. Later arrivals use their original event minute. Expired samples advance the cursor without changing the board.
5. The live consumer keeps its cursors in process. Every restart repeats the database load and catch-up. A crash after applying a contribution discards that in-memory copy, so replay into the new instance is safe. A failed archive transaction preserves both the previous cursor and previous sample set. Offset checks prevent reapplying a redelivered offset to the same engine.

**Guarantee boundary.** This example uses an append-only topic with contiguous application-data offsets and nontransactional producers. Kafka permits gaps in other topic configurations. It stops on an unexpected gap, partition change, or cursor outside retention instead of silently producing a partial board. Keep the topic's identity and partition set stable across the recovery. Check the broker range periodically while live. Use idempotent production or collector-level deduplication to ensure distinct Kafka offsets denote distinct observations. Re-sending the same logical packet at a new offset counts as another contribution. Broker end offsets bound the startup cut. Late telemetry can still revise a published historical contribution at the next refresh.

Keep PostgreSQL history for at least the ranking horizon, and Kafka history long enough to bridge archive lag and the database scan. If PostgreSQL already contains your flow records, adapt `postgresArchive.restore` and archive rows together with matching Kafka partition offsets. With no offsets shared between the two systems, a timestamp-only handoff cannot identify overlapping or missing contributions.

The single-process archiver writes one transaction per sample to make the ownership of the cursor easy to inspect. For batched archival, insert an ordered batch and advance its partition cursor to the first unprocessed offset in the same transaction.

## Verify the handoff

```sh
go test -race ./...
docker compose up -d --wait
FLOWRANK_TEST_DSN='postgres://flowrank:flowrank@127.0.0.1:5432/flowrank?sslmode=disable' \
FLOWRANK_TEST_BROKER=127.0.0.1:9092 go test -race -count=1 -run TestPostgresKafkaIntegration
```

The integrated test creates an isolated Kafka topic and archives a record twice. A second archive commit occurs after the database snapshot was acquired. The ranker first obtains that record from Kafka, then restarts and obtains it from PostgreSQL. Both runs must yield the identical expected score. Unit tests cover multiple partitions, a late observation, an open-minute record, duplicate deliveries, expired retention, cursor truncation, and failure before a cursor advance.
