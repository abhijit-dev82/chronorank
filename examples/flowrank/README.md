# Recover a flow leaderboard from PostgreSQL and Kafka

This executable archives normalized flow samples in PostgreSQL and serves tenant and region-wide leaderboards over windows ending at the latest completed UTC minute. The default windows are 5m, 15m, 1h and 4h. The worker returns HTTP 503 during its initial database load and Kafka catch-up. This example has its own Go module for the PostgreSQL and Kafka clients. The ranking library uses the Go standard library.

## Run locally

Run the following in this directory with Go 1.22 or newer and Docker Compose.

```sh
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic normalized-flows --partitions 2 --replication-factor 1
export FLOWRANK_DSN='postgres://flowrank:flowrank@127.0.0.1:5432/flowrank?sslmode=disable'
go run ./cmd/flowrank -mode init
go run ./cmd/flowrank -mode archive
```

Leave the archiver running. In a second terminal set the same `FLOWRANK_DSN` and start the HTTP service.

```sh
go run ./cmd/flowrank -mode serve -retention 4h
```

In a third terminal, send a sample dated two minutes ago so it belongs to a completed minute. The Python command only generates the example JSON.

```sh
python3 -c 'import datetime as d, json; at=d.datetime.now(d.timezone.utc)-d.timedelta(minutes=2); print(json.dumps(dict(at=at.isoformat(),tenant="blue",flow="tcp-flow-a",bytes=1500000)))' |
  docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server localhost:9092 --topic normalized-flows
curl -fsS 'http://127.0.0.1:8080/top?tenant=blue&window=5m'
```

The HTTP response includes the exclusive window end and ranked entries. Periodic publication runs once per minute. Once published, the sample above contributes 1,500,000 bytes. Restart `serve` while `archive` continues and repeat the query within that window. Use `docker compose down` when finished.

## Serve regional queries

```text
Kafka topic       Ranking worker                        Client
region-1-a  --->  worker :8081  <---\                     |
region-1-b  --->  worker :8082  <---- rankquery :8090 <---+
region-2-a  --->  worker :8083  <---/
```

The [example routes](routes.example.json) assign workers 8081 and 8082 to Region 1 and worker 8083 to Region 2. Each topic carries a single region. Within that region, send every contribution for a given flow key to the same topic, including contributions from different tenants. Keep ownership stable over the retained window, or migrate that flow's accumulated state when moving it. The example worker consumes all Kafka partitions in its topic. List one worker per independent shard. Replicas of a shard contain overlapping scores.

For the three-worker example, start the Compose stack, export `FLOWRANK_DSN` and initialize the SQL schema as above. Create the three topics from this directory.

```sh
for topic in region-1-a region-1-b region-2-a; do
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1
done
```

For each row below, run `go run ./cmd/flowrank -mode archive -topic TOPIC` in its own terminal. After the archiver initializes its partition cursor, run `go run ./cmd/flowrank -mode serve -topic TOPIC -listen ADDRESS` in another terminal with the same database settings.

| Region | TOPIC | ADDRESS |
| --- | --- | --- |
| region-1 | region-1-a | 127.0.0.1:8081 |
| region-1 | region-1-b | 127.0.0.1:8082 |
| region-2 | region-2-a | 127.0.0.1:8083 |

Start the query service from the **repository root**. It reads its route file at startup and uses HTTP to reach workers.

```sh
go run ./cmd/rankquery -routes examples/flowrank/routes.example.json
```

```sh
# Region-wide Top-10 over the last 15 completed minutes
curl -fsS 'http://127.0.0.1:8090/v1/top?region=region-1&window=15m&k=10'
# The same lookup scoped to tenant blue in a different region
curl -fsS 'http://127.0.0.1:8090/v1/top?region=region-2&tenant=blue&window=15m&k=10'
```

The endpoint requires `region` and `window`. `k` defaults to 10 and accepts 1–100. Omitting `tenant` sums contributions by flow key across all tenants in that region. An explicit tenant selects its own board. Use a tenant-qualified flow key at ingestion if identical five-tuples from different tenants should appear as distinct regional flows. Deploy behind your application's authorization layer when exposing regional or tenant data to clients.

The query service pins the exclusive end to the UTC minute at request arrival. A request at 12:17:42 for `15m` therefore covers `[12:02, 12:17)`. Every selected worker must return that boundary. The service returns an error if a worker is rebuilding, is still publishing that minute, or cannot be reached. A client can retry after the workers catch up. Matching boundaries align event time across workers. Late Kafka arrivals can still revise scores. Results are ordered by descending score and ascending key for ties.

| HTTP status | Meaning |
| --- | --- |
| 200 | Complete board for the region. An empty `entries` array means there were no matching flows. |
| 400 / 404 / 422 | Invalid query parameters, unknown region, or a window unsupported by a worker, respectively. |
| 502 | Invalid worker response, including conflicting boundaries or duplicate keys visible in the returned boards. |
| 503 / 504 | A worker is unavailable or still publishing, or the query deadline expired. The default deadline is two seconds and can be set with `-timeout`. |

The capacity figures in the [minute benchmark](../../docs/benchmarks.md) cover tenant boards in the library. Regional boards add state proportional to the distinct flows in each worker. The HTTP request also includes worker round trips and a heap merge.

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
FLOWRANK_TEST_BROKER=127.0.0.1:9092 go test -race -count=1 -run TestPostgresKafkaIntegration ./cmd/flowrank
```

The integrated test creates an isolated Kafka topic and archives a record twice. A second archive commit occurs after the database snapshot was acquired. The ranker first obtains that record from Kafka, then restarts and obtains it from PostgreSQL. Both runs must yield the identical expected score. Unit tests cover multiple partitions, a late observation, an open-minute record, duplicate deliveries, expired retention, cursor truncation, and failure before a cursor advance.
