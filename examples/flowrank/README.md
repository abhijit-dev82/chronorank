# Recover a flow leaderboard from PostgreSQL and Kafka

This executable archives normalized flow samples in PostgreSQL and serves per-tenant and all-tenant leaderboards for its shard over windows ending at the latest completed UTC minute. The default windows are 5m, 15m, 1h and 4h. The worker returns HTTP 503 during its initial database load and Kafka catch-up. This example has its own Go module for the PostgreSQL/Kafka clients and protobuf runtime. The ranking library uses the Go standard library.

## Run locally

Run the following in this directory with Go 1.26 or newer and Docker Compose.

```sh
docker compose up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic normalized-flows --partitions 2 --replication-factor 1
export FLOWRANK_DSN='postgres://flowrank:flowrank@127.0.0.1:5432/flowrank?sslmode=disable'
go run ./cmd/flowrank -mode init
go run ./cmd/flowrank -mode archive
```

Leave the archiver running. In a second terminal set the same `FLOWRANK_DSN` and start the worker.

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

## Select the periods and score

Configure the worker when starting `serve`. For example, to sum packet counts per flow over a four-hour history:

```sh
go run ./cmd/flowrank -mode serve -engine rings -retention 4h \
  -periods 5m,15m,30m -score-field counters.packets
```

A JSON record can supply several candidate scores.

```json
{"at":"2026-12-05T10:02:00Z","tenant":"blue","flow":"uplink-a","counters":{"bytes":1500,"packets":3}}
```

Here `counters.packets` contributes 3. Choosing `counters.bytes` contributes 1500. Use a timestamp inside the current retention window when sending a test record.

Use RFC 3339 event times with an explicit timezone in the JSON `at` field or protobuf Kafka `at` header. Producers can send UTC with `Z` or a numeric offset. The worker converts the instant to UTC at ingress. For example, `2026-04-01T05:30:00+05:30` and `2026-03-31T20:00:00-04:00` both land at `2026-04-01T00:00:00Z`. A timestamp without a timezone is rejected. PostgreSQL stores the instant as Unix nanoseconds alongside the original payload, and the query response reports its exclusive `as_of` boundary in UTC.

| Setting | Behavior |
| --- | --- |
| `-periods` | A strictly increasing comma-separated list of positive whole minutes, each within retention. Only listed widths are queryable. Include `4h` explicitly if you want a 4h board as well. Omitting the flag selects 5m, 15m and 1h where they fit, plus the retention width. |
| `-engine minute` (default) | Maintains one-minute aggregates across groups and publishes the configured trailing boards each minute. This is the backend covered by the [four-hour capacity measurements](../../docs/benchmarks.md). |
| `-engine rings` | Uses the listed widths as physical rings for each active tenant and the all-tenant board. The first period holds events. A 4h horizon with 5m, 15m and 30m levels uses 48, 16 and 8 primary slots per group, plus one overflow slot per level. Closed aligned queries can reuse a published board. Other trailing queries aggregate the covered data. This backend keeps observations in memory and runs a writer and publisher per active group. Retention is limited to 24h. |
| `-score-field` | A case-sensitive dotted path to the signed or unsigned integer contribution (within int64 range). The worker sums contributions. The default JSON field is `bytes`. A missing field or incompatible value stops ranking before the consumer advances the offset. |
| `-metric-format` | Set the same format on archive and serve for each topic. The default is `json`. Choose `protobuf` for raw protobuf Kafka values. |

**Binary protobuf.** Use the producer's schema to identify the field. The worker loads a compiled descriptor set once during setup. From this directory, run the following commands in separate terminals after starting PostgreSQL and Kafka and initializing the schema. The topic must carry the matching record format.

```sh
protoc --include_imports --descriptor_set_out=/tmp/flowrank-metric.pb metric.proto
go run ./cmd/flowrank -mode archive -topic flow-metrics -metric-format protobuf
go run ./cmd/flowrank -mode serve -topic flow-metrics -engine rings \
  -retention 4h -periods 5m,15m,30m -metric-format protobuf \
  -proto-descriptor /tmp/flowrank-metric.pb -proto-message telemetry.Metric \
  -score-field counters.packets
```

Write the serialized `telemetry.Metric` directly as the Kafka value. Supply three separate UTF-8 Kafka headers named `at` (RFC 3339 timestamp), `tenant` and `flow`. The example schema makes the counter optional so the worker can distinguish an omitted score from an explicit zero. Proto3 implicit numeric fields use the protobuf default of zero. Embedded users can also rank floating-point scores. [Example schema](metric.proto) · [Go adapter](../../adapters/protobuf)

**Recovery and upgrades.** Run `-mode init` once against an existing archive before upgrading the archiver and workers. The migration preserves existing rows. New archive rows store the original Kafka value and format with routing metadata and the next offset. A restarted worker can choose another score field if every retained record supplies it. Older archive rows preserve the original byte score only. To switch fields, wait for those rows to leave retention or backfill from a source that has the field. Upgrade the gateway and readers before starting the new archiver or switching scores. Use one compatible producer schema throughout the retained history of a topic. Distribute the same descriptor-set file, selected field and unit to all workers serving a scope. The protobuf metric ID includes a SHA-256 digest of that file. Responses carry `metric_id` and the query service rejects conflicting worker selections.

## Ranked entry metadata

Send an optional top-level `metadata` object in JSON records. For a binary protobuf record, put the same JSON object in one UTF-8 Kafka header named `metadata`. The protobuf payload can keep its existing schema. For example, this JSON observation contributes three packets when the worker selects `counters.packets`.

```json
{"at":"2026-12-05T10:02:00Z","tenant":"blue","flow":"uplink-a","counters":{"packets":3},"metadata":{"rack":"r14","ports":[443,8443]}}
```

If that flow wins with 18 packets across six observations, the worker and the query gateway return this entry in `entries`.

```json
{"Key":"uplink-a","Score":18,"metadata":{"ports":[443,8443],"rack":"r14"}}
```

Include the same object on all records for a flow so the worker can rebuild from any retained offset. The all-tenant board combines identical flow keys across tenants, so their metadata must agree as well. Use a tenant-qualified flow key for separate identities. A record with conflicting metadata stops the worker with the offending offset. Unannotated flows retain their original response shape.

Run `-mode init` before upgrading an existing archive. JSON metadata replays from the original payload. The new archiver preserves protobuf header metadata in the same transaction as the record and cursor. To start annotating existing keys, backfill their retained history or introduce the metadata after their unannotated observations age out. Older binary archive rows have no saved header.

## Route queries by scope

```text
Client -- HTTP GET /v1/top?scope=fabric-a --> rankquery :8090
                                               |-- gRPC TopK --> worker :9081 (fabric-a-1)
                                               +-- gRPC TopK --> worker :9082 (fabric-a-2)

A request for fabric-b calls worker :9083 (fabric-b-1).
```

A `scope` names the shards that own a leaderboard. The gateway calls the members of the requested scope over gRPC and merges their Top-K. Workers can register themselves at runtime, or the gateway can load a fixed membership from a JSON file at startup. [Example routes](routes.example.json) · [Worker RPC definition](../../services/api/worker/v1)

Each Kafka topic carries observations for one scope. Within a scope, send every contribution for a given flow key to the same topic, including contributions from different tenants. Keep ownership stable over the retained window, or migrate that flow's accumulated state when moving it. The example worker consumes all Kafka partitions in its topic. List one worker per independent shard. Replicas of a shard contain overlapping scores.

### Register workers automatically

For multiple query pods, use the PostgreSQL registry with two independently warmed copies of each shard. Each copy has a stable `-replica-id`, and both share the same `-shard-id`, topic and scoring configuration. The following single-gateway example uses file registration. [Kubernetes manifests and failover walkthrough](../ha/README.md)

Start one query gateway with a persistent path for membership. Supply the same `CHRONORANK_REGISTRY_TOKEN` to the gateway, its workers, and the retirement command. For a local example, run these commands from the repository root and start the processes in shells that inherit the exported variable.

```sh
export CHRONORANK_REGISTRY_TOKEN="$(openssl rand -hex 32)"
mkdir -p "$HOME/.local/state/chronorank"
go -C services run ./cmd/rankquery -registry-listen 127.0.0.1:9090 \
  -registry-state "$HOME/.local/state/chronorank/members.json" -lease-ttl 15s
```

With the database, topic and archiver initialized as in **Run locally**, start a worker for that topic. Give each independent shard a stable ID and an advertised endpoint reachable from the gateway.

```sh
go -C examples/flowrank run ./cmd/flowrank -mode serve -topic normalized-flows \
  -scope fabric-a -shard-id flows-1 -grpc-listen 127.0.0.1:9081 \
  -advertise grpc://127.0.0.1:9081 -registry grpc://127.0.0.1:9090
curl -fsS 'http://127.0.0.1:8090/v1/top?scope=fabric-a&window=15m&k=10'
```

Add another shard by starting its worker with the same scope, a distinct shard ID and its own Kafka topic and listeners. The gateway learns the new member on its first heartbeat. That scope returns HTTP 503 during the member's database rebuild and Kafka catch-up. Once every member is ready, queries include the new shard. Another scope can continue answering throughout.

| Event | What a client sees |
| --- | --- |
| Worker stops or its lease expires | HTTP 503 for its scope. The gateway remembers the shard and waits for it to return. |
| Worker restarts or changes address | Use the same scope and shard ID. The new process can claim the shard after the old lease expires. |
| Gateway restarts | The gateway restores the expected shard IDs from disk. Each scope resumes when all its members renew with ready boards. |
| Last shard in a scope is retired | HTTP 404 for that scope. |

To permanently remove a shard, first migrate its retained scores and future input to the remaining owners, or wait for its last contribution to age out. Stop the worker, wait one lease lifetime, then run the following from the repository root. The command rejects retirement while the shard still holds a lease.

```sh
go -C services run ./cmd/rankquery retire -registry grpc://127.0.0.1:9090 \
  -scope fabric-a -shard-id flows-1
```

The gateway writes the state file on joins and retirements. Give one running gateway exclusive use of this file on persistent storage. On first deployment or migration from static routes, bring up every intended worker before directing client traffic to that gateway. A new, empty registry can discover a shard only after its first heartbeat. A custom multi-scope worker can register separately for each scope and use the `scope` field in `TopKRequest` to select the right board. The example worker serves one scope per Kafka topic.

For remote registration use `-registry-cert` and `-registry-key` on the gateway, and `-registry grpcs://registry.example.com:9090` on each worker. The registry client verifies the hostname and certificate against system trust roots. The shared token grants membership-management access across scopes. Plaintext registry credentials are supported on loopback for local development. The separate worker ranking listener uses `-grpc-cert` and `-grpc-key` for TLS.

### Use a static route file

For the three-worker example, start the Compose stack, export `FLOWRANK_DSN` and initialize the SQL schema as above. Create the three topics from this directory.

```sh
for topic in fabric-a-1 fabric-a-2 fabric-b-1; do
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 \
    --create --if-not-exists --topic "$topic" --partitions 1 --replication-factor 1
done
```

For each row below, run `go run ./cmd/flowrank -mode archive -topic TOPIC` in its own terminal. Once the archiver initializes its partition cursor, run `go run ./cmd/flowrank -mode serve -topic TOPIC -listen HTTP_ADDRESS -grpc-listen GRPC_ADDRESS` with the same database settings.

| Scope | TOPIC | HTTP_ADDRESS | GRPC_ADDRESS |
| --- | --- | --- | --- |
| fabric-a | fabric-a-1 | 127.0.0.1:8081 | 127.0.0.1:9081 |
| fabric-a | fabric-a-2 | 127.0.0.1:8082 | 127.0.0.1:9082 |
| fabric-b | fabric-b-1 | 127.0.0.1:8083 | 127.0.0.1:9083 |

Start the HTTP gateway from the **repository root**. To migrate an existing deployment, start the workers with their gRPC listeners first, change each route value to the new listener, then restart the gateway with that file. Scope names and client URLs stay the same.

```sh
go -C services run ./cmd/rankquery -routes ../examples/flowrank/routes.example.json
```

Use `grpc://host:port` for plaintext connections. For TLS, start the worker with `-grpc-cert` and `-grpc-key`, and configure `grpcs://hostname:port` in the route file. The gateway verifies the worker certificate against the system trust roots and the configured hostname. With default flags a single worker listens for gRPC on `127.0.0.1:9091`.

```sh
# Top 10 across all tenants in fabric-a over the last 15 completed minutes
curl -fsS 'http://127.0.0.1:8090/v1/top?scope=fabric-a&window=15m&k=10'
# Top 10 for tenant blue in fabric-b
curl -fsS 'http://127.0.0.1:8090/v1/top?scope=fabric-b&tenant=blue&window=15m&k=10'
```

Pass `scope` and `window` to `/v1/top`. The response includes `scope` and the `metric_id` configured on the workers. `k` defaults to 10 and accepts 1–100. Omitting `tenant` includes flows from every tenant in the scope. An explicit tenant selects its own board. Use a tenant-qualified flow key at ingestion if identical five-tuples from different tenants should appear as distinct flows. Deploy behind your application's authorization layer when exposing scope or tenant data to clients.

Existing clients may continue to send `region` in place of `scope`. Those requests retain the `region` response field. Requests that send both names receive HTTP 400. Existing route files already use arbitrary names as keys.

The query service pins the exclusive end to the UTC minute at request arrival. A request at 12:17:42 for `15m` therefore covers `[12:02, 12:17)`. Every selected worker must return that boundary. The service returns an error if a worker is rebuilding, is still publishing that minute, or cannot be reached. A client can retry after the workers catch up. Matching boundaries align event time across workers. Late Kafka arrivals can still revise scores. Results are ordered by descending score and ascending key for ties.

| HTTP status | Meaning |
| --- | --- |
| 200 | Complete board for the scope. An empty `entries` array means there were no matching flows. |
| 400 / 404 / 422 | Invalid query parameters, unknown scope, or a window unsupported by a worker, respectively. |
| 502 | Invalid worker response, including conflicting boundaries or duplicate keys visible in the returned boards. |
| 503 / 504 | A worker is unavailable or still publishing, or the query deadline expired. The default deadline is two seconds and can be set with `-timeout`. |

The capacity figures in the [minute benchmark](../../docs/benchmarks.md) cover tenant boards in the library. Each worker’s all-tenant board adds state proportional to its distinct flows. An end-to-end HTTP query also includes gRPC worker round trips and a heap merge.

## Recovery contract

1. The collector emits one normalized observation per record on one fixed, uncompacted Kafka topic. Its `at` is a stable RFC 3339 event timestamp, `tenant` and `flow` identify the group and key, and the configured score field supplies the contribution. Normalize exporter uptime and sampling weight upstream. The sample contract requires event timestamps at or before the ranker's current UTC clock. The service fails on future timestamps. Use synchronized clocks and cover the full retained horizon in the archive.
2. For each partition, the archiver locks its cursor row and commits the observation and **next offset** in the same SQL transaction. A repeated offset is already archived. The sample primary key is `(topic, partition_id, source_offset)`. Each new partition must initially be readable from zero, or have a previously established, complete database prefix.
3. At startup, the service reads all partition cursors and the retained observations from one read-only PostgreSQL `REPEATABLE READ` snapshot. It includes the current open minute so the next publication can incorporate it. Concurrent archive commits fall outside that snapshot and are recovered from Kafka.
4. The service verifies the offsets against the broker's retained range, captures each partition's exclusive end, and starts an explicitly positioned reader at its database cursor. Once all partitions reach their captured ends, it publishes the ranks and enables HTTP reads. Later arrivals use their original event minute. Expired samples advance the cursor without changing the board.
5. The live consumer keeps its cursors in process. Every restart repeats the database load and catch-up. A crash after applying a contribution discards that in-memory copy, so replay into the new instance is safe. A failed archive transaction preserves both the previous cursor and previous sample set. Offset checks prevent reapplying a redelivered offset to the same engine.

**Guarantee boundary.** This example uses an append-only topic with contiguous application-data offsets and nontransactional producers. Kafka permits gaps in other topic configurations. It stops on an unexpected gap, partition change, or cursor outside retention instead of silently producing a partial board. Keep the topic's identity and partition set stable across the recovery. Check the broker range periodically while live. Use idempotent production or collector-level deduplication to ensure distinct Kafka offsets denote distinct observations. Re-sending the same logical packet at a new offset counts as another contribution. Broker end offsets bound the startup cut. Late telemetry can still revise a published historical contribution at the next refresh.

Keep PostgreSQL history for at least the ranking horizon, and Kafka history long enough to bridge archive lag and the database scan. If PostgreSQL already contains your flow records, adapt `postgresArchive.restore` and archive rows together with matching Kafka partition offsets. With no offsets shared between the two systems, a timestamp-only handoff cannot identify overlapping or missing contributions.

For a managed scope, `-mode init-topic -scope SCOPE -topic TOPIC -ownership-epoch EPOCH -broker BROKER` prepares the topic after schema setup and manifest staging. It checks the broker's partition count and retained range, preserves existing archive cursors and creates missing cursors at offset zero. Run it before starting workers when the archiver and worker deployments launch together. The Helm chart runs it automatically.

The single-process archiver writes one transaction per sample to make the ownership of the cursor easy to inspect. For batched archival, insert an ordered batch and advance its partition cursor to the first unprocessed offset in the same transaction.

## Verify the handoff

```sh
go test -race ./...
docker compose up -d --wait
FLOWRANK_TEST_DSN='postgres://flowrank:flowrank@127.0.0.1:5432/flowrank?sslmode=disable' \
FLOWRANK_TEST_BROKER=127.0.0.1:9092 go test -race -count=1 -run TestPostgresKafkaIntegration ./cmd/flowrank
```

The integrated test creates separate JSON and protobuf Kafka topics and archives a record twice for each. It ranks nested packet counts over a custom 30m ring and selects the byte field on a later rebuild. A second archive commit occurs after the database snapshot was acquired. The ranker first obtains that record from Kafka, then restarts and obtains it from PostgreSQL. Both runs must yield the identical expected score. Unit tests cover multiple partitions, a late observation, an open-minute record, duplicate deliveries, expired retention, cursor truncation, and failure before a cursor advance.
