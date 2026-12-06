# Ranking and registration RPCs

The gateway calls `chronorank.worker.v1.RankingWorker/TopK` on a ready replica of each logical shard in the requested scope. Requests carry the scope, common publication time, window, K, and optional tenant. If a replica is unavailable the HA gateway can retry a sibling with the same request. It accepts one sorted list per logical shard. Each HA reply identifies the score field and publication and returns the serving worker's configured scope, shard, replica and current process ID so the gateway can check the source. [Protocol definition](worker.proto)

Each ranked entry can carry an immutable JSON object in the `metadata_json` bytes field. Empty bytes indicate absent metadata and are compatible with older workers. The gateway returns the winning entry's object under `metadata` in the HTTP response. Metadata contributes to the gateway's existing response-size limits.

## Certified reads

Managed gateways include `ownership_epoch` and the producer-certified `revision` in each TopK request. A point request also supplies the optional `point_key` and K=1. Workers validate the cut, interval and owner and echo `revision`, `ownership_epoch` and `complete` on success. An empty entry list for a complete point query denotes an absent key. An entry with a zero score denotes an observed key. Retry uses the same revision on another replica of that logical shard. [Managed routing and cutover](../../../ownership/README.md)

## Worker registration

When the gateway uses dynamic membership, workers call `chronorank.worker.v1.ShardRegistry/Heartbeat` for each scope they serve. A registration identifies a logical shard by `(scope, shard_id)`. Keep the shard ID stable across restarts and generate a fresh `instance_id` for each worker process. Advertise the `grpc://host:port` or `grpcs://host:port` address the gateway can dial.

With the shared PostgreSQL registry, set a distinct, stable `replica_id` and advertise a replica-specific address for each full copy of the same shard. Replicas use the same input topic, scope, shard ID, metric and ranking settings. With the single-instance file registry, omit `replica_id`.

Renew the lease before `lease_millis` elapses and set `ready` only after recovery completes. A scope is unavailable when a required shard has no ready, live replica. To permanently retire a shard, stop its replicas and wait for their leases to expire. An operator can then call `ShardRegistry/Retire` with the scope and shard ID.

## Regenerate Go bindings

From the `services` directory, use protobuf compiler 29.3 with its standard includes and the following Go plugins. Add the Go binary directory to your PATH if needed.

```sh
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
protoc --go_out=. --go_opt=paths=source_relative \
  --go-grpc_out=. --go-grpc_opt=paths=source_relative \
  api/worker/v1/worker.proto
```

## Exact intervals

For a millisecond query the gateway sets both protobuf timestamps `start` and `end`, leaves `window_minutes` at zero, and requires a certified revision. Workers return the inclusive `start`, exclusive `as_of`, revision and completion flag. The gateway checks both bounds before accepting that replica. Older clients use `window_minutes` and a minute-aligned `end`. [Certificate, HTTP and recovery semantics](../../../../docs/certified-queries.md)
