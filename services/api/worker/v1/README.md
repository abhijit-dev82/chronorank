# Ranking and registration RPCs

The gateway calls `chronorank.worker.v1.RankingWorker/TopK` once per shard in the requested scope. The request carries the scope, common publication time, window, K, and optional tenant. The reply identifies the publication and score field and carries that shard's sorted entries. [Protocol definition](worker.proto)

## Worker registration

When the gateway uses dynamic membership, workers call `chronorank.worker.v1.ShardRegistry/Heartbeat` for each scope they serve. A registration identifies a logical shard by `(scope, shard_id)`. Keep the shard ID stable across restarts and generate a fresh `instance_id` for each worker process. Advertise the `grpc://host:port` or `grpcs://host:port` address the gateway can dial.

Renew the lease before `lease_millis` elapses and set `ready` only after recovery completes. A rebuilding or expired shard makes queries for its scope unavailable. When a shard permanently leaves the scope, `ShardRegistry/Retire` removes its membership. A worker supplies its instance ID when retiring its own membership. An operator can omit the instance ID to retire an expired shard.

## Regenerate Go bindings

From the `services` directory, use protobuf compiler 29.3 with its standard includes and the following Go plugins. Add the Go binary directory to your PATH if needed.

```sh
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
protoc --go_out=. --go_opt=paths=source_relative \
  --go-grpc_out=. --go-grpc_opt=paths=source_relative \
  api/worker/v1/worker.proto
```
