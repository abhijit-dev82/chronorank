# Ranking worker RPC

The gateway calls `chronorank.worker.v1.RankingWorker/TopK` once per configured shard in the selected scope. The request carries the common publication time, window, K, and optional tenant. The reply identifies the publication and score field and carries that shard's sorted entries. [Protocol definition](worker.proto)

## Regenerate Go bindings

From the `services` directory, use protobuf compiler 29.3 with its standard includes and the following Go plugins. Add the Go binary directory to your PATH if needed.

```sh
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2
protoc --go_out=. --go_opt=paths=source_relative \
  --go-grpc_out=. --go-grpc_opt=paths=source_relative \
  api/worker/v1/worker.proto
```
