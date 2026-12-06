# Highly available ranking by scope

Run two query pods and two independently warmed workers for each logical shard. Both query pods use the same writable PostgreSQL database for membership. A worker may renew its lease through either pod. Clients send the usual HTTP request to the query Service.

![Two query pods share the east and west registry. The original handle survives an east worker loss. East then moves P1 and P3 to owner c at epoch 2, and a fresh handle still reads west at epoch 1.](../../docs/ha-query.svg)

[Open the full-size HA diagram](../../docs/ha-query.svg) · [Follow both queries through failover and cutover](../../docs/architecture.md#managed-query-consistency)

## Deploy managed v2 with Helm

The default chart runs two query pods, eight workers, and one archiver per scope. The failover test deletes the east/b replica that answered the original read. The other query pod uses the same handle to recover both Top-2 boards and the original `pine` scores from the surviving owners. It then tests an ownership change by moving east P1 and P3 from b to c. Fresh reads use east epoch 2 and west’s original epoch 1 revision. [Install the chart and run the cutover](../../charts/chronorank/README.md) · [Run the managed HA test](test-helm.sh)

## Legacy v1 Kubernetes example

The manifests and smoke test below use `/v1/top` and a dedicated Kafka topic per logical shard.

Each worker runs the normal database restore and independently reads **every partition** of its shard's Kafka topic. Give siblings the same scope, shard ID, topic, projection, periods and retention. Give each its own stable replica ID and directly addressable gRPC endpoint. The registry distinguishes successive processes with the same replica ID using a fresh instance ID. Logical shards within a scope must own disjoint ranking keys.

## Start the gateways and workers

With the shared registry token and database credentials supplied by your environment, start each gateway with these settings. Supply the registry certificate and private key when binding to the pod network. The registry creates its tables in the `chronorank_registry` schema at startup.

```sh
go -C services run ./cmd/rankquery -listen :8090 \
  -registry-backend postgres -registry-listen :9090 \
  -registry-cert /tls/tls.crt -registry-key /tls/tls.key -lease-ttl 15s
```

Set `CHRONORANK_REGISTRY_DSN` on every gateway to the same primary database and set `CHRONORANK_REGISTRY_TOKEN` on the gateways and workers. Use a highly available PostgreSQL primary endpoint with the replication durability you require. Each successful HTTP query reads membership before and after fan-out. Loss of the writable registry makes the gateways unavailable for rankings. The file backend (`-registry-state`) remains available for single-gateway deployments.

The gateway’s `GET /readyz` checks the writable registry. A warm worker’s `GET /readyz` requires both recovery and acknowledgement of its ready heartbeat. This lets the StatefulSet wait for the replacement to register before rolling its sibling.

The Kubernetes example uses two schedulable nodes so each gateway and each worker can run apart from its sibling. Run the following from the repository root in your chosen namespace. Build the image and make it available on both nodes. Replace the example image reference `chronorank:ha` with your registry image when deploying to a remote cluster.

```sh
docker build -t chronorank:ha -f examples/ha/Dockerfile .
```

Prepare these objects using your normal secret-management process.

| Object | Required keys or configuration |
| --- | --- |
| Secret `chronorank-access` | `CHRONORANK_REGISTRY_DSN`, `FLOWRANK_DSN`, `CHRONORANK_REGISTRY_TOKEN` |
| ConfigMap `chronorank-config` | `KAFKA_BROKER` reachable by the workers, and `ca.crt` containing the trusted CA bundle |
| TLS Secret `chronorank-registry-tls` | Certificate and key for the DNS name `chronorank-registry` |
| TLS Secret `chronorank-worker-tls` | Certificate and key covering `*.chronorank-workers` |

Use the [flow archive setup](../flowrank/README.md#run-locally) to initialize the flow database, create the Kafka topics `flows-a` and `flows-b`, and run one archiver per topic. The worker pods share the archive for their own topic. Then deploy the two query pods and the two pairs of workers.

```sh
kubectl apply -f examples/ha/kubernetes/gateway.yaml
kubectl apply -f examples/ha/kubernetes/worker.yaml
sed 's/flows-a/flows-b/g' examples/ha/kubernetes/worker.yaml | kubectl apply -f -
kubectl rollout status deployment/chronorank-query
kubectl rollout status statefulset/flows-a
kubectl rollout status statefulset/flows-b
kubectl port-forward service/chronorank-query 8090:8090
```

On initial bootstrap, open client traffic after the intended logical shards have registered. A new registry learns about each shard on its first heartbeat. Its durable membership then survives gateway and worker restarts. When migrating from file registration, bring up the PostgreSQL-backed gateways and named replicas before cutting over HTTP traffic. For permanent shard retirement, stop both replicas after migrating or aging out the shard's data and wait for all leases to expire before running `rankquery retire`.

## How failover preserves the ranking

For `GET /v1/top?scope=fabric-a&window=15m&k=2`, the gateway pins the publication minute, groups available replicas by logical shard, and sends the same query to the first ready replica of each shard. Replicas are tried in replica-ID order. If an RPC is unavailable or its attempt times out, the gateway retries its sibling with the original end time, tenant, window and K. A slow first attempt gets a share of the remaining deadline so the second still has time to answer.

| Logical shard | First attempt | Retry | Board accepted by the gateway |
| --- | --- | --- | --- |
| flows-a | Replica 0 loses its connection mid-query | Replica 1 succeeds | amber = 19 |
| flows-b | Replica 0 succeeds | None | green = 30 |

The result is **green = 30, amber = 19**. The gateway allocates one result slot per logical shard and verifies the responding scope, shard, replica, instance and publication minute. Before returning the merge, it checks the membership revision and the leases of the replicas that actually replied. A malformed reply or a changed logical membership fails the query. When every replica of a required shard is unavailable, the HTTP endpoint returns 503, or 504 if its deadline expires. The client never receives a successful partial ranking.

The pinned minute aligns v1 event-time windows. Replicas that have consumed different Kafka offsets can temporarily disagree about late samples within that window. Managed v2 queries preserve the exact partition offsets across retries. [Certified query and failover traces](../../docs/architecture.md#managed-query-consistency)

## Reproduce the tests

Use a disposable PostgreSQL database for the registry integration test. It runs two independent gateway instances with real HTTP/gRPC listeners, terminates the gateway that accepted the registrations, and breaks an in-flight worker RPC. It asserts the exact ranking and per-replica call counts, then takes both replicas of one shard offline.

```sh
# Set CHRONORANK_TEST_DSN to the disposable writable PostgreSQL database.
go -C services test -v -race -count=1 -run '^TestSharedRegistryReplicaFailover$' ./cmd/rankquery
```

The flow worker integration test additionally recovers two live workers against the same PostgreSQL archive and Kafka tail and compares their rankings. [Recovery tests](../flowrank/README.md#verify-the-handoff)

The Kubernetes smoke test creates a disposable multi-node kind cluster on a Linux Docker host, starts the real gateways and workers, and checks the same Top-2 before and after stopping the node that hosts the first replica of `flows-a`. Run it from the repository root with the example image built locally. It requires Docker, kind, kubectl, jq, curl, OpenSSL and GNU timeout. [Smoke test](test-kubernetes.sh) · [kind setup](https://kind.sigs.k8s.io/docs/user/quick-start/)

```sh
bash examples/ha/test-kubernetes.sh
```
