# Deploy managed v2 ChronoRank with Helm

Clients send HTTP requests to one query Service. Two gateway pods share the writable PostgreSQL registry. Each gateway gets replica addresses from that registry, sends gRPC queries directly to eligible pods, and merges one reply per owner for each scope. A single-key query goes to the key’s owner in each requested scope.

The default release deploys two query pods, two archivers and eight ranking workers. Each logical owner gets a StatefulSet with two warm replicas. The example keeps four hours of history and publishes 5m, 15m, 30m, 1h and 4h boards. Query handles also support millisecond-aligned intervals. [Default values](values.yaml) · [Helm deployment, pinned reads and east ownership cutover](../../docs/ha-query.svg)

| Scope | Kafka topic | Owners of P0, P1, P2, P3 | Worker sets |
| --- | --- | --- | --- |
| east | `east-metrics` | a, b, a, b | a and b |
| west | `west-metrics` | d, c, d, c | c and d |

## Prepare the deployment

Run the examples from the repository root. Use Helm, kubectl, and a cluster with at least two schedulable nodes for the default replica placement. Choose a namespace and the release name `chronorank` for the names below.

1. Build the HA image from this checkout. Configure an image repository and tag reachable by your nodes. The image includes `/rankquery`, `/flowrank`, `/rankownership` and `/rankcut`.
2. Provision writable PostgreSQL for the registry and sample archive. They can share a database. Bootstrap needs permission to initialize both schemas. The running gateway and workers use the registry primary. Keep archive rows and their contiguous partition cursors available throughout each certified read’s lifetime.
3. Provision one uncompacted Kafka topic per scope with exactly four partitions for this example. Configure a bootstrap address and advertised broker addresses reachable from the pods. The supplied worker uses a plaintext Kafka listener. Producers must explicitly place each normalized UTF-8 ranking key on its assigned partition. Each worker follows every partition of its scope’s topic and ranks the keys owned by its shard. Budget Kafka read bandwidth per replica. [Partition function and source requirements](../../services/ownership/README.md)
4. Create the following objects in the release namespace before installing the chart. Registry and worker gRPC use TLS. The worker certificate must cover individual pod DNS names used for direct RPC.

| Existing object | Data |
| --- | --- |
| Secret `chronorank-access` | `CHRONORANK_REGISTRY_DSN`, `FLOWRANK_DSN`, `CHRONORANK_REGISTRY_TOKEN` |
| ConfigMap `chronorank-config` | `ca.crt` containing the trusted CA bundle |
| TLS Secret `chronorank-registry-tls` | Server certificate with DNS SAN `chronorank-registry`, plus private key |
| TLS Secret `chronorank-worker-tls` | Server certificate with DNS SAN `*.chronorank-workers`, plus private key |

For a different release name, use its registry and worker Service DNS names in the certificates. The values `credentials.accessSecret`, `tls.caConfigMap`, `tls.registrySecret` and `tls.workerSecret` select the existing objects. Supply credentials through Kubernetes Secrets. Keep the same registry database, including its handle-signing key, across gateway replacements. Assign each scope to one Helm release when releases share a registry.

For example, set `IMAGE_REPOSITORY`, `IMAGE_TAG` and `KAFKA_BROKER` to your image repository, release tag and pod-reachable Kafka bootstrap address. Use PEM files issued by your CA. The private `access.env` file contains the three environment variables in the table.

```sh
export ns=ranking
kubectl create namespace "$ns"
kubectl -n "$ns" create secret generic chronorank-access --from-env-file=access.env
kubectl -n "$ns" create configmap chronorank-config --from-file=ca.crt
kubectl -n "$ns" create secret tls chronorank-registry-tls --cert=registry.crt --key=registry.key
kubectl -n "$ns" create secret tls chronorank-worker-tls --cert=worker.crt --key=worker.key

docker build -f examples/ha/Dockerfile -t "$IMAGE_REPOSITORY:$IMAGE_TAG" .
docker push "$IMAGE_REPOSITORY:$IMAGE_TAG"
cat > site-values.yaml <<YAML
image:
  repository: "$IMAGE_REPOSITORY"
  tag: "$IMAGE_TAG"
kafka:
  broker: "$KAFKA_BROKER"
YAML
```

## Install and activate the scopes

```sh
helm lint charts/chronorank -f site-values.yaml
helm upgrade --install chronorank charts/chronorank -n "$ns" \
  -f site-values.yaml --wait --timeout 10m
kubectl -n "$ns" get deploy,statefulset,pod
```

The Helm bootstrap hook stages the declared ownership manifests, initializes the archive schema, and checks each Kafka topic's partition count and offsets. Before Kubernetes starts any workers, the hook preserves existing archive cursors and seeds new ones at zero. A new partition must still contain its full source history from offset zero. The archiver for each scope writes the original observations and exclusive offsets to PostgreSQL. Workers restore retained observations, follow Kafka, report their progress and register ready leases. Gateway readiness checks the writable primary. Worker readiness requires recovery and acknowledgement of the ready heartbeat. During startup, a worker can need a publication cycle to report its latest offsets.

**Activate each scope explicitly.** Take a complete vector of the exclusive offsets at your cutover point, one entry for each partition. A fresh, empty four-partition topic starts at `{"0":0,"1":0,"2":0,"3":0}`. For an existing stream, use its actual offsets. With Bash, Kafka’s command-line tools and Python 3, capture the broker offsets as exact integers.

```sh
set -euo pipefail
capture_cut() {
  kafka-get-offsets.sh --bootstrap-server "$KAFKA_BROKER" --topic "$1" --time -1 |
    python3 -c 'import json, sys
topic = sys.argv[1]
rows = (line.rstrip().rsplit(":", 2) for line in sys.stdin)
print(json.dumps({partition: int(end) for name, partition, end in rows if name == topic}))' "$1"
}

for scope in east west; do
  capture_cut "$scope-metrics" > "$scope-cut.json"
  kubectl -n "$ns" exec -i deployment/chronorank-query -- /rankownership \
    -action activate -scope "$scope" -expected 0 -epoch 1 -cut - < "$scope-cut.json"
  kubectl -n "$ns" exec deployment/chronorank-query -- /rankownership -action show -scope "$scope"
done
```

Activation checks that every owner has a live, ready process in the candidate epoch whose reported offsets cover the barrier. If a candidate still lags, allow it to catch up and retry with the same cut. The gateway can now serve producer-certified revisions.

## Publish a revision and query both scopes

A trusted source coordinator supplies a publication JSON document per scope. Each includes its topic, active epoch, metric ID (default `json:bytes`), exclusive offsets, retained history floor, minute-aligned publication end, event-time watermark and expiry. The watermark is a statement about source completeness. Derive it from the producer’s knowledge of event time. A broker offset vector determines the source position only. [Certificate format and example](../../docs/certified-queries.md#publishing-a-revision)

```sh
for scope in east west; do
  kubectl -n "$ns" exec -i deployment/chronorank-query -- /rankcut < "$scope-publication.json"
done
kubectl -n "$ns" port-forward service/chronorank-query 8090:8090
```

In another terminal, set `START` and `END` to UTC millisecond boundaries covered by both publications. Reuse the signed handle when comparing a leaderboard with a later lookup.

```sh
url=http://localhost:8090
handle=$(jq -n --arg start "$START" --arg end "$END" \
  '{scopes:["east","west"],start:$start,end:$end}' |
  curl -fsS -H 'Content-Type: application/json' --data-binary @- "$url/v2/handles" |
  jq -er 'select(.complete) | .handle')
curl -fsSG "$url/v2/handles/top" --data-urlencode "handle=$handle" --data-urlencode k=2
curl -fsSG "$url/v2/handles/point" --data-urlencode "handle=$handle" --data-urlencode key=pine
```

Replica failover preserves the handle's revisions and millisecond interval. Each replacement can serve its local pinned view or reconstruct it from a compatible PostgreSQL checkpoint and the source offset delta. Size `query.timeout` against the cold recovery time for your largest shard. Check `complete` and each member’s status before using a response. [Handle semantics](../../docs/multi-scope-reads.md) · [Worker measurements](../../docs/cold-recovery.md)

## Move partitions while the service is running

Changing `ranking.replicasPerShard` scales copies of existing owners. Changing who owns a partition requires a higher ownership epoch. This example moves east P1 and P3 from b to c. West continues at epoch 1.

1. **Stage a candidate alongside the serving epoch.** Keep the topic and partition count fixed. Supply the full scopes list on each upgrade because Helm replaces lists. This command preserves the installed scope definitions and adds east epoch 2.

   ```sh
   helm get values chronorank -n "$ns" --all -o json |
     jq '{scopes:[.scopes[] | if .name == "east" then
       .stagedEpoch = {epoch:2,partitionOwners:["a","c","a","c"]} else . end]}' > overlap.json
   helm upgrade chronorank charts/chronorank -n "$ns" -f site-values.yaml -f overlap.json --wait --timeout 10m
   ```

   Epoch 1 and epoch 2 have distinct worker identities and DNS addresses, including for owner a. A new logical owner’s first registration changes the membership generation. Existing handles for that scope may already report unavailable at this stage. Clients can resolve a fresh handle against the still-active epoch.

2. **Fence and activate.** Coordinate with the certificate publisher to capture a complete barrier that covers every offset already certified on east. Hold further old-epoch certifications while switching. Warm replicas report progress at publication. Activation fails closed if the expected epoch changed, a position regresses or an owner has no live replica at the target.

   ```sh
   capture_cut east-metrics > east-cutover.json
   kubectl -n "$ns" exec -i deployment/chronorank-query -- /rankownership \
     -action activate -scope east -expected 1 -epoch 2 -cut - < east-cutover.json
   kubectl -n "$ns" exec deployment/chronorank-query -- /rankownership -action show -scope east
   ```

   Supply a fresh producer-certified east publication for epoch 2 using `/rankcut`. Resolve a new handle to check both scopes. Handles containing east epoch 1 now report a change of ownership. A worker restart within the same ownership and logical membership preserves valid pins.

3. **Promote the candidate in Helm and retire old membership.** Promote after the database reports east epoch 2. Helm then removes the old epoch’s worker sets, preserving the epoch 2 pods that just served the new certificate.

   ```sh
   jq '(.scopes[] | select(.name == "east")) |=
     (.epoch = .stagedEpoch.epoch | .partitionOwners = .stagedEpoch.partitionOwners | del(.stagedEpoch))' \
     overlap.json > active.json
   helm upgrade chronorank charts/chronorank -n "$ns" -f site-values.yaml -f active.json --wait --timeout 10m
   ```

   After both old b workers have stopped and their registry leases have expired, retire the departed logical owner. Keep the membership for a because the new manifest still uses it. Logical retirement advances the membership generation again. Resolve client handles after this final change.

   ```sh
   kubectl -n "$ns" exec deployment/chronorank-query -- /rankquery retire \
     -registry grpcs://chronorank-registry:9090 -scope east -shard-id b
   ```

To reverse an activated cutover, stage the previous partition map under a **new, higher epoch**, warm those replicas alongside the active ones and activate with a new offset barrier. A Helm release rollback alone cannot change PostgreSQL’s active epoch. A staged epoch number identifies an immutable map, including when its rollout is abandoned.

Coordinate whole-scope removal with clients, the certificate publisher and the data-retention owner. Drain pinned reads or let their certificates expire before removing a scope from the values list. That edit removes its archiver and workers from Kubernetes. Its persistent registration and active epoch still exist in PostgreSQL. Retire obsolete logical owners after their leases expire. To remove this deployment, use `helm uninstall chronorank -n "$ns"`. The Kafka topics, PostgreSQL registry, sample archive and externally managed credentials have their own lifecycles.

## Exercise worker failover

From a Linux Docker host with kind, kubectl, Helm, Go, jq, curl, OpenSSL and GNU timeout, run the acceptance test from the repository root. It creates a disposable cluster with two worker nodes, its own Kafka and PostgreSQL instances, and test TLS certificates.

```sh
docker build -t chronorank:ha -f examples/ha/Dockerfile .
bash examples/ha/test-helm.sh
```

The test installs the chart under the Restricted Pod Security Standard, activates both scopes, archives observations and pins a one-millisecond handle. After publishing a correction, it deletes the worker that served the original east results and repeats both reads through the other query pod. It checks that the original revision IDs, per-scope Top-2 boards and below-cutoff single-key scores are identical. A fresh handle must see the correction.

The same test stages east epoch 2, moves P1 and P3 from b to c, and promotes the new worker sets. A fresh two-scope handle must return the corrected rankings with east at epoch 2 and west still at its original revision. [Acceptance test](../../examples/ha/test-helm.sh)
