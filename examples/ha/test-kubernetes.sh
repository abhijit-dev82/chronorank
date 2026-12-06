#!/usr/bin/env bash
# Run on a Linux host with Docker, kind, kubectl, jq, curl, openssl and GNU timeout.
# Build chronorank:ha first. All Kubernetes operations target a fresh kind cluster.
set -euo pipefail

manifests="$(cd "$(dirname "$0")" && pwd)/kubernetes"
source "$(dirname "$0")/testdata/kind-fixture.sh"

docker run --rm --network kind -e FLOWRANK_DSN="$dsn" --entrypoint /flowrank chronorank:ha -mode init
topics=(flows-a flows-b)
for topic in "${topics[@]}"; do
  kafka kafka-topics --create --topic "$topic" --partitions 1 --replication-factor 1
  id=$(docker run -d --network kind -e FLOWRANK_DSN="$dsn" --entrypoint /flowrank chronorank:ha \
    -mode archive -broker "$bootstrap" -topic "$topic")
  owned+=("$id")
done
at=$(date -u -d '2 minutes ago' '+%Y-%m-%dT%H:%M:%SZ')
printf '{"at":"%s","tenant":"blue","flow":"amber","bytes":19}\n' "$at" | kafka kafka-console-producer --topic flows-a
printf '{"at":"%s","tenant":"blue","flow":"green","bytes":30}\n' "$at" | kafka kafka-console-producer --topic flows-b
samples_archived() { [[ "$(sql 'SELECT count(*) FROM flow_samples')" == 2 ]]; }
wait_for 60 samples_archived

k apply -f "$manifests/gateway.yaml" -f "$manifests/worker.yaml"
sed 's/flows-a/flows-b/g' "$manifests/worker.yaml" | k apply -f -
k rollout status deploy/chronorank-query --timeout=150s
for topic in "${topics[@]}"; do k rollout status "sts/$topic" --timeout=150s; done

# Wait for actual DB leases as well as Kubernetes readiness. This ensures the
# backup's board is warm before the fault and both gateways know about it.
replicas_ready() {
  [[ "$(sql "SELECT count(*) FROM chronorank_registry.replicas WHERE scope='fabric-a' AND ready AND expires_at > now()")" == 4 ]]
}
wait_for 60 replicas_ready
failed_node=$(k get pod flows-a-0 -o jsonpath='{.spec.nodeName}')
case "$failed_node" in "$cluster-worker"|"$cluster-worker2") ;; *) echo "Unexpected kind node: $failed_node" >&2; exit 1;; esac
pods=$(k get pods -o json)
survivor=$(jq -er --arg node "$failed_node" '[.items[] | select(.metadata.labels.app=="chronorank-query" and .spec.nodeName!=$node)] | select(length==1) | .[0].metadata.name' <<<"$pods")
for topic in "${topics[@]}"; do
  jq -e --arg topic "$topic" --arg node "$failed_node" \
    '[.items[] | select(.metadata.labels.shard==$topic and .spec.nodeName!=$node)] | length==1' <<<"$pods" >/dev/null
done
# Pin the client to the surviving gateway so a dead port-forward cannot mask
# the actual worker failover. The Go integration test kills an RPC mid-query.
forward_query "$survivor"
port=$forwarded_port
check_top() {
  curl -fsS --max-time 5 "http://127.0.0.1:$port/v1/top?scope=fabric-a&window=15m&k=2" >"$work/result" &&
    jq -e '.scope=="fabric-a" and .entries==[{"Key":"green","Score":30},{"Key":"amber","Score":19}]' "$work/result" >/dev/null
}
wait_for 35 check_top
echo "Before node loss: $(cat "$work/result")"
docker stop --time=0 "$failed_node" >/dev/null
wait_for 75 check_top
[[ "$(docker inspect -f '{{.State.Running}}' "$failed_node")" == false ]]
echo "After losing $failed_node, $survivor returned: $(cat "$work/result")"
