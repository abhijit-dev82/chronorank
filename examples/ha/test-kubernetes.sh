#!/usr/bin/env bash
# Run on a Linux host with Docker, kind, kubectl, jq, curl, openssl and GNU timeout.
# Build chronorank:ha first. All Kubernetes operations target a fresh kind cluster.
set -euo pipefail

manifests="$(cd "$(dirname "$0")" && pwd)/kubernetes"
export KIND_EXPERIMENTAL_PROVIDER=docker
for tool in docker kind kubectl jq curl openssl timeout; do command -v "$tool" >/dev/null; done
docker image inspect chronorank:ha >/dev/null
cluster="chronorank-ha-$(openssl rand -hex 6)"
if [[ -n "$(docker ps -aq --filter "label=io.x-k8s.kind.cluster=$cluster")" ]]; then
  echo "Refusing to use the existing $cluster cluster." >&2
  exit 1
fi

umask 077
work=$(mktemp -d)
export KUBECONFIG="$work/kubeconfig"
owned=()
forward=""
k() { kubectl --context="kind-$cluster" --namespace=default "$@"; }
cleanup() {
  status=$?
  set +e
  if ((status)); then
    k --request-timeout=5s get pods -o wide
    k --request-timeout=5s get events --sort-by=.lastTimestamp | tail -25
    for label in chronorank-query chronorank-worker; do
      timeout 15 kubectl --context="kind-$cluster" -n default logs -l "app=$label" --tail=25 --prefix
    done
    for id in "${owned[@]}"; do docker logs --tail=12 "$id" 2>&1; done
  fi
  if [[ -n "$forward" ]]; then kill "$forward" 2>/dev/null; fi
  if ((${#owned[@]})); then docker rm -fv "${owned[@]}" >/dev/null; fi
  kind delete cluster --name "$cluster"
  rm -rf -- "$work"
  exit "$status"
}
trap cleanup EXIT
kind create cluster --name "$cluster" --wait 120s --kubeconfig "$KUBECONFIG" --config - <<'YAML'
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
- role: control-plane
- role: worker
- role: worker
YAML
kind load docker-image chronorank:ha --name "$cluster"
# This fault targets a worker node. Keep this test cluster's DNS on the
# control plane so DNS restart timing does not dominate replica failover.
kubectl --context="kind-$cluster" -n kube-system patch deploy coredns --type=merge \
  -p "{\"spec\":{\"replicas\":1,\"template\":{\"spec\":{\"nodeSelector\":{\"kubernetes.io/hostname\":\"$cluster-control-plane\"}}}}}"
kubectl --context="kind-$cluster" -n kube-system rollout status deploy/coredns --timeout=90s

# Dedicated dependencies on the nodes' bridge keep data isolated from the host
# and remain available when a worker node dies. Kafka must advertise a routable IP.
pg=$(docker run -d --network kind -e POSTGRES_PASSWORD=smoke -e POSTGRES_DB=flowrank postgres:16)
owned+=("$pg")
ip() { docker inspect -f '{{(index .NetworkSettings.Networks "kind").IPAddress}}' "$1"; }
dsn="postgres://postgres:smoke@$(ip "$pg"):5432/flowrank?sslmode=disable"
broker=$(docker run -d --network kind -e KAFKA_NODE_ID=1 -e KAFKA_PROCESS_ROLES=broker,controller \
  -e KAFKA_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CONTROLLER_LISTENER_NAMES=CONTROLLER -e KAFKA_CONTROLLER_QUORUM_VOTERS=1@127.0.0.1:9093 \
  -e KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR=1 -e CLUSTER_ID=4L6g3nShT-eMCtK--X86sw \
  -e 'KAFKA_HEAP_OPTS=-Xms256m -Xmx384m' apache/kafka:3.9.1 /bin/bash -ec \
  'addr=$(hostname -i | tr " " "\n" | grep -m1 "^[0-9]*\."); export KAFKA_ADVERTISED_LISTENERS="PLAINTEXT://$addr:9092"; exec /etc/kafka/docker/run')
owned+=("$broker")
bootstrap="$(ip "$broker"):9092"
kafka() { timeout 75s docker exec -i "$broker" "/opt/kafka/bin/$1.sh" --bootstrap-server "$bootstrap" "${@:2}"; }
wait_for() {
  local until_sec=$((SECONDS + $1)); shift
  until "$@"; do
    if ((SECONDS >= until_sec)); then echo "Timed out waiting for $1" >&2; return 1; fi
    sleep 1
  done
}
wait_for 45 docker exec "$pg" pg_isready -q -h 127.0.0.1 -U postgres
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
sql() { docker exec "$pg" psql -XqAt -U postgres -d flowrank -c "$1"; }
samples_archived() { [[ "$(sql 'SELECT count(*) FROM flow_samples')" == 2 ]]; }
wait_for 60 samples_archived

# This CA and its server keys exist only for this test cluster.
openssl req -x509 -newkey rsa:2048 -nodes -days 1 -subj /CN=chronorank-smoke-ca \
  -keyout "$work/ca.key" -out "$work/ca.crt" >/dev/null 2>&1
for pair in 'chronorank-registry-tls:chronorank-registry' 'chronorank-worker-tls:*.chronorank-workers'; do
  secret=${pair%%:*}; hostname=${pair#*:}
  openssl req -new -newkey rsa:2048 -nodes -subj "/CN=$hostname" \
    -keyout "$work/server.key" -out "$work/request" >/dev/null 2>&1
  printf 'subjectAltName=DNS:%s\nextendedKeyUsage=serverAuth\n' "$hostname" >"$work/extensions"
  openssl x509 -req -in "$work/request" -CA "$work/ca.crt" -CAkey "$work/ca.key" -CAcreateserial \
    -days 1 -extfile "$work/extensions" -out "$work/server.crt" >/dev/null 2>&1
  k create secret tls "$secret" --cert="$work/server.crt" --key="$work/server.key"
done
k create secret generic chronorank-access --from-literal=FLOWRANK_DSN="$dsn" \
  --from-literal=CHRONORANK_REGISTRY_DSN="$dsn" --from-literal=CHRONORANK_REGISTRY_TOKEN="$(openssl rand -hex 24)"
k create configmap chronorank-config --from-literal=KAFKA_BROKER="$bootstrap" --from-file=ca.crt="$work/ca.crt"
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
k port-forward --address=127.0.0.1 "pod/$survivor" :8090 >"$work/forward" 2>&1 &
forward=$!
wait_for 15 grep -q 'Forwarding from 127.0.0.1:' "$work/forward"
port=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\).*/\1/p' "$work/forward" | head -1)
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
