# Common disposable-cluster fixture for the legacy and managed HA tests.
# Callers use bash with errexit, nounset and pipefail.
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
forwards=()
k() { kubectl --context="kind-$cluster" --namespace=default "$@"; }
cleanup() {
  status=$?
  set +e
  if ((status)); then
    k --request-timeout=5s get pods -o wide
    k --request-timeout=5s get events --sort-by=.lastTimestamp | tail -25
    for selector in app=chronorank-query app=chronorank-worker app.kubernetes.io/instance=chronorank; do
      timeout 15 kubectl --context="kind-$cluster" -n default logs -l "$selector" --all-containers --tail=25 --prefix
    done
    for id in "${owned[@]}"; do docker logs --tail=12 "$id" 2>&1; done
  fi
  for pid in "${forwards[@]}"; do kill "$pid" 2>/dev/null; done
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
sql() { docker exec "$pg" psql -XqAt -U postgres -d flowrank -c "$1"; }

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

# Forward directly to a particular gateway to exercise cross-pod reads.
forward_query() {
  local pod=$1 log="$work/forward-$1"
  k port-forward --address=127.0.0.1 "pod/$pod" :8090 >"$log" 2>&1 &
  forwards+=("$!")
  wait_for 20 grep -q 'Forwarding from 127.0.0.1:' "$log"
  forwarded_port=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9]*\).*/\1/p' "$log" | head -1)
}
