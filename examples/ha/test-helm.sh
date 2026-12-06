#!/usr/bin/env bash
# Install the default managed v2 chart in a disposable kind cluster and
# verify the original handle on a different gateway after an actual pod loss.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(cd "$here/../.." && pwd)
command -v helm >/dev/null
command -v go >/dev/null
source "$here/testdata/kind-fixture.sh"
k label namespace default pod-security.kubernetes.io/enforce=restricted

for topic in east-metrics west-metrics; do
  kafka kafka-topics --create --topic "$topic" --partitions 4 --replication-factor 1
done
helm lint --strict "$root/charts/chronorank"
release=(chronorank "$root/charts/chronorank" --kube-context "kind-$cluster" -n default --wait --timeout 6m)
helm install "${release[@]}" --set-string "kafka.broker=$bootstrap"

pair_caught_up() {
  local scope=$1 shard=$2 epoch=$3 barrier=$4
  # The test producer is idle at this barrier, so every position must match.
  [[ $(sql "SELECT count(*) FROM chronorank_registry.replicas r
    JOIN chronorank_ownership.progress p USING(scope,shard_id,replica_id,instance_id)
    WHERE r.scope='$scope' AND r.shard_id='$shard' AND p.epoch=$epoch AND r.ready
      AND r.expires_at > now() AND p.offsets='$barrier'::jsonb") == 2 ]]
}
empty_cut='{"0":0,"1":0,"2":0,"3":0}'
for pair in 'east a' 'east b' 'west c' 'west d'; do
  read -r scope shard <<<"$pair"
  wait_for 45 pair_caught_up "$scope" "$shard" 1 "$empty_cut"
done
# Both scopes begin empty. All four partition barriers are exclusively zero.
for scope in east west; do
  k exec -i deploy/chronorank-query -- /rankownership -action activate \
    -scope "$scope" -expected 0 -epoch 1 -cut - <<<"$empty_cut"
done
query_pods=$(k get pods -l app.kubernetes.io/component=query,app.kubernetes.io/instance=chronorank -o json |
  jq -er '[.items[].metadata.name] | sort | select(length==2) | .[]')
forward_query "$(head -1 <<<"$query_pods")"
first="http://127.0.0.1:$forwarded_port"
forward_query "$(tail -1 <<<"$query_pods")"
second="http://127.0.0.1:$forwarded_port"

# Mounting host paths would couple the test to the Docker daemon's filesystem.
# Copy the static producer into an ephemeral container on the Kafka bridge.
arch=$(docker image inspect chronorank:ha -f '{{.Architecture}}')
CGO_ENABLED=0 GOOS=linux GOARCH="$arch" go -C "$root/examples/flowrank" build \
  -o "$work/produce" "$here/testdata/produce.go"
chmod 755 "$work/produce"
produce() {
  local scope=$1 manifest id
  manifest=$(k exec deploy/chronorank-query -- /rankownership -action show -scope "$scope")
  id=$(docker create -i --network kind --entrypoint /produce chronorank:ha "$bootstrap" "$manifest")
  owned+=("$id")
  docker cp "$work/produce" "$id:/produce"
  docker start -ai "$id"
  [[ $(docker inspect -f '{{.State.ExitCode}}' "$id") == 0 ]]
}
floor=$(date -u -d '2 minutes ago' '+%Y-%m-%dT%H:%M:00Z')
cert_end=$(date -u -d "$floor + 1 minute" '+%Y-%m-%dT%H:%M:%SZ')
expires=$(date -u -d '30 minutes' '+%Y-%m-%dT%H:%M:%SZ')
start="${floor%:00Z}:05.123Z"
end="${floor%:00Z}:05.124Z"
sample() {
  jq -cn --arg flow "$1" --argjson score "$2" --arg at "$3" \
    '{at:$at,tenant:"blue",flow:$flow,bytes:$score}'
}
seed() {
  sample amber "$1" "$start"
  sample moss "$2" "$start"
  sample iris "$3" "$start"
  sample cedar "$4" "$start"
  sample pine "$5" "$start"
  sample pine 999 "$end" # The exclusive millisecond boundary must be excluded.
}
seed 19 11 30 14 3 >"$work/east.ndjson"
seed 24 8 21 16 7 >"$work/west.ndjson"
produce east <"$work/east.ndjson"
produce west <"$work/west.ndjson"
archived() {
  [[ $(sql "SELECT count(*) FROM flow_samples WHERE topic='$1-metrics'") == "$2" ]]
}
archive_cut() {
  sql "SELECT json_object_agg(partition_id,next_offset ORDER BY partition_id) FROM flow_archive_cursors WHERE topic='$1-metrics'"
}
publish() {
  local scope=$1 offsets
  offsets=$(archive_cut "$scope")
  jq -cn --arg scope "$scope" --argjson epoch "${2:-1}" --argjson cut "$offsets" --arg floor "$floor" --arg end "$cert_end" --arg expires "$expires" \
    '{scope:$scope,topic:($scope+"-metrics"),epoch:$epoch,metric_id:"json:bytes",offsets:$cut,start:$floor,end:$end,watermark:$end,expires:$expires}' |
    k exec -i deploy/chronorank-query -- /rankcut
}
wait_for 45 archived east 6
wait_for 45 archived west 6
east_revision=$(publish east)
west_revision=$(publish west)

# The initial reads have exactly one possible east/b contributor. Restore its
# sibling and require two ready leases before taking down that known contributor.
east_b=chronorank-east-e1-b
k scale "statefulset/$east_b" --replicas=1
only_replica() {
  [[ $(sql "SELECT replica_id FROM chronorank_registry.replicas WHERE scope='east' AND shard_id='b' AND ready AND expires_at > now() ORDER BY replica_id") == "$1" ]]
}
wait_for 60 only_replica "$east_b-0"

resolve() {
  jq -cn --arg start "$start" --arg end "$end" '{scopes:["west","east"],start:$start,end:$end}' |
    curl -fsS --max-time 15 -H 'Content-Type: application/json' --data-binary @- "$1/v2/handles"
}
handle=$(resolve "$first" | jq -er --arg e "$east_revision" --arg w "$west_revision" \
  'select(.complete and [.members[].revision]==[$e,$w]) | .handle | select(length>0)')
read_boards() {
  local url=$1 token=$2 file=$3
  curl -fsSG --max-time 15 --data-urlencode "handle=$token" --data-urlencode group=blue \
    --data-urlencode k=2 "$url/v2/handles/top" | jq -S . >"$work/top.$file" || return 1
  curl -fsSG --max-time 15 --data-urlencode "handle=$token" --data-urlencode group=blue \
    --data-urlencode key=pine "$url/v2/handles/point" | jq -S . >"$work/point.$file" || return 1
}
assert_pins() {
  jq -e --arg e "$east_revision" --arg w "$west_revision" --arg start "$start" --arg end "$end" '
    .complete and .start==$start and .end==$end and [.members[].scope]==["east","west"]
    and [.members[].result.revision]==[$e,$w] and all(.members[]; .status=="covered"
      and .result.complete and .revision==.result.revision and .result.start==$start and .result.end==$end)
  ' "$1" >/dev/null
}
read_boards "$first" "$handle" before
assert_pins "$work/top.before"
assert_pins "$work/point.before"
jq -e '[.members[].result.entries | map([.Key,.Score])] == [[["iris",30],["amber",19]],[["amber",24],["iris",21]]]' "$work/top.before" >/dev/null
jq -e 'all(.members[]; .result.found) and [.members[].result.entries | map([.Key,.Score])] == [[["pine",3]],[["pine",7]]]' "$work/point.before" >/dev/null

k scale "statefulset/$east_b" --replicas=2
k rollout status "statefulset/$east_b" --timeout=2m
# A continuously running worker reports new progress at the next minute tick.
wait_for 90 pair_caught_up east b 1 "$(archive_cut east)"
# A newly resolved handle sees the correction; the old one must never switch.
sample pine 100 "$start" >"$work/correction.ndjson"
produce east <"$work/correction.ndjson"
wait_for 45 archived east 7
new_revision=$(publish east)
[[ "$new_revision" != "$east_revision" ]]
new_handle=$(resolve "$second" | jq -er --arg e "$new_revision" --arg w "$west_revision" \
  'select(.complete and [.members[].revision]==[$e,$w]) | .handle')
read_boards "$second" "$new_handle" corrected
jq -e '.complete and [.members[].result.entries | map([.Key,.Score])] ==
  [[["pine",103],["iris",30]],[["amber",24],["iris",21]]]' "$work/top.corrected" >/dev/null
jq -e '.complete and all(.members[]; .result.found) and [.members[].result.entries | map([.Key,.Score])] ==
  [[["pine",103]],[["pine",7]]]' "$work/point.corrected" >/dev/null

# Cordon the disposable workers so the StatefulSet cannot race this check by
# replacing ordinal zero. Existing gateway pods and the warm sibling stay up.
k cordon "$cluster-worker" "$cluster-worker2"
k delete pod "$east_b-0" --wait=true --timeout=90s
wait_for 60 only_replica "$east_b-1"
read_boards "$second" "$handle" after
only_replica "$east_b-1"
for op in top point; do
  cmp "$work/$op.before" "$work/$op.after"
done
echo "PASS managed v2: both gateways returned identical pinned Top-2 and point results across east/b worker failover and a newer east revision."

# Move east P1/P3 from b to c, preserving west's epoch and certificate.
k uncordon "$cluster-worker" "$cluster-worker2"
helm get values chronorank --kube-context "kind-$cluster" -n default --all -o json |
  jq '(.scopes[] | select(.name=="east")).stagedEpoch = {epoch:2,partitionOwners:["a","c","a","c"]}' >"$work/overlap.json"
helm upgrade "${release[@]}" -f "$work/overlap.json"
active_epoch() {
  k exec deploy/chronorank-query -- /rankownership -action show -scope "$1" | jq -er '.epoch'
}
[[ $(active_epoch east) == 1 ]] # Staging must leave the serving epoch active.
barrier=$(archive_cut east)
for owner in a c; do
  wait_for 45 pair_caught_up east "$owner" 2 "$barrier"
done
k exec -i deploy/chronorank-query -- /rankownership -action activate \
  -scope east -expected 1 -epoch 2 -cut - <<<"$barrier"
jq '(.scopes[] | select(.name=="east")) |=
  (.epoch=.stagedEpoch.epoch | .partitionOwners=.stagedEpoch.partitionOwners | del(.stagedEpoch))' \
  "$work/overlap.json" >"$work/promoted.json"
helm upgrade "${release[@]}" -f "$work/promoted.json"
[[ $(active_epoch east) == 2 && $(active_epoch west) == 1 ]]
[[ -z $(k get statefulsets -l chronorank.io/scope=east,chronorank.io/epoch=1 -o name) ]]
promoted_revision=$(publish east 2)
promoted_handle=$(resolve "$first" | jq -er --arg e "$promoted_revision" --arg w "$west_revision" \
  'select(.complete and [.members[].ownership_epoch]==[2,1] and [.members[].revision]==[$e,$w]) | .handle')
read_boards "$first" "$promoted_handle" promoted
for op in top point; do
  jq -e --slurpfile prev "$work/$op.corrected" '
    .complete and [.members[].result.entries]==[$prev[0].members[].result.entries]' "$work/$op.promoted" >/dev/null
done
echo "PASS Helm cutover: east/c serves the moved partitions at epoch 2, rankings match across cutover, and west remains pinned to epoch 1."
