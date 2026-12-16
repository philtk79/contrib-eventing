#!/usr/bin/env bash
# End-to-end check that orgs only get their own events, against an
# installation made by SAMPLE_PROVIDER=1 hack/install.sh. Two orgs get events
# from the sample provider and the membership adapter; three Subscriptions see
# org A only, org B only, and every org. Then the checks behind the Trigger
# filters are tried one by one: a Trigger whose org filter is gone, events
# posted straight to the delivery guard, the NetworkPolicy in front of it, and
# sink hosts allowed for some orgs only. Leaves the installation as it found
# it.
source "$(dirname "$0")/../hack/lib.sh"
source "$ROOT/hack/steps/00-preflight.sh" >/dev/null

failed=0
pass() { printf '  ok    %s\n' "$*"; }
fail() { printf '  FAIL  %s\n' "$*"; failed=1; }

SAMPLE=sample-provider
EXPORT=sample.provider.example.io
TYPE=io.example.sample.ping.v1alpha1
GRANTED=io.platform-mesh.iam.membership.granted.v1alpha1
ORG_A=$ORG
ORG_B=iso-e2e-$RANDOM
SINK_NS=eventing-demo-sink
# Allowed for org A only; hack/steps/60-deploy.sh sets it up.
ORG_SINK=http://sink.eventing-demo-org-sink.svc.cluster.local
EVENTING_WS=$(eventing_workspace)
SAMPLE_WS=$(provider_workspace "$SAMPLE")
admin() { kcp "$EVENTING_WS" "$@"; }
sinks=(iso-a iso-b iso-all)
sink_logs() { kind_kubectl -n "$SINK_NS" logs "deploy/$1" --tail=-1; }
# within <seconds> <command...>: like wait_for, but reports instead of exiting.
within() {
  local timeout=$1 start=$SECONDS
  shift
  until "$@" >/dev/null 2>&1; do
    ((SECONDS - start < timeout)) || return 1
    sleep 1
  done
}
ready() { [[ $(admin get subscription "$1" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}') == True ]]; }
reason() { admin get subscription "$1" -o jsonpath='{.status.conditions[?(@.type=="Ready")].reason}'; }
is_reason() { [[ $(reason "$1") == "$2" ]]; }
# trigger_of <Subscription>: its Trigger, named like the guard's path for it.
trigger_of() {
  kind_kubectl -n "$NS" get triggers -o json |
    jq -r --arg s "$1" '.items[] | select(.metadata.annotations["eventing.platform-mesh.io/subscription"] == $s) | .metadata.name'
}

# Port-forwards go through the kubelet, past the NetworkPolicies, like a
# workload that got around them would.
pf_logs=()
pfs=()
local_port() { sed -n 's/^Forwarding from 127.0.0.1:\([0-9]*\).*/\1/p' "$1" | grep .; }
# forward <variable> <target> <port>: starts a port-forward and puts its local
# port into the variable.
forward() {
  local log
  log=$(mktemp)
  # kubectl directly, not the kind_kubectl function, so $! is the kubectl process.
  kubectl --context "$KUBE_CONTEXT" -n "$NS" port-forward "$2" ":$3" >"$log" &
  pfs+=($!)
  pf_logs+=("$log")
  wait_for "the port-forward to $2" 30 local_port "$log"
  printf -v "$1" '%s' "$(local_port "$log")"
}

cleanup() {
  kind_kubectl -n "$NS" scale deploy/eventing-subscription-controller --replicas=1 >/dev/null 2>&1 || true
  for p in "${pfs[@]}"; do kill "$p" 2>/dev/null || true; done
  rm -f "${pf_logs[@]}"
  for s in "${sinks[@]}" iso-org-sink; do admin delete subscription "$s" --ignore-not-found --timeout=60s >/dev/null 2>&1 || true; done
  for s in "${sinks[@]}"; do kind_kubectl -n "$SINK_NS" delete deploy/"$s" svc/"$s" --ignore-not-found --wait=false >/dev/null 2>&1 || true; done
  release_bindings "root:orgs:$ORG_B" "$EXPORT" >/dev/null 2>&1 || true
  kcp root:orgs delete account "$ORG_B" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  "$ROOT/hack/add-member.sh" --remove "$DEMO_USER" member >/dev/null 2>&1 || true
}
trap cleanup EXIT

log "Three sinks: org A, org B, every org"
image=$(kind_kubectl -n "$SINK_NS" get deploy event-display -o jsonpath='{.spec.template.spec.containers[0].image}')
for s in "${sinks[@]}"; do
  kind_kubectl -n "$SINK_NS" create deploy "$s" --image="$image" --port=8080 >/dev/null
  kind_kubectl -n "$SINK_NS" expose deploy "$s" --port=80 --target-port=8080 >/dev/null
done
for s in "${sinks[@]}"; do kind_kubectl -n "$SINK_NS" rollout status "deploy/$s" --timeout=120s >/dev/null; done
subscribe() { # subscribe <name> <orgs as JSON, or null>
  admin apply -f - >/dev/null <<EOT
apiVersion: eventing.platform-mesh.io/v1alpha1
kind: Subscription
metadata: {name: $1}
spec:
  filter: {types: [$TYPE, $GRANTED], orgs: $2}
  sink: {uri: "http://$1.$SINK_NS.svc.cluster.local"}
  delivery: {retry: 3, backoffDelay: PT0.5S}
EOT
}
subscribe iso-a "[$ORG_A]"
subscribe iso-b "[$ORG_B]"
subscribe iso-all null
for s in "${sinks[@]}"; do wait_for "Subscription $s to be Ready" 120 ready "$s"; done
pass "Subscriptions Ready"
uri=$(kind_kubectl -n "$NS" get trigger "$(trigger_of iso-a)" -o jsonpath='{.spec.subscriber.uri}')
[[ $uri == "http://eventing-guard.$NS.svc.cluster.local/s/$(trigger_of iso-a)" ]] &&
  pass "the Trigger delivers to the guard" || fail "Trigger subscriber: $uri"
sleep 5

log "Org $ORG_B is created and binds the sample provider"
kcp root:orgs apply --as "$DEMO_USER" -f - >/dev/null <<EOT
apiVersion: core.platform-mesh.io/v1alpha1
kind: Account
metadata: {name: $ORG_B}
spec: {type: org}
EOT
kcp root:orgs wait --for=condition=Ready "account/$ORG_B" --timeout=300s >/dev/null
kcp "root:orgs:$ORG_B" apply -f - >/dev/null <<EOT
apiVersion: apis.kcp.io/v1alpha2
kind: APIBinding
metadata: {name: $EXPORT}
spec: {reference: {export: {path: $SAMPLE_WS, name: $EXPORT}}}
EOT

forward PF "svc/$SAMPLE" 80
emit() { curl -s -m 10 -o /dev/null -w '%{http_code}' -X POST "http://127.0.0.1:$PF/emit?org=$1"; }
emit_id() { curl -sf -m 10 -X POST "http://127.0.0.1:$PF/emit?org=$1"; }
accepted() { [[ $(emit "$1") == 202 ]]; }
wait_for "the ingress to take events for $ORG_B" 90 accepted "$ORG_B"

log "Each sink gets what it may see"
ids_a=() ids_b=()
for _ in 1 2 3; do
  ids_a+=("$(emit_id "$ORG_A")")
  ids_b+=("$(emit_id "$ORG_B")")
done
"$ROOT/hack/add-member.sh" "$DEMO_USER" member >/dev/null
has() { sink_logs "$1" | grep -q "id: $2"; }
all_there() { for id in "${ids_a[@]}" "${ids_b[@]}"; do has iso-all "$id" || return 1; done; }
missing() { for id in "${ids_a[@]}" "${ids_b[@]}"; do has iso-all "$id" || printf '%s ' "$id"; done; }
within 120 all_there && pass "every event reached iso-all" ||
  fail "missing at iso-all: $(missing)(of ${ids_a[*]} ${ids_b[*]})"
sleep 5
# count <sink> <ids...>: how many of the ids the sink got.
count() {
  local sink=$1 n=0 logs
  shift
  logs=$(sink_logs "$sink")
  for id in "$@"; do grep -q "id: $id" <<<"$logs" && n=$((n + 1)); done
  echo "$n"
}
[[ $(count iso-a "${ids_a[@]}") == 3 && $(count iso-a "${ids_b[@]}") == 0 ]] &&
  pass "iso-a: the 3 events of $ORG_A, none of $ORG_B" ||
  fail "iso-a: $(count iso-a "${ids_a[@]}") of $ORG_A, $(count iso-a "${ids_b[@]}") of $ORG_B"
[[ $(count iso-b "${ids_b[@]}") == 3 && $(count iso-b "${ids_a[@]}") == 0 ]] &&
  pass "iso-b: the 3 events of $ORG_B, none of $ORG_A" ||
  fail "iso-b: $(count iso-b "${ids_b[@]}") of $ORG_B, $(count iso-b "${ids_a[@]}") of $ORG_A"
orgs_at() { sink_logs "$1" | sed -n 's/^ *pmorg: //p' | sort -u | paste -sd, -; }
[[ $(orgs_at iso-a) == "$ORG_A" ]] && pass "iso-a saw only $ORG_A" || fail "orgs at iso-a: $(orgs_at iso-a)"
[[ $(orgs_at iso-b) == "$ORG_B" ]] && pass "iso-b saw only $ORG_B, including its owner grant" || fail "orgs at iso-b: $(orgs_at iso-b)"
granted_at() { sink_logs "$1" | grep -c "type: $GRANTED" || true; }
(($(granted_at iso-a) > 0 && $(granted_at iso-b) > 0)) && pass "membership events reach both orgs' sinks" ||
  fail "membership events: iso-a $(granted_at iso-a), iso-b $(granted_at iso-b)"
pmsig=$(for s in "${sinks[@]}"; do sink_logs "$s"; done | grep -ci pmsig || true)
[[ $pmsig == 0 ]] && pass "no sink saw pmsig" || fail "pmsig reached a sink $pmsig times"

# The guard's counters, through a port-forward of its own.
forward GUARD deploy/eventing-guard 8080
forward METRICS deploy/eventing-guard 9090
drops() {
  curl -s "http://127.0.0.1:$METRICS/metrics" |
    awk -v r="reason=\"$1\"" 'index($0, "eventing_guard_dropped_total{") == 1 && index($0, r) { print $2; f = 1 } END { if (!f) print 0 }'
}

log "A Trigger without its org filter still leaks nothing"
# The controller would put the filter back; it is stopped meanwhile.
kind_kubectl -n "$NS" scale deploy/eventing-subscription-controller --replicas=0 >/dev/null
kind_kubectl -n "$NS" wait --for=delete pod -l app.kubernetes.io/component=subscription-controller --timeout=120s >/dev/null 2>&1 || true
trigger=$(trigger_of iso-a)
kind_kubectl -n "$NS" patch trigger "$trigger" --type json \
  -p "[{\"op\": \"replace\", \"path\": \"/spec/filters\", \"value\": [{\"any\": [{\"exact\": {\"type\": \"$TYPE\"}}]}]}]" >/dev/null
sleep 10
before=$(drops org_not_allowed)
leak=$(emit_id "$ORG_B")
own=$(emit_id "$ORG_A")
both() { has iso-all "$leak" && has iso-a "$own"; }
wait_for "the events at iso-all and iso-a" 60 both
more_drops() { (($(drops org_not_allowed) > before)); }
within 30 more_drops && pass "the guard dropped $ORG_B's event as org_not_allowed" || fail "no org_not_allowed drop"
! has iso-a "$leak" && pass "iso-a didn't get $ORG_B's event" || fail "$ORG_B's event leaked to iso-a"
has iso-b "$leak" && pass "iso-b still got it" || fail "iso-b didn't get $ORG_B's event"
kind_kubectl -n "$NS" scale deploy/eventing-subscription-controller --replicas=1 >/dev/null
kind_kubectl -n "$NS" rollout status deploy/eventing-subscription-controller --timeout=180s >/dev/null
# A change of the Subscription makes the controller write the Trigger again.
admin annotate subscription iso-a --overwrite e2e/touched="$RANDOM" >/dev/null
filters() { kind_kubectl -n "$NS" get trigger "$trigger" -o json | jq '.spec.filters | length'; }
restored() { [[ $(filters) == 2 ]]; }
within 60 restored && pass "the controller put the org filter back" || fail "Trigger filters: $(filters)"

log "Events posted straight to the guard"
key=$(kind_kubectl -n "$NS" get secret "$PROVIDER-signing" -o json | jq -r '.data.k1 | @base64d')
# sig <key id> <key> <id> <type> <source> <org> [account]: a pmsig value.
sig() {
  python3 -I - "$@" <<'PY'
import base64, hashlib, hmac, sys
key_id, key, *fields = sys.argv[1:]
fields += [""] * (5 - len(fields))
msg = "".join(f"{len(f.encode())}:{f}\n" for f in fields).encode()
print(key_id + "." + base64.urlsafe_b64encode(hmac.new(key.encode(), msg, hashlib.sha256).digest()).decode().rstrip("="))
PY
}
SOURCE=platform-mesh.io/iso-e2e
# post_guard <delivery> <id> <org> <pmsig or empty>: the guard's status code.
post_guard() {
  curl -s -m 10 -o /dev/null -w '%{http_code}' -X POST "http://127.0.0.1:$GUARD/s/$1" \
    -H "Ce-Id: $2" -H "Ce-Specversion: 1.0" -H "Ce-Type: $TYPE" -H "Ce-Source: $SOURCE" -H "Ce-Pmorg: $3" \
    ${4:+-H "Ce-Pmsig: $4"} -H "Content-Type: application/json" -d '{}'
}
to_a=$(trigger_of iso-a) to_b=$(trigger_of iso-b)
id=iso-ok-$RANDOM
code=$(post_guard "$to_a" "$id" "$ORG_A" "$(sig k1 "$key" "$id" "$TYPE" "$SOURCE" "$ORG_A")")
[[ $code == 200 ]] && within 30 has iso-a "$id" && pass "a correctly signed event passes (the check itself works)" ||
  fail "signed event: $code"
# drop_case <description> <reason> <delivery> <id> <org> <pmsig> <sink>
drop_case() {
  local before code
  before=$(drops "$2")
  code=$(post_guard "$3" "$4" "$5" "$6")
  sleep 3
  if [[ $code == 202 ]] && (($(drops "$2") > before)) && ! has "$7" "$4"; then
    pass "$1: dropped as $2"
  else
    fail "$1: $code, $2 drops $before -> $(drops "$2"), at $7: $(has "$7" "$4" && echo yes || echo no)"
  fi
}
id=iso-forged-$RANDOM
drop_case "signed for $ORG_A, pmorg changed to $ORG_B" bad_signature "$to_b" "$id" "$ORG_B" \
  "$(sig k1 "$key" "$id" "$TYPE" "$SOURCE" "$ORG_A")" iso-b
id=iso-unsigned-$RANDOM
drop_case "no signature" bad_signature "$to_b" "$id" "$ORG_B" "" iso-b
# A key the guard doesn't have is retried, not dropped: during a rotation the
# ingress may sign with the new key before the guard has read it.
id=iso-unknown-$RANDOM
before=$(drops bad_signature)
code=$(post_guard "$to_b" "$id" "$ORG_B" "$(sig k9 "$key" "$id" "$TYPE" "$SOURCE" "$ORG_B")")
sleep 3
if [[ $code == 503 ]] && (($(drops bad_signature) == before)) && ! has iso-b "$id"; then
  pass "unknown key: 503, so Knative retries"
else
  fail "unknown key: $code, bad_signature drops $before -> $(drops bad_signature), at iso-b: $(has iso-b "$id" && echo yes || echo no)"
fi
id=iso-other-key-$RANDOM
drop_case "a key the platform doesn't have" bad_signature "$to_b" "$id" "$ORG_B" \
  "$(sig k1 "not-the-key-not-the-key-not-the-key" "$id" "$TYPE" "$SOURCE" "$ORG_B")" iso-b
id=iso-wrong-org-$RANDOM
drop_case "signed $ORG_B event to org A's Subscription" org_not_allowed "$to_a" "$id" "$ORG_B" \
  "$(sig k1 "$key" "$id" "$TYPE" "$SOURCE" "$ORG_B")" iso-a

log "Only the broker filter reaches the guard"
# in_pod <image> <command...>: the command's output, from a fresh pod in "default".
in_pod() {
  local pod=iso-probe-$RANDOM image=$1 phase="" i
  shift
  kind_kubectl -n default run "$pod" --restart=Never --quiet --image="$image" --command -- "$@" >/dev/null
  for ((i = 0; i < 120; i++)); do
    phase=$(kind_kubectl -n default get pod "$pod" -o jsonpath='{.status.phase}' 2>/dev/null || true)
    [[ $phase == Succeeded || $phase == Failed ]] && break
    sleep 1
  done
  [[ $phase == Succeeded || $phase == Failed ]] && kind_kubectl -n default logs "$pod" 2>/dev/null || true
  kind_kubectl -n default delete pod "$pod" --wait=false >/dev/null 2>&1 || true
}
code=$(in_pod curlimages/curl:8.5.0 curl -s -m 5 -o /dev/null -w '%{http_code}' -X POST \
  "http://eventing-guard.$NS.svc.cluster.local/s/$to_a" -H "Ce-Id: probe" -H "Ce-Specversion: 1.0" \
  -H "Ce-Type: $TYPE" -H "Ce-Source: probe" -H "Ce-Pmorg: $ORG_A" -d '{}')
[[ $code == 000 ]] && pass "another pod can't reach the guard" || fail "guard from another pod: ${code:-no output from the probe pod}"

log "Sink hosts allowed for some orgs only"
admin apply -f - >/dev/null <<EOT
apiVersion: eventing.platform-mesh.io/v1alpha1
kind: Subscription
metadata: {name: iso-org-sink}
spec:
  filter: {types: [$TYPE], orgs: [$ORG_B]}
  sink: {uri: "$ORG_SINK"}
EOT
within 60 is_reason iso-org-sink SinkNotAllowed && pass "orgs [$ORG_B]: SinkNotAllowed" || fail "orgs [$ORG_B]: $(reason iso-org-sink)"
admin patch subscription iso-org-sink --type json -p '[{"op": "remove", "path": "/spec/filter/orgs"}]' >/dev/null
within 60 is_reason iso-org-sink SinkNotAllowed && pass "no orgs: SinkNotAllowed" || fail "no orgs: $(reason iso-org-sink)"
admin patch subscription iso-org-sink --type merge -p "{\"spec\":{\"filter\":{\"orgs\":[\"$ORG_A\"]}}}" >/dev/null
within 60 ready iso-org-sink && pass "orgs [$ORG_A]: Ready" || fail "orgs [$ORG_A]: $(reason iso-org-sink)"
admin patch subscription iso-org-sink --type merge -p "{\"spec\":{\"filter\":{\"orgs\":[\"$ORG_A\",\"$ORG_B\"]}}}" >/dev/null
within 60 is_reason iso-org-sink SinkNotAllowed && pass "orgs [$ORG_A, $ORG_B]: SinkNotAllowed" || fail "orgs [$ORG_A, $ORG_B]: $(reason iso-org-sink)"

echo
echo "guard drops by reason:"
curl -s "http://127.0.0.1:$METRICS/metrics" | grep '^eventing_guard' | sed 's/^/  /'

if ((failed)); then
  echo "isolation e2e failed"
  exit 1
fi
echo "isolation e2e passed"
