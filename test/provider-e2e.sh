#!/usr/bin/env bash
# End-to-end check of providers publishing their own events, against an
# installation made by SAMPLE_PROVIDER=1 hack/install.sh. Leaves the
# installation as it found it.
source "$(dirname "$0")/../hack/lib.sh"
source "$ROOT/hack/steps/00-preflight.sh" >/dev/null

failed=0
pass() { printf '  ok    %s\n' "$*"; }
fail() { printf '  FAIL  %s\n' "$*"; failed=1; }

SAMPLE=sample-provider
EXPORT=sample.provider.example.io
TYPE=io.example.sample.ping.v1alpha1
sub=sample-pings-to-event-display
EVENTING_WS=$(eventing_workspace)
SAMPLE_CLUSTER=$(provider_cluster "$SAMPLE")
SAMPLE_WS=$(provider_workspace "$SAMPLE")
admin() { kcp "$EVENTING_WS" "$@"; }
provider() { kcp "$SAMPLE_WS" "$@"; }
org() { kcp "root:orgs:$ORG" "$@"; }
INGRESS_URL=http://eventing-ingress.$NS.svc.cluster.local
SOURCE=platform-mesh.io/providers/$SAMPLE_CLUSTER/$EXPORT
sink_logs() { kind_kubectl -n eventing-demo-sink logs deploy/event-display --tail=-1; }
# within <seconds> <command...>: like wait_for, but reports instead of exiting.
within() {
  local timeout=$1 start=$SECONDS
  shift
  until "$@" >/dev/null 2>&1; do
    ((SECONDS - start < timeout)) || return 1
    sleep 1
  done
}

bind_sample() {
  org apply -f - >/dev/null <<EOT
apiVersion: apis.kcp.io/v1alpha2
kind: APIBinding
metadata: {name: $EXPORT}
spec: {reference: {export: {path: $SAMPLE_WS, name: $EXPORT}}}
EOT
}

# The sample provider's /emit, through a port-forward.
pf_log=$(mktemp)
# kubectl directly, not the kind_kubectl function, so $! is the kubectl process.
kubectl --context "$KUBE_CONTEXT" -n "$NS" port-forward "svc/$SAMPLE" :80 >"$pf_log" &
pf=$!
cleanup() {
  kill "$pf" 2>/dev/null || true
  rm -f "$pf_log"
  admin delete subscription "$sub" --ignore-not-found --timeout=60s >/dev/null 2>&1 || true
  bind_sample >/dev/null 2>&1 || true
}
trap cleanup EXIT
pf_port() { sed -n 's/^Forwarding from 127.0.0.1:\([0-9]*\).*/\1/p' "$pf_log" | grep .; }
wait_for "the port-forward" 30 pf_port
PF=$(pf_port)
# emit <org> [query]: the status code the sample provider got from the ingress.
emit() { curl -s -m 10 -o /dev/null -w '%{http_code}' -X POST "http://127.0.0.1:$PF/emit?org=$1${2:+&$2}"; }
# emit_id <org> [query]: the id of an accepted event.
emit_id() { curl -sf -m 10 -X POST "http://127.0.0.1:$PF/emit?org=$1${2:+&$2}"; }

# post <url> <token> <type>: posts an event to the ingress from a pod.
post() {
  # The pod's output is sometimes lost when it ends quickly, so try again.
  local code
  for _ in 1 2 3 4 5; do
    code=$(post_once "$@")
    [[ -n $code ]] && break
  done
  echo "$code"
}
post_once() {
  local pod="e2e-probe-$RANDOM"
  kind_kubectl -n default run "$pod" --restart=Never --image=curlimages/curl:8.5.0 --command --     curl -s -m 5 -o /dev/null -w 'HTTPCODE=%{http_code}
' -X POST "$1" -H "Ce-Id: forged" -H "Ce-Specversion: 1.0"     -H "Ce-Type: $3" -H "Ce-Source: forged" -H "Ce-Pmorg: $ORG" -H "Content-Type: application/json"     ${2:+-H "Authorization: Bearer $2"} -d '{}' >/dev/null 2>&1 || true
  for _ in $(seq 30); do
    [[ $(kind_kubectl -n default get pod "$pod" -o jsonpath='{.status.phase}' 2>/dev/null) == Succeeded ]] && break
    sleep 1
  done
  kind_kubectl -n default logs "$pod" 2>/dev/null | grep -o 'HTTPCODE=[0-9]*' | head -1 | cut -d= -f2 || true
  kind_kubectl -n default delete pod "$pod" --wait=false >/dev/null 2>&1 || true
}

log "The provider is set up"
admin get clusterrolebinding "eventing-providers-bind-$SAMPLE_CLUSTER" >/dev/null 2>&1 &&
  pass "the provider workspace may bind the providers export" || fail "no grant for $SAMPLE_CLUSTER"
publisher=eventpublisher.providers.eventing.platform-mesh.io
url=$(provider get "$publisher" sample -o jsonpath='{.status.url}')
[[ $(provider get "$publisher" sample -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}') == True ]] &&
  pass "EventPublisher Ready" || fail "EventPublisher not Ready"
[[ $url == "$INGRESS_URL/providers/$SAMPLE_CLUSTER/sample" ]] && pass "status.url is $url" || fail "status.url: $url"
owner=$(admin get eventtypeclaim "$TYPE" -o jsonpath='{.spec.owner}' 2>&1)
[[ $owner == "$SAMPLE_CLUSTER" ]] && pass "$TYPE is claimed for the provider" || fail "owner of $TYPE: $owner"
active() { [[ $(admin get eventtypeclaim "$TYPE" -o jsonpath='{.status.ownerActive}') == true ]]; }
wait_for "the claim's owner to show active" 60 active
admin get eventtypeclaims | head -1 | grep -q "OWNER ACTIVE *CONFLICTS *AGE" &&
  pass "kubectl get eventtypeclaims shows the owner and the conflicts" || fail "columns: $(admin get eventtypeclaims | head -1)"
# Type ownership relies on types never changing.
out=$(provider patch "$publisher" sample --type=merge -p '{"spec":{"types":["io.example.sample.other.v1alpha1"]}}' 2>&1) &&
  fail "spec.types could be changed" ||
  { grep -q "types can't be changed" <<<"$out" && pass "spec.types can't be changed" || fail "patching spec.types: $out"; }
[[ $(org get apibinding "$EXPORT" -o jsonpath='{.status.phase}') == Bound ]] &&
  pass "$ORG bound $EXPORT" || fail "$ORG has not bound $EXPORT"

log "A platform admin gets the provider's events"
admin apply -f - >/dev/null <<EOT
apiVersion: eventing.platform-mesh.io/v1alpha1
kind: Subscription
metadata: {name: $sub}
spec:
  filter: {types: [$TYPE]}
  sink: {uri: "http://event-display.eventing-demo-sink.svc.cluster.local"}
  delivery: {retry: 3}
EOT
sub_ready() { [[ $(admin get subscription "$sub" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}') == True ]]; }
wait_for "the Subscription to be Ready" 120 sub_ready
sleep 5
id=$(emit_id "$ORG") && pass "202 for $ORG" || fail "emit for $ORG failed"
at_sink() { sink_logs | grep -q "id: $1"; }
wait_for "the event at the sink" 60 at_sink "$id"
event=$(sink_logs | grep -B6 -A10 "id: $id")
grep -q "pmorg: $ORG" <<<"$event" && pass "pmorg" || fail "pmorg missing"
grep -q "source: $SOURCE" <<<"$event" && pass "source is set by the ingress" || fail "source: $(grep source: <<<"$event")"

log "The ingress sets the source"
id=$(emit_id "$ORG" "source=forged") || id=none
wait_for "the event at the sink" 60 at_sink "$id"
event=$(sink_logs | grep -B6 -A10 "id: $id")
grep -q "source: $SOURCE" <<<"$event" && ! grep -q "source: forged" <<<"$event" &&
  pass "a source the provider chose is overwritten" || fail "source: $(grep source: <<<"$event")"

log "What the ingress refuses"
code=$(emit "$ORG" "type=io.example.sample.undeclared.v1alpha1")
[[ $code == 403 ]] && pass "undeclared type: 403" || fail "undeclared type: $code"
code=$(emit "$ORG" "type=io.platform-mesh.iam.user.created.v1alpha1")
[[ $code == 403 ]] && pass "reserved type: 403" || fail "reserved type: $code"
code=$(emit not-bound-org)
[[ $code == 403 ]] && pass "org that did not bind the export: 403" || fail "org without binding: $code"
code=$(post "$url" "$(kind_kubectl -n default create token default --audience contrib-eventing)" "$TYPE")
[[ $code == 403 ]] && pass "ServiceAccount that is not declared: 403" || fail "undeclared ServiceAccount: $code"
code=$(post "$url" "" "$TYPE")
[[ $code == 401 ]] && pass "no token: 401" || fail "no token: $code"
sa_token=$(kind_kubectl -n "$NS" create token "$SAMPLE" --audience contrib-eventing)
code=$(post "$INGRESS_URL" "$sa_token" "$TYPE")
[[ $code == 403 ]] && pass "provider token at the adapters path: 403" || fail "provider at /: $code"
code=$(post "$INGRESS_URL/providers/$SAMPLE_CLUSTER/other" "$sa_token" "$TYPE")
[[ $code == 403 ]] && pass "undeclared EventPublisher name: 403" || fail "other name: $code"

log "Only the platform can let a workspace bind the providers export"
bind_providers() {
  org --as "$DEMO_USER" apply -f - 2>&1 <<EOT
apiVersion: apis.kcp.io/v1alpha2
kind: APIBinding
metadata: {name: providers.eventing.platform-mesh.io}
spec: {reference: {export: {path: $EVENTING_WS, name: providers.eventing.platform-mesh.io}}}
EOT
}
if out=$(bind_providers); then
  fail "the org owner bound the providers export"
  org delete apibinding providers.eventing.platform-mesh.io --ignore-not-found --wait=false >/dev/null 2>&1 || true
else
  grep -qi 'forbidden\|permission\|not allowed' <<<"$out" && pass "refused: ${out##*: }" || fail "refused for another reason: $out"
fi

log "Unbinding the export stops the events, binding it again restarts them"
org delete apibinding "$EXPORT" --timeout=60s >/dev/null
refused() { [[ $(emit "$ORG") == 403 ]]; }
within 30 refused && pass "403 after the org unbound" || fail "not 403 after the unbind: $(emit "$ORG")"
bind_sample
accepted() { [[ $(emit "$ORG") == 202 ]]; }
within 60 accepted && pass "202 after the org bound again" || fail "not 202 after the bind: $(emit "$ORG")"

log "An operator takes the type away and gives it back"
ready() { provider get "$publisher" sample -o jsonpath="{.status.conditions[?(@.type==\"Ready\")].$1}"; }
admin patch eventtypeclaim "$TYPE" --type=merge -p '{"spec":{"owner":""}}' >/dev/null
within 30 refused && pass "403 while $TYPE has no owner" || fail "not 403 without an owner: $(emit "$ORG")"
conflict() { [[ $(ready reason) == TypeConflict ]]; }
within 90 conflict && pass "the EventPublisher shows TypeConflict: $(ready message)" || fail "EventPublisher: $(ready reason)"
admin patch eventtypeclaim "$TYPE" --type=merge -p "{\"spec\":{\"owner\":\"$SAMPLE_CLUSTER\"}}" >/dev/null
within 60 accepted && pass "202 once the operator gave the type back" || fail "not 202 after giving it back: $(emit "$ORG")"
back() { [[ $(ready status) == True ]]; }
within 90 back && pass "the EventPublisher is Ready again" || fail "EventPublisher: $(ready reason)"

log "Many events in a row"
start=$SECONDS bad=0
for _ in $(seq 200); do
  [[ $(emit "$ORG") == 202 ]] || bad=$((bad + 1))
done
took=$((SECONDS - start))
((bad == 0)) && ((took < 10)) && pass "200 events, all 202, in ${took}s" || fail "$bad of 200 were not 202, took ${took}s"

log "Events for one account"
acc_a=e2e-acc-a acc_b=e2e-acc-b
account_cleanup() {
  for acc in "$acc_a" "$acc_b"; do
    kcp "root:orgs:$ORG:$acc" delete apibinding "$EXPORT" --ignore-not-found --wait=false >/dev/null 2>&1 || true
    org delete account.core.platform-mesh.io "$acc" --ignore-not-found --wait=false >/dev/null 2>&1 || true
  done
}
trap 'account_cleanup; cleanup' EXIT
for acc in "$acc_a" "$acc_b"; do
  org apply --as "$DEMO_USER" -f - >/dev/null <<EOT
apiVersion: core.platform-mesh.io/v1alpha1
kind: Account
metadata: {name: $acc}
spec: {type: account}
EOT
  org wait --for=condition=Ready "account.core.platform-mesh.io/$acc" --timeout=180s >/dev/null
done
org_cluster=$(org get accountinfo account -o jsonpath='{.spec.account.generatedClusterId}')
id_a=$org_cluster/$acc_a
id_b=$org_cluster/$acc_b
has_info() { [[ -n $(kcp "root:orgs:$ORG:$1" get accountinfo account -o jsonpath='{.spec.account.name}' 2>/dev/null) ]]; }
wait_for "the AccountInfos of the accounts" 120 has_info "$acc_a"
wait_for "the AccountInfos of the accounts" 120 has_info "$acc_b"

# The org bound the export: all its accounts are covered.
id=$(emit_id "$ORG" "account=$id_a") && pass "202 for an account of the org that bound" || fail "account of the bound org: $(emit "$ORG" "account=$id_a")"
wait_for "the event at the sink" 60 at_sink "$id"
grep -q "pmaccount: $id_a" <<<"$(sink_logs | grep -B8 -A10 "id: $id")" && pass "pmaccount arrives at the sink" || fail "pmaccount missing at the sink"
code=$(emit "$ORG" "account=$org_cluster/nobody")
[[ $code == 403 ]] && pass "unknown account: 403" || fail "unknown account: $code"

# Only the account bound it: that account, and nothing else.
org delete apibinding "$EXPORT" --timeout=60s >/dev/null
kcp "root:orgs:$ORG:$acc_a" apply -f - >/dev/null <<EOT
apiVersion: apis.kcp.io/v1alpha2
kind: APIBinding
metadata: {name: $EXPORT}
spec: {reference: {export: {path: $SAMPLE_WS, name: $EXPORT}}}
EOT
account_a_ok() { [[ $(emit "$ORG" "account=$id_a") == 202 ]]; }
within 60 account_a_ok && pass "202 for the account that bound" || fail "the account that bound: $(emit "$ORG" "account=$id_a")"
code=$(emit "$ORG" "account=$id_b")
[[ $code == 403 ]] && pass "another account of the org: 403" || fail "another account: $code"
code=$(emit "$ORG")
[[ $code == 403 ]] && pass "the org without account: 403" || fail "org only: $code"
code=$(emit not-bound-org "account=$id_a")
[[ $code == 403 ]] && pass "account with the wrong org: 403" || fail "wrong org: $code"
kcp "root:orgs:$ORG:$acc_a" delete apibinding "$EXPORT" --timeout=60s >/dev/null
bind_sample
within 60 accepted && pass "202 for the org after it bound again" || fail "org rebind: $(emit "$ORG")"

log "The adapters still publish at /"
code=$(post "$INGRESS_URL" "" "$TYPE")
[[ $code == 401 ]] && pass "/ without token: 401" || fail "/ without token: $code"
granted() { sink_logs | grep -c "type: io.platform-mesh.iam.membership.granted" || true; }
# Only if the platform admin's membership Subscription is there.
if admin get subscription memberships-to-event-display >/dev/null 2>&1; then
  before=$(granted)
  "$ROOT/hack/add-member.sh" "$DEMO_USER" member >/dev/null
  more_granted() { (($(granted) > before)); }
  within 60 more_granted && pass "a membership event arrives" || fail "no membership event"
  "$ROOT/hack/add-member.sh" --remove "$DEMO_USER" member >/dev/null
fi

if ((failed)); then
  echo "provider e2e failed"
  exit 1
fi
echo "provider e2e passed"
