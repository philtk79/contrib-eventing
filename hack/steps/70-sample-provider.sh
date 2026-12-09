# Installs the sample provider next to eventing, only with SAMPLE_PROVIDER=1:
# a provider with its own ManagedProvider (so its own provider workspace), that
# declares the events it publishes and posts them to the ingress. The demo
# organization binds its export, so it is the org the events are for. See
# docs/providers.md.
[[ ${SAMPLE_PROVIDER:-} == 1 ]] || return 0

SAMPLE=sample-provider
SAMPLE_COMPONENT=github.com/platform-mesh/contrib-eventing-sample-provider
SAMPLE_EXPORT=sample.provider.example.io

# Its own image, from the Dockerfile's sample-provider target: the eventing
# image ships no test code.
# source_hash is from 50-image.sh.
# shellcheck disable=SC2154
sample_source_hash=$({
  echo "$source_hash"
  cd "$ROOT" && find test/sample-provider -name '*.go' -type f -print0 | sort -z | xargs -0 sha256sum
} | sha256sum | cut -c1-12)
SAMPLE_IMAGE_TAGGED=${IMAGE%:*}-sample-provider:dev-$sample_source_hash
ship_image sample-provider "$SAMPLE_IMAGE_TAGGED"
SAMPLE_IMAGE_PUSHED=$REGISTRY:5000/${SAMPLE_IMAGE_TAGGED##*/}@$SHIPPED_DIGEST

sample_hash=$({
  cd "$ROOT" && find test/sample-provider hack/ocm-component.sh -type f -print0 | sort -z | xargs -0 sha256sum
  echo "$SAMPLE_IMAGE_PUSHED"
} | sha256sum | cut -c1-12)
SAMPLE_VERSION=$(component_version "$SAMPLE" "$sample_hash")
push_component "$SAMPLE_COMPONENT" "$SAMPLE_VERSION" test/sample-provider/chart test/sample-provider/ocm "$SAMPLE_IMAGE_PUSHED"

log "Applying ManagedProvider $SAMPLE (component $SAMPLE_VERSION)"
# host_aliases is from 60-deploy.sh.
# shellcheck disable=SC2154
jq -n --arg ns "$NS" --arg name "$SAMPLE" --arg version "$SAMPLE_VERSION" --arg component "$SAMPLE_COMPONENT" \
  --arg registry "http://$REGISTRY:5000/ocm" --arg image "$SAMPLE_IMAGE_TAGGED" --arg ws "$EVENTING_WS" \
  --argjson aliases "$host_aliases" '{
  apiVersion: "providers.platform-mesh.io/v1alpha1",
  kind: "ManagedProvider",
  metadata: {name: $name, namespace: $ns},
  spec: {
    platformMeshRef: {name: "platform-mesh"},
    cleanupOnDelete: true,
    runtimeDeployments: [{ocm: {
      name: $name, registry: $registry, component: $component, version: $version, insecure: true,
      values: {
        image: {repository: ($image | sub(":[^:]*$"; "")), tag: ($image | sub("^.*:"; "")), pullPolicy: "IfNotPresent"},
        eventingExportPath: $ws,
        hostAliases: $aliases
      }
    }}]
  }
}' | kind_kubectl apply -f - >/dev/null

sample_settled() {
  kind_kubectl -n "$NS" get helmrelease "$SAMPLE" -o json | jq -e --arg v "$SAMPLE_VERSION" '
    (.status.lastAttemptedRevision // "" | startswith($v + "+")) and
    any(.status.conditions[]?; .type == "Ready" and .status != "Unknown")'
}
wait_for "Flux to install chart $SAMPLE_VERSION" 300 sample_settled
ready=$(kind_kubectl -n "$NS" get helmrelease "$SAMPLE" -o json | jq -r '.status.conditions[] | select(.type == "Ready")')
[[ $(jq -r .status <<<"$ready") == True ]] || die "HelmRelease $NS/$SAMPLE failed: $(jq -r .message <<<"$ready")"
kind_kubectl -n "$NS" wait --for=condition=Ready "managedprovider/$SAMPLE" --timeout=120s >/dev/null
SAMPLE_WS=$(provider_workspace "$SAMPLE")
log "The sample provider is in $SAMPLE_WS"

# The provider sets itself up: its export, the binding of the providers export
# and its EventPublisher. It is ready to publish when the declaration is.
sample_declared() {
  kcp "$SAMPLE_WS" get eventpublisher.providers.eventing.platform-mesh.io sample -o json |
    jq -e 'any(.status.conditions[]?; .type == "Ready" and .status == "True") and (.status.url // "") != ""'
}
wait_for "the sample provider's EventPublisher to be Ready" 300 sample_declared

# The org gets the provider's events by binding its export.
log "Binding $SAMPLE_EXPORT in $ORG"
kcp "root:orgs:$ORG" apply -f - >/dev/null <<EOT
apiVersion: apis.kcp.io/v1alpha2
kind: APIBinding
metadata:
  name: $SAMPLE_EXPORT
spec:
  reference:
    export:
      path: $SAMPLE_WS
      name: $SAMPLE_EXPORT
EOT
kcp "root:orgs:$ORG" wait --for=jsonpath='{.status.phase}'=Bound "apibinding/$SAMPLE_EXPORT" --timeout=120s >/dev/null
