# Builds the image, loads it into the kind node and pushes it to the registry.
# The chart runs the loaded one with pullPolicy IfNotPresent, the OCM component
# pins the pushed one by digest. The tag is a hash of the Go sources: a code
# change rolls out new pods, an unchanged checkout changes nothing.

source_hash=$(cd "$ROOT" && find go.mod go.sum main.go cmd api internal config/kcp -type f -print0 | sort -z |
  xargs -0 sha256sum | sha256sum | cut -c1-12)
IMAGE_TAGGED=${IMAGE%:*}:dev-$source_hash

# registry_digest <repository> <tag>: the digest of the tag in the registry, if it is there.
registry_digest() {
  local headers
  headers=$(curl -sfI -H 'Accept: application/vnd.oci.image.index.v1+json, application/vnd.oci.image.manifest.v1+json, application/vnd.docker.distribution.manifest.list.v2+json, application/vnd.docker.distribution.manifest.v2+json' \
    "http://localhost:$REGISTRY_PORT/v2/$1/manifests/$2") || return 0
  tr -d '\r' <<<"$headers" | awk 'tolower($1) == "docker-content-digest:" {print $2}'
}

# ship_image <Dockerfile target> <image:tag>: builds the target if needed,
# loads it into the kind node and pushes it to the registry. Sets
# SHIPPED_DIGEST to its digest there. The sample provider ships its own image
# with it (hack/steps/70-sample-provider.sh).
ship_image() {
  local target=$1 tagged=$2 name built=false
  name=${tagged##*/} && name=${name%:*}
  build() {
    $built && return
    built=true
    docker image inspect "$tagged" >/dev/null 2>&1 && return
    log "Building the image $tagged"
    docker build -q --target "$target" -t "$tagged" "$ROOT" >/dev/null
  }

  if docker exec "$KIND_NODE" ctr --namespace=k8s.io images ls -q | grep -qx "docker.io/${tagged}\|${tagged}"; then
    log "Image $tagged is already loaded"
  else
    build
    if command -v kind >/dev/null; then
      kind load docker-image --name "${KIND_NODE%-control-plane}" "$tagged" >/dev/null
    else
      # This is what kind load does under the hood.
      docker save "$tagged" | docker exec -i "$KIND_NODE" ctr --namespace=k8s.io images import - >/dev/null
    fi
  fi

  SHIPPED_DIGEST=$(registry_digest "$name" "${tagged##*:}")
  if [[ -z $SHIPPED_DIGEST ]]; then
    build
    log "Pushing the image to $REGISTRY"
    docker tag "$tagged" "localhost:$REGISTRY_PORT/$name:${tagged##*:}"
    docker push -q "localhost:$REGISTRY_PORT/$name:${tagged##*:}" >/dev/null
    SHIPPED_DIGEST=$(registry_digest "$name" "${tagged##*:}")
    [[ -n $SHIPPED_DIGEST ]] || die "image $name:${tagged##*:} is not in $REGISTRY after the push"
  fi
}

ship_image eventing "$IMAGE_TAGGED"
# Used by 60-deploy.sh.
# shellcheck disable=SC2034
IMAGE_DIGEST=$SHIPPED_DIGEST
