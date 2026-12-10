#!/usr/bin/env bash
# Regenerates deepcopy code, the CRDs and the kcp APIResourceSchemas from api/.
# Tool versions match the Platform Mesh monorepo (tools/Taskfile.yaml).
set -euo pipefail
cd "$(dirname "$0")/.."

CONTROLLER_GEN="go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.21.0"
APIGEN="go run github.com/kcp-dev/sdk/cmd/apigen@v0.33.1"

$CONTROLLER_GEN object:headerFile=hack/boilerplate.go.txt paths=./api/...
$CONTROLLER_GEN crd paths=./api/... output:crd:dir=config/crd

# apigen turns the CRDs into APIResourceSchemas, the form kcp exports APIs in.
# Schemas are immutable, so apigen puts the date and commit into the name. The
# APIExports have to point at those names; we keep our hand-written exports and
# only update the references.
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
$APIGEN --input-dir config/crd --output-dir "$tmp"

# resource plural, group, the file its schema goes to, the export that lists it
resources=(
	"subscriptions eventing.platform-mesh.io apiexport.yaml"
	"eventtypeclaims eventing.platform-mesh.io apiexport.yaml"
	"eventpublishers providers.eventing.platform-mesh.io apiexport-providers.yaml"
)
for r in "${resources[@]}"; do
	read -r plural group export <<<"$r"
	schema=config/kcp/provider/apiresourceschema-$plural.yaml
	mv "$tmp/apiresourceschema-$plural.$group.yaml" "$schema"
	name=$(sed -n 's/^  name: //p' "$schema" | head -1)
	sed -i "/^      name: $plural\$/{n;s/^\(      schema: \).*/\1$name/}" "config/kcp/provider/$export"
done
