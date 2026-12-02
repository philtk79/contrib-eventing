#!/usr/bin/env bash
# Builds the OCM component of a release into a CTF archive:
#   [CHART_DIR=<dir>] [OCM_DIR=<dir>] hack/ocm-component.sh <version> <image reference> <ctf path>
# CHART_DIR and OCM_DIR (relative to the repository) default to charts/eventing
# and ocm; the sample provider builds its component from test/sample-provider.
# Then: ocm transfer ctf --overwrite <ctf path> <registry>
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
(($# == 3)) || { echo "usage: $0 <version> <image reference> <ctf path>" >&2; exit 1; }
version=$1 image=$2 ctf=$3
chart_dir=${CHART_DIR:-charts/eventing}
ocm_dir=${OCM_DIR:-ocm}
chart_name=$(basename "$chart_dir")
command -v ocm >/dev/null || { echo "error: ocm is not installed" >&2; exit 1; }
# The component pins the image, so a tag pushed again can't change it.
[[ $image =~ ^[^@]+/[^/@]+:[^:/@]+@sha256:[0-9a-f]{64}$ ]] ||
  { echo "error: $image needs a tag and a digest, <repository>:<tag>@sha256:<digest>" >&2; exit 1; }

# Flux needs the chart's version to be its OCI tag. The chart's image is the
# component's, so a fork or a local registry pulls what it built. Stamped in a
# copy, the checkout stays as it is.
tmp=$(mktemp -d)
trap 'rm -r "$tmp"' EXIT
mkdir -p "$tmp/charts"
cp -R "$root/$ocm_dir" "$tmp/ocm"
cp -R "$root/$chart_dir" "$tmp/charts/$chart_name"
sed -e "s/^version: .*/version: $version/" -e "s/^appVersion: .*/appVersion: \"$version\"/" \
  "$root/$chart_dir/Chart.yaml" >"$tmp/charts/$chart_name/Chart.yaml"
# The tag with the digest, so the chart pulls the same image.
repository=${image%%@*} && repository=${repository%:*}
sed -e "s|^  repository: .*|  repository: $repository|" -e "s|^  tag: .*|  tag: \"${image#"$repository":}\"|" \
  "$root/$chart_dir/values.yaml" >"$tmp/charts/$chart_name/values.yaml"
grep -qx "  repository: $repository" "$tmp/charts/$chart_name/values.yaml" ||
  { echo "error: could not set image.repository in values.yaml" >&2; exit 1; }

ocm add components --create --templater=go --file "$ctf" "$tmp/ocm/component-constructor.yaml" -- \
  VERSION="$version" IMAGE="$image"
