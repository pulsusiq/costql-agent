#!/usr/bin/env bash
# ci/image-index.sh IMAGE GIT_TAG : the two-platform index from digests/digests-<arch>/, tagged with the
# version (the Git tag without its v; a "+" of build metadata, which an image tag cannot hold, becomes "_");
# prints the index digest. Exit 1 if a platform's digest is missing or the index cannot be made or read.
set -euo pipefail
image="$1" v="${2#v}"; v="${v//+/_}"; refs=()
for a in $(jq -r '.[].arch' .github/release-targets.json); do  # the release targets' one owner
  d="$( { ls "digests/digests-$a" 2>/dev/null || true; } | head -n1)"  # an absent directory is "no digest" too
  [ -n "$d" ] || { echo "::error::no pushed digest for linux/$a" >&2; exit 1; }
  refs+=("$image@sha256:$d")
done
docker buildx imagetools create -t "$image:$v" "${refs[@]}" >&2
docker buildx imagetools inspect "$image:$v" --format '{{json .Manifest}}' | jq -re .digest
