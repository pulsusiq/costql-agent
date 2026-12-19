#!/usr/bin/env bash
# ci/build.sh ARCH : the release build of costql-agent (its main package is ./cmd/costql-agent) for one
# architecture, used by the release, the reproducibility rebuild and nothing else. Writes
# dist/costql-agent-linux-ARCH and
# dist/costql-agent-VERSION-linux-ARCH.tar.gz (VERSION: the tag without its v). Reproducible by
# construction: no cgo, -trimpath, no build id, vcs stamping from the commit, archive entries ordered and
# dated from the commit.
set -euo pipefail
a="$1"; v="${GITHUB_REF_NAME#v}"; v="${v//\//-}"
mkdir -p dist
CGO_ENABLED=0 GOOS=linux GOARCH="$a" go build -trimpath -buildvcs=true -ldflags "-s -w -buildid=" -o "dist/costql-agent-linux-$a" ./cmd/costql-agent
go version -m "dist/costql-agent-linux-$a" | grep -q 'vcs.modified=false' || { echo "::error::build from a modified tree"; exit 1; }
tar --sort=name --mtime="@$(git log -1 --format=%ct)" --owner=0 --group=0 --numeric-owner -C dist -cf - "costql-agent-linux-$a" | gzip -n > "dist/costql-agent-$v-linux-$a.tar.gz"
