#!/usr/bin/env bash
# ci/security/go-gates.sh GATE ARCH : one Go gate on the module in the current directory, for one
# shipped architecture, with this repository's configuration (REPO, default: this script's repository).
#   lint      golangci-lint with .golangci.yml (gosec, staticcheck, govet and the standard set)
#   vuln      govulncheck; fails on a called vulnerability not in security/accepted.toml
#   licences  go-licenses: every dependency under an allowed licence
set -euo pipefail
gate="$1" arch="$2"; repo="${REPO:-$(cd "$(dirname "$0")/../.." && pwd)}"
export CGO_ENABLED=0 GOOS=linux GOARCH="$arch"
case "$gate" in
  lint) golangci-lint run --config "$repo/.golangci.yml" ./... ;;
  vuln) out="$(mktemp)"; govulncheck -format json ./... > "$out"
        python3 "$repo/ci/security/accepted.py" govulncheck "$repo/security/accepted.toml" "$out" ;;
  licences) go-licenses check ./... --allowed_licenses=AGPL-3.0,Apache-2.0,MIT,BSD-2-Clause,BSD-3-Clause,ISC,Zlib,0BSD,CC0-1.0,Unlicense,BSL-1.0,MPL-2.0 ;;
  *) echo "go-gates.sh: unknown gate $gate" >&2; exit 2 ;;
esac
