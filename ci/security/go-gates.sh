#!/usr/bin/env bash
# ci/security/go-gates.sh GATE ARCH : one Go gate on the module in the current directory, for one
# shipped architecture, with this repository's configuration (REPO, default: this script's repository).
#   lint      golangci-lint with .golangci.yml (gosec, staticcheck, govet and the standard set)
#   vuln      govulncheck; fails on a called vulnerability not in security/accepted.toml
#   licences  go-licenses: every dependency under an allowed licence
#   inventory go-licenses report (CSV) and save (the texts) into out/; the module itself is left out of
#             save, which refuses to copy its AGPL-3.0 text. Both run even if one fails.
set -euo pipefail
gate="$1" arch="$2"; repo="${REPO:-$(cd "$(dirname "$0")/../.." && pwd)}"
export CGO_ENABLED=0 GOOS=linux GOARCH="$arch"
case "$gate" in
  lint) golangci-lint run --config "$repo/.golangci.yml" ./... ;;
  vuln) mkdir -p out; o="out/govulncheck-linux-$arch.json"  # kept only if govulncheck finished: a stream it
        # cut short is valid JSON that reads as clean, so the report must see it as missing instead
        govulncheck -format json ./... > "$o.partial" || { echo "::error::govulncheck linux/$arch failed: its report is not kept"; exit 1; }
        mv "$o.partial" "$o"
        python3 "$repo/ci/security/accepted.py" govulncheck "$repo/security/accepted.toml" "$o" ;;
  licences) go-licenses check ./... --allowed_licenses=AGPL-3.0,Apache-2.0,MIT,BSD-2-Clause,BSD-3-Clause,ISC,Zlib,0BSD,CC0-1.0,Unlicense,BSL-1.0,MPL-2.0 ;;
  inventory) mkdir -p out; rc=0
        # the file names are the contract's (ci/security/assets.json), which the report and publication read too
        name() { jq -r --arg k "$1" '.ecosystems.go[$k]' "$repo/ci/security/assets.json" | sed "s/{arch}/$arch/"; }
        go-licenses report ./... > "out/$(name licence_inventory)" || rc=1
        go-licenses save ./... --save_path "out/$(name licence_texts)" --ignore "$(go list -m)" || rc=1
        exit $rc ;;
  *) echo "go-gates.sh: unknown gate $gate" >&2; exit 2 ;;
esac
