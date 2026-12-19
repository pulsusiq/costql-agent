#!/usr/bin/env bash
# ci/security/scan-source.sh : the full scan of the source tree (design §2), results in out/. Every
# scan runs even if one before it failed; exit 1 if any failed or found a gating finding.
set -uo pipefail
cd "$(dirname "$0")/../.."; mkdir -p out; rc=0
run() { echo "::group::$1"; "${@:2}" || { echo "::error::$1 failed"; rc=1; }; echo "::endgroup::"; }
run "gates fail on planted input" ci/security/self_test_full.sh
run "accepted file" ci/security/accepted.py lint security/accepted.toml
# whether there is a Go module: the detect job's answer (GO_MODULE), else ci/security/detect.sh, its owner;
# the architectures: the release targets
if [ "${GO_MODULE:-$(ci/security/detect.sh go)}" = true ]; then
  for a in $(jq -r '.[].arch' .github/release-targets.json); do
    for g in vuln licences inventory; do run "Go $g ($a)" ci/security/go-gates.sh "$g" "$a"; done
  done
else echo "no go.mod yet: Go scans skipped"; fi
run "secrets, full history" gitleaks git . --no-banner --redact --report-format json --report-path out/gitleaks.json
run "source SBOM and scan" ci/security/sbom-scan.sh source dir:. --exclude './out/**'
exit $rc
