#!/usr/bin/env bash
# ci/security/self_test.sh : every PR security gate, run with this repository's own configuration on a
# planted bad input (must fail, with the expected message) and on its clean twin (must pass). Inputs are
# made in a temporary directory at run time, so no vulnerable module, licence or secret is ever committed.
set -uo pipefail
repo="$(cd "$(dirname "$0")/../.." && pwd)"; tmp="$(mktemp -d)"; today="$(date -u +%F)"; bad=0
expect() { # expect NAME WANT(fail|pass) PATTERN -- COMMAND...
  local name="$1" want="$2" pat="$3"; shift 4
  out="$("$@" 2>&1)"; rc=$?
  if { [ "$want" = fail ] && [ $rc -ne 0 ] && grep -q -- "$pat" <<<"$out"; } || { [ "$want" = pass ] && [ $rc -eq 0 ]; }
  then echo "ok   $name ($want, exit $rc)"; else echo "FAIL $name: wanted $want${pat:+ with '$pat'}, got exit $rc"; echo "$out" | tail -5; bad=1; fi
}
module() { # module DIR GO-SOURCE [go.mod lines...] : a main module with one file
  mkdir -p "$1"; printf '%s\n' "$2" > "$1/main.go"; cp "$repo/LICENSE" "$1/"
  printf 'module example.com/planted\n\ngo 1.22\n' > "$1/go.mod"; local l; for l in "${@:3}"; do echo "$l" >> "$1/go.mod"; done
  (cd "$1" && go mod tidy >/dev/null 2>&1)
}
gate() { (cd "$1" && REPO="$repo" "$repo/ci/security/go-gates.sh" "$2" amd64); }
# Go vulnerabilities: golang.org/x/text v0.3.7 with the vulnerable function called; its twin only imports it
module "$tmp/vuln" 'package main
import ("fmt"; "golang.org/x/text/language")
func main() { t, _, _ := language.ParseAcceptLanguage("en-US"); fmt.Println(t) }' 'require golang.org/x/text v0.3.7'
module "$tmp/vuln-twin" 'package main
import ("fmt"; "golang.org/x/text/language")
func main() { fmt.Println(language.English) }' 'require golang.org/x/text v0.3.7'
expect vuln-planted fail GO-2022-1059 -- gate "$tmp/vuln" vuln
expect vuln-twin pass "" -- gate "$tmp/vuln-twin" vuln
# Go accepted file: the same finding accepted, then accepted but expired (a copy of this repository)
for c in live expired; do
  mkdir -p "$tmp/$c/ci/security" "$tmp/$c/security"; cp "$repo/ci/security/"*.{sh,py} "$tmp/$c/ci/security/"; cp "$repo/.golangci.yml" "$tmp/$c/"
  rec="$today" exp="$(date -u -d '+30 days' +%F)"; [ $c = expired ] && rec=2026-01-01 exp=2026-01-02
  printf '[[accepted]]\nid = "GO-2022-1059"\npackage = "golang.org/x/text"\nreason = "self-test"\nrecorded = %s\nexpires = %s\n' "$rec" "$exp" > "$tmp/$c/security/accepted.toml"
done
expect accepted-in-force pass "" -- bash -c "cd '$tmp/vuln' && '$tmp/live/ci/security/go-gates.sh' vuln amd64"
expect accepted-expired fail GO-2022-1059 -- bash -c "cd '$tmp/vuln' && '$tmp/expired/ci/security/go-gates.sh' vuln amd64"
# Go licences: a dependency whose licence is GPL-2.0
mkdir -p "$tmp/gpl"; printf 'module example.com/gpl\n\ngo 1.22\n' > "$tmp/gpl/go.mod"; printf 'package gpl\n\nfunc F() int { return 1 }\n' > "$tmp/gpl/gpl.go"
cp "$repo/ci/security/fixtures/GPL-2.0.txt" "$tmp/gpl/LICENSE"   # the GPL-2.0 text, kept here so the case needs no network
module "$tmp/lic" 'package main
import ("fmt"; "example.com/gpl")
func main() { fmt.Println(gpl.F()) }' 'require example.com/gpl v0.0.0' 'replace example.com/gpl => ../gpl'
module "$tmp/lic-twin" 'package main
func main() {}'
expect licence-planted fail "GPL-2.0" -- gate "$tmp/lic" licences
expect licence-twin pass "" -- gate "$tmp/lic-twin" licences
# Go lint: a shell command built from input (gosec G204)
module "$tmp/lint" 'package main
import ("os"; "os/exec")
func main() { _ = exec.Command("sh", "-c", os.Args[1]).Run() }'
expect lint-planted fail G204 -- gate "$tmp/lint" lint
expect lint-twin pass "" -- gate "$tmp/lic-twin" lint
# Secrets: a key-shaped string committed in a scratch repository, with this repository's ignore file
# (from here to the end, the file is the same in both repositories)
for c in sec sec-twin; do
  git init -q "$tmp/$c"; cp "$repo/.gitleaksignore" "$tmp/$c/"
  if [ $c = sec ]; then echo "aws_access_key_id = AKIA$(printf 'QX7RTM2K4BVN6PLW')" > "$tmp/$c/c.txt"; else echo ok > "$tmp/$c/c.txt"; fi
  git -C "$tmp/$c" add -A && git -C "$tmp/$c" -c user.name=t -c user.email=t@t commit -qm x
done
expect secret-planted fail aws-access-token -- gitleaks git "$tmp/sec" --no-banner --redact -v
expect secret-twin pass "" -- gitleaks git "$tmp/sec-twin" --no-banner --redact
# Workflows: an unpinned action (zizmor) and an undefined expression (actionlint)
for c in wf wf-twin; do mkdir -p "$tmp/$c/.github/workflows"; done
pin=actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1
wf() { printf 'name: t\non: push\npermissions: {}\njobs:\n  j:\n    runs-on: ubuntu-latest\n    steps:\n      - uses: %s\n        with: { persist-credentials: false }\n      - run: echo "%s"\n' "$1" "$2"; }
wf actions/checkout@v4 '${{ github.nosuch }}' > "$tmp/wf/.github/workflows/t.yml"; wf "$pin # v7.0.1" ok > "$tmp/wf-twin/.github/workflows/t.yml"
expect pin-planted fail unpinned-uses -- zizmor --offline --min-severity low --config "$repo/.github/zizmor.yml" "$tmp/wf/.github/workflows"
expect pin-twin pass "" -- zizmor --offline --min-severity low --config "$repo/.github/zizmor.yml" "$tmp/wf-twin/.github/workflows"
expect actionlint-planted fail nosuch -- actionlint -shellcheck= -pyflakes= "$tmp/wf/.github/workflows/t.yml"
expect actionlint-twin pass "" -- actionlint -shellcheck= -pyflakes= "$tmp/wf-twin/.github/workflows/t.yml"
# Dockerfile: an untagged base image
printf 'FROM debian\n' > "$tmp/Dockerfile.bad"; printf 'FROM debian:bookworm-slim@sha256:%064d\n' 0 > "$tmp/Dockerfile.ok"
expect dockerfile-planted fail DL3006 -- hadolint --config "$repo/.hadolint.yaml" "$tmp/Dockerfile.bad"
expect dockerfile-twin pass "" -- hadolint --config "$repo/.hadolint.yaml" "$tmp/Dockerfile.ok"
# Accepted file: an entry without a reason, and one accepted for longer than a year
printf '[[accepted]]\nid = "X-1"\npackage = "p"\nrecorded = 2026-01-01\nexpires = 2026-06-01\n' > "$tmp/noreason.toml"
printf '[[accepted]]\nid = "X-1"\npackage = "p"\nreason = "r"\nrecorded = 2026-01-01\nexpires = 2027-06-01\n' > "$tmp/long.toml"
expect accepted-no-reason fail "reason" -- python3 "$repo/ci/security/accepted.py" lint "$tmp/noreason.toml" --today 2026-02-01
expect accepted-too-long fail "365 days" -- python3 "$repo/ci/security/accepted.py" lint "$tmp/long.toml" --today 2026-02-01
expect accepted-file pass "" -- python3 "$repo/ci/security/accepted.py" lint "$repo/security/accepted.toml"
rm -rf "$tmp"; exit $bad
