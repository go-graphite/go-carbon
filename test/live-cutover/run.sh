#!/usr/bin/env bash
# Launch with an already selected eight-CPU affinity and a private assets dir.
set -euo pipefail

root=$(realpath -- "${1:?private assets directory}")
test -x "$root/v1-bkmaster-b18adeeb"
test ! -e "$root/rehearsal"
mkdir -m 700 "$root/tmp"
export TMPDIR="$root/tmp" CARBON_LIVE_CUTOVER_DIR="$root"
export GOTOOLCHAIN=go1.27.0 GOMAXPROCS=8 CGO_ENABLED=1
export LC_ALL=C

finish() {
    local rc=$?
    printf '%s\n' "$rc" > "$root/status.partial"
    mv "$root/status.partial" "$root/status"
}
trap finish EXIT
trap 'exit 143' TERM
trap 'exit 130' INT

date -Is
taskset -pc "$$"
go version
timeout 240 go build -mod=vendor -trimpath -o "$root/carbon-v2" .
timeout 120 go build -mod=vendor -trimpath -o "$root/native-convert" ./internal/v2convert/cmd
sha256sum "$root/v1-bkmaster-b18adeeb" "$root/carbon-v2" "$root/native-convert"
go test -mod=vendor -trimpath -timeout 16m -count=1 -v -run '^TestLiveCutover$' ./test/live-cutover
