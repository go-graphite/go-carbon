#!/usr/bin/env bash
# Run in the repo root on Linux with a private TMPDIR and 8 assigned CPUs.
set -euo pipefail

names=$1
shift
scratch=$(mktemp -d "$TMPDIR/v2-walk.XXXXXXXX")
trap 'du -sk "$scratch"; rm -rf -- "$scratch"' EXIT
export V2_WALK_ROOT=$scratch V2_WALK_NAMES=$names
if [[ ${V2_WALK_DEFAULT_GC:-0} == 1 ]]; then
    unset GOGC
else
    export GOGC=100
fi
unset GOMEMLIMIT

go test -trimpath -c -o "$scratch/carbon.test" ./carbon
if [[ -n ${V2_WALK_BASE_PATCH:-} ]]; then
    mkdir -p "$scratch/base/carbonserver"
    cp carbonserver/{carbonserver,incremental_index}.go "$scratch/base/carbonserver/"
    printf '%s' "$V2_WALK_BASE_PATCH" | base64 -d | gzip -d >"$scratch/base.patch"
    (cd "$scratch/base" && git apply -R "$scratch/base.patch")
    python3 - "$PWD" "$scratch" <<'PY' >"$scratch/base.json"
import json
import pathlib
import sys

checkout, scratch = map(pathlib.Path, sys.argv[1:])
replacements = {
    str(checkout / path): str(scratch / 'base' / path)
    for path in ('carbonserver/carbonserver.go', 'carbonserver/incremental_index.go')
}
print(json.dumps({'Replace': replacements}))
PY
    go test -trimpath -overlay="$scratch/base.json" -c -o "$scratch/base.test" ./carbon
fi
cd carbon
run() {
    V2_WALK_MODE=$1 V2_WALK_PROFILE=$2 "$scratch/$3.test" -test.v -test.run '^TestV2WalkRSS$' -test.timeout=7m
}
if [[ $names != 0 ]]; then
    run seed 0 carbon
fi
for arm in "$@"; do
    echo "WALK_ARM $arm"
    case "$arm" in
        v1|v2) run "$arm" 0 carbon ;;
        v1-profile|v2-profile) run "${arm%-profile}" 1 carbon ;;
        base) run v2 0 base ;;
        base-profile) run v2 1 base ;;
        gate) "$scratch/carbon.test" -test.v -test.run '^TestV2CopiedClassicMappedIndex$' ;;
        mutation)
            if "$scratch/base.test" -test.v -test.run '^TestV2CopiedClassicMappedIndex/cold$' >"$scratch/mutation.log" 2>&1; then
                echo 'Baseline passed the new test unexpectedly' >&2
                exit 1
            fi
            cat "$scratch/mutation.log"
            grep -q 'classic inventory did not use a mapped snapshot' "$scratch/mutation.log"
            echo 'WALK_MUTATION rejected_heap_classic_index'
            ;;
        *) echo "Invalid arm $arm" >&2; exit 2 ;;
    esac
done
