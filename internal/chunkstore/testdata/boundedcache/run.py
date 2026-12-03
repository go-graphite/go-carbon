#!/usr/bin/env python3
"""Compare CLOCK-Pro before/after, using temporary source overlays, never editing vendor.

GOTOOLCHAIN=go1.27.0 python3 internal/chunkstore/testdata/boundedcache/run.py
Use --baseline-ref to select the pre-fork consumer revision (default: initial base).
"""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--count", type=int, default=3)
    parser.add_argument("--baseline-ref", default="bdccf168a6ca3575d0d44a4e937f46f6688577f2")
    parser.add_argument("--race", action="store_true", help="enable Go race detection")
    parser.add_argument("--arm", choices=("before", "after", "both"), default="both")
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[4]
    relative = "vendor/github.com/cockroachdb/pebble/internal/cache/clockpro.go"
    source = root / relative
    baseline = subprocess.check_output(
        ["git", "show", f"{args.baseline_ref}:{relative}"], cwd=root, text=True
    )
    for arm, code in (("before", baseline), ("after", source.read_text())):
        if args.arm != "both" and args.arm != arm:
            continue
        changes = {
            "type shard struct {": "type shard struct {\n debugCold, debugHot, debugTest, debugEvictions uint64",
            "func (c *shard) runHandCold(countColdDebug, sizeColdDebug int64) {":
                "func (c *shard) runHandCold(countColdDebug, sizeColdDebug int64) {\n c.debugCold++",
            "func (c *shard) runHandHot() {": "func (c *shard) runHandHot() {\n c.debugHot++",
            "func (c *shard) runHandTest() {": "func (c *shard) runHandTest() {\n c.debugTest++",
            "e.setValue(nil)\n\t\t\te.ptype = etTest":
                "c.debugEvictions++\n\t\t\te.setValue(nil)\n\t\t\te.ptype = etTest",
        }
        for old, new in changes.items():
            if code.count(old) != 1:
                raise SystemExit("Cache source changed; review counter instrumentation")
            code = code.replace(old, new)
        with tempfile.TemporaryDirectory(prefix="bounded-cache-") as temporary:
            temporary = Path(temporary)
            instrumented = temporary / "clockpro.go"
            instrumented.write_text(code)
            overlay = temporary / "overlay.json"
            overlay.write_text(json.dumps({"Replace": {
                str(source): str(instrumented),
                str(source.parent / "bounded_scan_test.go"):
                    str(Path(__file__).with_name("bounded_scan_test.go")),
            }}))
            env = dict(os.environ, CACHE_ARM=arm)
            env.setdefault("GOTOOLCHAIN", "go1.27.0")
            subprocess.run([
                "go", "test", *(["-race"] if args.race else []), "-overlay", str(overlay),
                "github.com/cockroachdb/pebble/internal/cache",
                "-run", "^TestBoundedScan$", "-v", "-count", str(args.count),
            ], cwd=root, env=env, check=True)


if __name__ == "__main__":
    main()
