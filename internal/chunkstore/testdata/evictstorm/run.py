#!/usr/bin/env python3
"""Run the cache eviction reproduction without modifying vendored sources.

Usage: GOTOOLCHAIN=go1.27.0 python3 internal/chunkstore/testdata/evictstorm/run.py
The Go overlay adds counters and a test only for the lifetime of this command.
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
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[4]
    source = root / "vendor/github.com/cockroachdb/pebble/internal/cache/clockpro.go"
    code = source.read_text()
    changes = {
        "type shard struct {": "type shard struct {\n debugCold, debugEvictions uint64",
        "func (c *shard) runHandCold(countColdDebug, sizeColdDebug int64) {":
            "func (c *shard) runHandCold(countColdDebug, sizeColdDebug int64) {\n c.debugCold++",
        "e.setValue(nil)\n\t\t\te.ptype = etTest":
            "c.debugEvictions++\n\t\t\te.setValue(nil)\n\t\t\te.ptype = etTest",
    }
    for old, new in changes.items():
        if code.count(old) != 1:
            raise SystemExit("Cache source changed; review counter instrumentation first")
        code = code.replace(old, new)
    with tempfile.TemporaryDirectory(prefix="cache-evictstorm-") as temporary:
        temporary = Path(temporary)
        instrumented = temporary / "clockpro.go"
        instrumented.write_text(code)
        overlay = temporary / "overlay.json"
        overlay.write_text(json.dumps({"Replace": {
            str(source): str(instrumented),
            str(source.parent / "evictstorm_test.go"):
                str(Path(__file__).resolve().with_name("evictstorm_test.go")),
        }}))
        env = dict(os.environ)
        env.setdefault("GOTOOLCHAIN", "go1.27.0")
        result = subprocess.run([
            "go", "test", "-overlay", str(overlay),
            "github.com/cockroachdb/pebble/internal/cache",
            "-run", "^TestEvictStorm$", "-v", "-count", str(args.count),
        ], cwd=root, env=env, check=False)
        return result.returncode


if __name__ == "__main__":
    raise SystemExit(main())
