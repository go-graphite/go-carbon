#!/usr/bin/env python3
"""Compare a storectl binary with a supplied Python analysis reference.

Usage: python3 differential.py --reference analysis.py --binary ./storectl
The reference is supplied externally; no deployment paths or dependencies are
needed by the public fixtures. Disk clock and filesystem-wide usage readings
are frozen to the native observation because sequential scans cannot share them.
"""
import argparse
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
from types import SimpleNamespace
from unittest.mock import patch


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--reference', required=True)
    p.add_argument('--binary', required=True)
    p.add_argument('--only', choices=['disk', 'compare-names', 'compare-bytes', 'table'])
    args = p.parse_args()
    sys.dont_write_bytecode = True
    spec = importlib.util.spec_from_file_location('reference', args.reference)
    ref = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(ref)
    count = 0
    error_checks = 0

    def run(command, *flags, fail=False):
        proc = subprocess.run([args.binary, 'inspect', command, *map(str, flags)], capture_output=True, text=True)
        assert bool(proc.returncode) == fail, (command, proc.returncode, proc.stderr)
        return proc.stdout

    def check(command, paths, function):
        nonlocal count
        expected = function(paths)
        actual = json.loads(run(command, *paths))
        assert actual == expected, (actual, expected)
        count += 1
        return expected

    def table(command, expected, *flags):
        nonlocal count
        output = io.StringIO()
        with contextlib.redirect_stdout(output):
            ref.table(expected)
        assert run(command, '-format', 'table', *flags) == output.getvalue()
        count += 1

    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp)
        paths = [root / str(i) for i in range(3)]
        def write(rows):
            for path, records in zip(paths, rows):
                path.write_text(''.join(json.dumps(r) + '\n' for r in records))
        if args.only in (None, 'compare-names', 'table'):
            for variant in range(4):
                rows = []
                for i, names in enumerate([['a', 'b'], ['a', 'c'], ['a', 'c', 'd']]):
                    records = [dict(type='name', name=n, kind=1, policy='same' if not variant or i == 0 else str(i)) for n in names]
                    if variant == 2:
                        records.insert(1, dict(type='name', name='aa', kind=0))
                    if variant == 3:
                        records = []
                    rows.append(records + [dict(type='summary', sample_mod=1000, sample_live=sum(r['kind'] == 1 for r in records), missing_files=i)])
                write(rows)
                result = check('compare-names', paths, ref.compare)
                table('compare-names', result, *paths)
            rows[1][-1]['sample_mod'] = 500
            write(rows)
            run('compare-names', *paths, fail=True)
            try:
                ref.compare(paths)
            except ValueError:
                error_checks += 1
            else:
                raise AssertionError('reference accepted inconsistent modulus')
        if args.only in (None, 'compare-bytes', 'table'):
            for variant in range(5):
                rows = []
                for i, (size, oldest) in enumerate([(10, 100), (20, 200), (30, 0)]):
                    row = dict(type='bytes', name='shared', encoded_bytes=size, retentions=[dict(Step=60, Count=100)], oldest=[oldest])
                    if variant == 1 and i == 1:
                        row['retentions'][0]['Step'] = 300
                    if variant == 2 and i == 1:
                        row['error'] = 'unavailable'
                    records = [row]
                    if variant == 3:
                        records.append(dict(row, name='unique' + str(i)))
                    if variant == 4:
                        records = []
                    rows.append(records)
                write(rows)
                result = check('compare-bytes', paths, ref.compare_bytes)
                table('compare-bytes', result, *paths)
        if args.only in (None, 'disk', 'table'):
            store = root / 'store'
            store.mkdir()
            (store / '0001.sst').write_bytes(b'x' * 8192)
            (store / '0002.log').write_bytes(b'y' * 4096)
            (store / '².log').write_bytes(b'digit')
            (store / '.sst').write_bytes(b'hidden')
            (store / 'metadata-cache-v1').write_bytes(b'z' * 4096)
            os.link(store / '0001.sst', store / '0003.sst')
            (root / 'alias').symlink_to(store, target_is_directory=True)
            with open(store / 'sparse.sst', 'wb') as sparse:
                sparse.truncate(1 << 20)
            # A local fixture server is scoped and joined on every path.
            from http.server import BaseHTTPRequestHandler, HTTPServer
            import threading
            class Handler(BaseHTTPRequestHandler):
                def do_GET(self):
                    self.send_response(200)
                    self.end_headers()
                    self.wfile.write(b'pebble_level_bytes{level="0"} 10\npebble_level_bytes{level="6"} 100\n')
                def log_message(self, *a):
                    pass
            server = HTTPServer(('127.0.0.1', 0), Handler)
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            try:
                flags = ['-root', root, '-store', store, '-metrics-url', f'http://127.0.0.1:{server.server_port}/metrics']
                actual = json.loads(run('disk', *flags))
                clock = [actual['started'], actual['started'] + actual['seconds']]
                fs = SimpleNamespace(f_blocks=actual['filesystem_used_bytes'], f_bfree=0, f_frsize=1)
                with patch.object(ref, 'time', SimpleNamespace(time=iter(clock).__next__)), patch.object(ref.os, 'statvfs', return_value=fs):
                    expected = ref.disk(root, store, flags[-1])
                # Floating point subtraction of the frozen timestamps defines seconds.
                actual['seconds'] = expected['seconds']
                assert actual == expected, (actual, expected)
                count += 1
                # Render a second scan: global usage can change between scans, so
                # table checks below use the comparison tables and native unit tests.
                assert '| Live LSM levels | 0.00 | — |' in run('disk', '-format', 'table', *flags)
            finally:
                server.shutdown()
                thread.join()
                server.server_close()
    print(f'python==go on {count} fixture outputs; {error_checks} matching error checks')


if __name__ == '__main__':
    main()
