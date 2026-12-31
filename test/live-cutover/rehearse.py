"""Live classic-to-v2 cutover against an isolated, exact Pebble chunk store."""

import collections
import contextlib
import datetime
import hashlib
import http.client
import json
import os
import pathlib
import shutil
import signal
import socket
import subprocess
import sys
import threading
import time
import urllib.parse
from zoneinfo import ZoneInfo


NAMES = tuple(f"cutover.series{i:02}" for i in range(8))
FINE_SECONDS = 45 * 60
COARSE_STEP = 5
CLASSIC_HOLD = 600
MIN_FREE = 1 << 30
CET = ZoneInfo("Europe/Amsterdam")
CLOCK_TICKS = os.sysconf("SC_CLK_TCK")
COPY_ENDPOINT = "/admin/store-copy"
NETWORK_ERRORS = (OSError, http.client.HTTPException)
READ_ERRORS = (RuntimeError,) + NETWORK_ERRORS


def need(ok, message):
    if not ok:
        raise RuntimeError(message)


def wait_for(description, check, seconds=30):
    deadline = time.monotonic() + seconds
    while True:
        result = check()
        if result:
            return result
        if time.monotonic() >= deadline:
            raise TimeoutError(description)
        time.sleep(0.2)


def request(port, path, method="GET", timeout=5):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=timeout)
    try:
        conn.request(method, path, headers={"X-Accept-Store-Format": "9"})
        response = conn.getresponse()
        return response.status, response.read()
    finally:
        conn.close()


def query(port, path, params=(), method="GET"):
    if params:
        path += "?" + urllib.parse.urlencode(params)
    status, data = request(port, path, method)
    need(status == 200, f"{method} {path}: HTTP {status} {data[:500]!r}")
    return data


def write_points(port, data):
    with socket.create_connection(("127.0.0.1", port), timeout=5) as conn:
        conn.sendall(data)
        conn.shutdown(socket.SHUT_WR)
        need(not conn.recv(1), "unexpected response from plaintext receiver")


class Queue:
    """Fsync each ordered batch before delivery, and replay ranges from disk."""

    def __init__(self, path):
        self.path = path
        self.file = path.open("xb")
        self.lock = threading.Lock()
        self.stop_event = threading.Event()
        self.failure = None
        self.generated = self.delivered = 0
        self.port = None
        self.add_late = False
        self.since = time.monotonic()
        self.fresh = int(time.time()) - 5
        self.old = (self.fresh - FINE_SECONDS - 20 * 60) // COARSE_STEP * COARSE_STEP
        self.thread = threading.Thread(target=self.generate)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop_event.set()
        self.thread.join()
        self.file.close()

    def generate(self):
        try:
            round_number = 0
            while not self.stop_event.is_set():
                with self.lock:
                    stamps = [self.fresh + round_number]
                    if round_number == 0:
                        stamps.insert(0, self.old)
                    if self.add_late:
                        stamps.append(self.old + COARSE_STEP)
                    rows = [
                        f"{name} {(self.generated + i + 1) * len(NAMES) + i % len(NAMES)} {stamp}\n"
                        for i, (stamp, name) in enumerate(
                            (stamp, name) for stamp in stamps for name in NAMES
                        )
                    ]
                    if self.add_late:
                        rows.append(rows[-1])
                        self.add_late = False
                    data = "".join(rows).encode("ascii")
                    self.file.write(data)
                    self.file.flush()
                    os.fsync(self.file.fileno())
                    self.generated += len(rows)
                    if self.port is not None:
                        write_points(self.port, data)
                        self.delivered = self.generated
                round_number += 1
                self.stop_event.wait(max(0, self.since + round_number - time.monotonic()))
        except Exception as error:
            self.failure = error
            self.stop_event.set()

    def check(self):
        if self.failure:
            raise RuntimeError("generator or active delivery failed") from self.failure

    def hold(self, seconds):
        self.stop_event.wait(max(0, seconds - (time.monotonic() - self.since)))
        self.check()

    def fence(self, *, late=False):
        with self.lock:
            self.check()
            need(self.generated == self.delivered, "active route did not reach the queue head")
            self.port = None
            self.add_late = late
            return self.delivered, time.monotonic()

    def rows(self, start, end):
        with self.path.open("rb") as source:
            for index in range(end):
                row = source.readline()
                need(bool(row), f"queue ended at {index}, expected {end}")
                if index >= start:
                    yield row

    def replay(self, port, start, end):
        # The fixture has eight points per tick. Bound backlog/replay to 512/s.
        rows = list(self.rows(start, end))
        for index in range(0, len(rows), 128):
            if index:
                time.sleep(0.25)
            write_points(port, b"".join(rows[index:index + 128]))

    def route(self, port, start):
        with self.lock:
            self.check()
            self.replay(port, start, self.generated)
            self.delivered = self.generated
            self.port = port
            return self.delivered


def inventory(directory):
    files = []
    for path in sorted(directory.iterdir()):
        if path.name == "LOCK":
            continue
        need(path.is_file() and not path.is_symlink(), f"unexpected checkpoint file {path}")
        with path.open("rb") as source:
            checksum = hashlib.sha256()
            for chunk in iter(lambda: source.read(1 << 20), b""):
                checksum.update(chunk)
        files.append({"Name": path.name, "SHA256": checksum.hexdigest(), "Bytes": path.stat().st_size})
    return files


def copy_checkpoint(source, target):
    # The source is a Pebble checkpoint. XFS reflink is preferred, while the
    # small physical-copy fallback has a measured size and a separate free floor.
    size = sum(file["Bytes"] for file in inventory(source))
    need(shutil.disk_usage(target.parent).free >= MIN_FREE + size, "checkpoint space floor")
    target.mkdir()
    status = subprocess.run(
        ["cp", "-a", "--reflink=always", f"{source}/.", target], check=False, capture_output=True
    )
    method = "reflink"
    if status.returncode:
        if b"Operation not supported" not in status.stderr and b"Invalid cross-device link" not in status.stderr:
            raise RuntimeError(status.stderr.decode())
        subprocess.run(["cp", "-a", "--reflink=never", f"{source}/.", target], check=True)
        method = "physical"
    return method


def checkpoint(classic, live_store, target, verify):
    manifest = json.loads(query(classic.admin, COPY_ENDPOINT, method="POST"))
    receipt = manifest["id"]
    need(len(receipt) == 32 and all(c in "0123456789abcdef" for c in receipt), "bad checkpoint ID")
    try:
        need(not manifest["sealed"], "checkpoint unexpectedly fenced classic input")
        live_store = live_store.resolve(strict=True)
        snapshots = [path for path in live_store.glob(f".store-copy-*{receipt}")
                     if path.is_dir() and not path.is_symlink()]
        need(len(snapshots) == 1, f"expected one owned checkpoint for {receipt}")
        directory, = snapshots
        need((directory / "OWNER").read_text() == str(live_store), "wrong checkpoint owner")
        source = directory / "store"
        method = copy_checkpoint(source, target)
        received = inventory(target)
        advertised = {
            file["name"].removeprefix("store/"): file["size"]
            for file in manifest["files"]
            if file["name"].startswith("store/")
        }
        need(advertised == {file["Name"]: file["Bytes"] for file in received},
             "checkpoint manifest file/size mismatch")
        need(received == inventory(source), "checkpoint copy checksum mismatch")
        if verify is not None:
            verify()
        return manifest, method, received
    finally:
        query(classic.admin, COPY_ENDPOINT, {"id": receipt}, method="DELETE")


def read_render(port, start, end, step):
    params = [("format", "json"), ("from", start), ("until", end)]
    params.extend(("target", name) for name in NAMES)
    body = json.loads(query(port, "/render/", params))
    result = {}
    for series in body["metrics"]:
        name = series["name"]
        start_time, stop_time = series["startTime"], series["stopTime"]
        values, absent = series["values"], series["isAbsent"]
        need(name not in result, f"duplicate rendered series: {name}")
        need(series["stepTime"] == step, f"{name} archive step {series['stepTime']}, expected {step}")
        need(stop_time - start_time == len(values) * step and len(absent) == len(values),
             f"{name}: invalid render shape")
        result[name] = (
            (start_time, stop_time, step),
            {start_time + i * step: float(value).hex()
             for i, (value, missing) in enumerate(zip(values, absent)) if not missing},
        )
    need(set(result) == set(NAMES), f"render name set {sorted(result)}")
    return result


def compare_points(expected, actual):
    return {
        "readable": sum(actual.get(stamp) == value for stamp, value in expected.items()),
        "lost": sum(actual.get(stamp) != value for stamp, value in expected.items()),
        "unexpected": sum(expected.get(stamp) != value for stamp, value in actual.items()),
    }


def verify_points(daemon, queue, frontier, coarse_history=False):
    started = time.monotonic()
    expected = {name: {} for name in NAMES}
    duplicates = collections.Counter()
    for row in queue.rows(0, frontier):
        name, value, stamp = row.decode().split()
        value, stamp = float(value).hex(), int(stamp)
        if stamp in expected[name]:
            need(expected[name][stamp] == value, f"conflicting queue duplicate {name} {stamp}")
            duplicates[name] += 1
        expected[name][stamp] = value

    latest = max(stamp for values in expected.values() for stamp in values)
    fine = read_render(daemon.http, queue.fresh - 2, latest + 1, 1)
    old_until = queue.old + 3 * COARSE_STEP
    old = read_render(daemon.http, queue.old - 2 * COARSE_STEP, old_until, COARSE_STEP)
    per_name = {}
    for name in NAMES:
        first, second = fine[name][1], old[name][1]
        need(not (first.keys() & second.keys()), f"overlapping verification windows: {name}")
        counts = compare_points(expected[name], first | second)
        counts["sent"] = len(expected[name]) + duplicates[name]
        counts["duplicates"] = duplicates[name]
        per_name[name] = counts

    # Compare every completed coarse bucket during the initial history check.
    coarse = {}
    if coarse_history:
        until = latest // COARSE_STEP * COARSE_STEP
        coarse = read_render(daemon.http, queue.old - 2 * COARSE_STEP, until - 1, COARSE_STEP)
        for name in NAMES:
            shape, values = coarse[name]
            reduced = {
                stamp // COARSE_STEP * COARSE_STEP: value
                for stamp, value in sorted(expected[name].items()) if stamp < until
            }
            need(compare_points(reduced, values)["lost"] == 0 and reduced == values,
                 f"{name}: coarse last-value differential")
            need(shape[0] <= min(reduced) and shape[1] >= until, f"{name}: clipped coarse render")

    return {
        "per_name": per_name,
        "totals": {field: sum(row[field] for row in per_name.values())
                   for field in ("sent", "readable", "lost", "duplicates", "unexpected")},
        "elapsed": round(time.monotonic() - started, 6),
    }, (fine, old, coarse)


class Daemon:
    def __init__(self, root, name, binary, config, classic):
        self.root, self.name, self.classic = root, name, classic
        self.pid = None
        self.http = self.prom = self.admin = self.tcp = None
        self.born = time.monotonic()
        self.log = root / f"{name}.log"
        with self.log.open("wb") as stream:
            subprocess.run([binary, "-config", config, "-check-config"],
                           check=True, stdout=stream, stderr=subprocess.STDOUT, timeout=15)
            self.proc = subprocess.Popen([binary, "-config", config], cwd=root,
                                         stdout=stream, stderr=subprocess.STDOUT)
        self.pid = self.proc.pid

    def discover(self):
        def probe():
            need(self.proc.poll() is None, f"{self.name} exited: {self.log.read_text()[-4000:]}")
            sockets = subprocess.check_output(
                ["ss", "-H", "-ltnp", "src", "127.0.0.1"], text=True
            )
            ports = [int(line.split()[3].rsplit(":", 1)[1])
                     for line in sockets.splitlines() if f"pid={self.pid}," in line]
            if len(ports) != (4 if self.classic else 3):
                return False
            matches = {}
            endpoints = [("http", "/_internal/capabilities/?format=json"), ("prom", "/metrics")]
            if self.classic:
                endpoints.append(("admin", COPY_ENDPOINT))
            for port in ports:
                for kind, path in endpoints:
                    if kind in matches:
                        continue
                    try:
                        status, data = request(port, path, timeout=0.25)
                    except NETWORK_ERRORS:
                        break
                    if ((kind == "http" and status == 200) or
                        (kind == "prom" and status == 200 and b"go_memstats" in data) or
                        (kind == "admin" and status == 410 and b"no active copy" in data)):
                        matches[kind] = port
                        break
            if len(matches) != len(endpoints):
                return False
            matches["tcp"], = set(ports) - set(matches.values())
            for key, port in matches.items():
                setattr(self, key, port)
            return True

        wait_for(f"{self.name} loopback listener discovery", probe)

    def metrics(self):
        metrics = {}
        for line in query(self.prom, "/metrics").decode().splitlines():
            if not line.startswith("#") and line.strip():
                metric, value = line.rsplit(maxsplit=1)
                metrics[metric] = float(value)
        return metrics

    def reading(self):
        found = json.loads(query(self.http, "/metrics/find/", {"query": "cutover.*", "format": "json"}))
        matches = [entry for group in found.get("metrics", []) for entry in group.get("matches", [])]
        need({entry["path"] for entry in matches if entry.get("isLeaf")} == set(NAMES),
             f"catalog differs: {found}")
        query(self.http, "/info/", {"target": NAMES[0], "format": "json"})

    def stats(self):
        proc = pathlib.Path("/proc") / str(self.pid)
        fields = (proc / "stat").read_text().rsplit(")", 1)[1].split()
        memory = {}
        for line in (proc / "status").read_text().splitlines():
            name, _, value = line.partition(":")
            if name in ("VmRSS", "VmHWM"):
                memory[name] = int(value.split()[0]) * 1024
        return dict(memory, cpu_s=(int(fields[11]) + int(fields[12])) / CLOCK_TICKS)

    def stop(self):
        if self.proc.poll() is not None:
            need(self.proc.returncode == 0, f"{self.name} exited {self.proc.returncode}")
            return
        self.proc.send_signal(signal.SIGUSR2 if self.classic else signal.SIGTERM)
        need(self.proc.wait(timeout=45) == 0, f"{self.name} did not stop gracefully")

    def cleanup(self):
        if self.proc.poll() is None:
            try:
                self.stop()
            finally:
                if self.proc.poll() is None:
                    self.proc.kill()
                    self.proc.wait()


def config(root, name, source, store, classic, baseline=None):
    if classic:
        for path in (source, store):
            path.mkdir(exist_ok=True)
    target = root / f"{name}.toml"
    v2 = "" if classic else f"""
[v2]
enabled = true
mode = "v2-only"
path = "{root / name / 'v2'}"
l0-dir = "{root / name / 'l0'}"
producers = 2
shards = 2
seal-interval = "2s"
{f'baseline-path = "{baseline}"' if baseline else ''}
"""
    target.write_text(f"""
[common]
max-cpu = 4
metric-interval = "1h"
metric-endpoint = "local"
[whisper]
enabled = true
workers = 2
storage-backend = "pebble-chunk"
store-encoding = "exact"
store-incremental-migration = true
store-time-buckets = true
flock = true
compressed = true
data-dir = "{source}"
store-dir = "{store}"
schemas-file = "{root / 'schemas.conf'}"
aggregation-file = "{root / 'aggregation.conf'}"
store-cache-size = 16777216
store-memtable-size = 4194304
store-sync-interval = "100ms"
[cache]
writeout-min-points = 2
writeout-max-delay = "1s"
[tcp]
enabled = true
listen = "127.0.0.1:0"
[udp]
enabled = false
[pickle]
enabled = false
[carbonlink]
enabled = false
[grpc]
enabled = false
[tags]
enabled = false
[carbonserver]
enabled = true
listen = "127.0.0.1:0"
trie-index = true
scan-frequency = "1s"
query-cache-enabled = false
find-cache-enabled = false
file-list-cache = "{root / name}.flc"
file-list-cache-version = 2
[buckyd]
enabled = {str(classic).lower()}
bind = "127.0.0.1:0"
tmpdir = "{root}"
copy-min-free-bytes = {MIN_FREE}
[pprof]
enabled = false
listen = "127.0.0.1:0"
[prometheus]
enabled = true
[dump]
enabled = false
path = "{root / name}-dump"
[input-log]
enabled = {str(classic).lower()}
path = "{root / name}-input-log"
sync-interval = "50ms"
segment-size = 16777216
{v2}
[[logging]]
logger = ""
file = "stderr"
level = "info"
encoding = "json"
""")
    return target


def native_baseline(root, converter, checkpoint_dir, files):
    inventory_bytes = json.dumps(files, separators=(",", ":"), ensure_ascii=False).encode()
    digest = hashlib.sha256(b"go-carbon-native-checkpoint-v1\x00" + inventory_bytes)
    identity = list(digest.digest()[:16])
    plan = root / "baseline-plan.json"
    plan.write_text(json.dumps({
        "Version": 1, "Now": int(time.time()), "Names": NAMES, "Files": files,
        "Baseline": {"Group": "local", "Order": 1, "Snapshot": list(digest.digest()),
                     "Source": {"Incarnation": identity, "Stream": "cutover-checkpoint"}, "Part": identity},
    }))
    output = root / "baseline"
    with (root / "baseline.log").open("wb") as log:
        subprocess.run([converter, "-source", checkpoint_dir, "-native-plan", plan,
                        "-output", output, "-native-workers", "2", "-part-mib", "64"],
                       check=True, stdout=log, stderr=subprocess.STDOUT, timeout=120)
    receipts = list(output.glob("*/receipt.json"))
    need(len(receipts) == 1, f"expected one native baseline receipt in {output}")
    return receipts[0].parent


def emit(event, **details):
    row = dict(event=event, when_cet=datetime.datetime.now(CET).isoformat(timespec="milliseconds"),
               **details)
    print(json.dumps(row, sort_keys=True), flush=True)


def classic_drain(daemon, points, duplicates=0):
    def drained():
        metrics = daemon.metrics()
        keys = ("input_log_relogged_points_total", "input_log_unlogged_points_total",
                "input_log_write_errors_total")
        need(all(metrics[key] == 0 for key in keys), f"classic input log errors: {keys}")
        logged = metrics["input_log_points_written_total"]
        need(logged <= points, f"classic logged {logged}, expected at most {points}")
        if logged < points - duplicates or metrics["input_log_oldest_unpersisted_age_seconds"] != 0:
            return False
        return {"logged": int(logged), "unpersisted_age_s": 0}
    return wait_for(f"{daemon.name} admission and persister drain for {points} receipts", drained)


def v2_commit(daemon, points, duplicates):
    def committed():
        metrics = daemon.metrics()
        need(metrics['go_carbon_storage_mode{mode="v2-only"}'] == 1, "v2-only is inactive")
        need(metrics["v2_name_rejected_points_total"] == metrics["v2_future_dropped_points_total"] == 0,
             "v2 rejected or dropped fixture points")
        accepted = int(metrics["v2_ingest_points_total"])
        committed_points = int(metrics["v2_committed_points_total"])
        need(accepted <= points, f"v2 accepted {accepted}, expected {points}")
        if accepted != points or committed_points < points - duplicates or metrics["v2_buffered_points"]:
            return False
        return {"accepted": accepted, "committed": committed_points, "buffered": 0}
    if not points:
        return committed()
    return wait_for(f"{daemon.name} commit for {points} receipts", committed)


def verify(label, daemon, queue, frontier, *, coarse_history=False):
    result, windows = verify_points(daemon, queue, frontier, coarse_history)
    emit("verify", label=label, daemon=daemon.name, frontier=frontier, **result,
         daemon_stats=daemon.stats(), available_bytes=shutil.disk_usage(daemon.root).free)
    totals = result["totals"]
    need(totals["readable"] > 0 and totals["lost"] == totals["unexpected"] == 0,
         f"{label} accounting failed: {totals}")
    return windows


def ready(daemon):
    daemon.discover()
    emit("listeners", daemon=daemon.name, seconds=time.monotonic() - daemon.born,
         tcp=daemon.tcp, read_port=daemon.http, metrics_port=daemon.prom)


def ready_names(daemon):
    def known():
        try:
            daemon.reading()
            return True
        except READ_ERRORS:
            return False
    wait_for(f"{daemon.name} complete discovery and info", known)
    emit("read_ready", daemon=daemon.name, seconds=time.monotonic() - daemon.born)


def snapshot_receipt(root, label, manifest, method, files, frontier, started):
    payload = dict(manifest=manifest, copy_method=method, files=files, queue_frontier=frontier)
    (root / f"{label}-checkpoint.json").write_text(json.dumps(payload, indent=2))
    emit("checkpoint", label=label, frontier=frontier, method=method, bytes=sum(f["Bytes"] for f in files),
         checkpoint_input=manifest["checkpoint_input"]["to"], seconds=time.monotonic() - started)


def run(root, classic_bin, v2_bin, converter):
    source, store = root / "empty-source", root / "classic-store"
    (root / "schemas.conf").write_text("[cutover]\npattern = ^cutover[.]\nretentions = 1s:45m,5s:2h\n")
    (root / "aggregation.conf").write_text("[last]\npattern = .*\nxFilesFactor = 0\naggregationMethod = last\n")
    (root / "mutation.json").write_text(json.dumps(compare_points({1: "a", 2: "b"}, {1: "a"})))
    need(compare_points({1: "a", 2: "b"}, {1: "a"})["lost"] == 1, "oracle misses deletion")
    emit("fixture", names=NAMES, rate=len(NAMES), classic_hold_s=CLASSIC_HOLD,
         affinity=sorted(os.sched_getaffinity(0)), nice=os.nice(0))
    with contextlib.ExitStack() as cleanup:
        def start(name, conf, is_classic):
            daemon = Daemon(root, name, classic_bin if is_classic else v2_bin, conf, is_classic)
            cleanup.callback(daemon.cleanup)
            ready(daemon)
            return daemon

        emit("step_start", step=1)
        classic_conf = config(root, "classic", source, store, True)
        classic = start("classic", classic_conf, True)
        queue = cleanup.enter_context(Queue(root / "queue.txt"))
        queue.route(classic.tcp, 0)
        queue.hold(25)
        ready_names(classic)
        initial = root / "initial-snapshot"
        started = time.monotonic()
        # Admit whole batches. Keep the classic read route active while the
        # bounded batch barrier makes the snapshot's external position exact.
        with queue.lock:
            frontier = queue.delivered
            drain = classic_drain(classic, frontier)
            manifest, method, files = checkpoint(
                classic, store, initial, lambda: classic.reading()
            )
        snapshot_receipt(root, "initial", manifest, method, files, frontier, started)
        emit("step_pass", step=1, frontier=frontier, classic=classic.stats(), admission=drain)

        emit("step_start", step=2)
        union_base = root / "staging-history"
        method = copy_checkpoint(initial, union_base)
        # Read-only chunkstore acquires the pre-existing lock inode.
        (union_base / "LOCK").touch(mode=0o600, exist_ok=False)
        need(inventory(union_base) == files, "staging copy differs from checkpoint")
        stage_conf = config(root, "stage-v2", source, union_base, False)
        stage = start("stage-v2", stage_conf, False)
        ready_names(stage)
        need(v2_commit(stage, 0, 0), "isolated v2 must be empty")
        stage_render = verify("isolated-union", stage, queue, frontier, coarse_history=True)
        stage_stats = stage.stats()
        stage.stop()
        need(inventory(union_base) == files and inventory(initial) == files, "history changed during staging")
        emit("step_pass", step=2, base_copy=method, stage=stage_stats)

        emit("step_start", step=3)
        reference_base = root / "reference-history"
        copy_checkpoint(initial, reference_base)
        need(inventory(reference_base) == files, "classic reference differs from checkpoint")
        reference = start("reference", config(root, "reference", source, reference_base, True), True)
        ready_names(reference)
        classic_render = verify("paired-classic", reference, queue, frontier, coarse_history=True)
        need(classic_render == stage_render, "fixed-window classic/v2 shape or point difference")
        reference.stop()
        emit("step_pass", step=3, exact_windows=len(NAMES) * len(classic_render), frontier=frontier)
        queue.hold(CLASSIC_HOLD)

        emit("step_start", step=4)
        final_classic, fenced = queue.fence(late=True)
        final_dir = root / "final-snapshot"
        drain = classic_drain(classic, final_classic)
        verify("drained-classic", classic, queue, final_classic, coarse_history=True)
        manifest, method, final_files = checkpoint(classic, store, final_dir, None)
        snapshot_receipt(root, "final", manifest, method, final_files, final_classic, fenced)
        emit("step_pass", step=4, frontier=final_classic, classic=classic.stats(), admission=drain,
             classic_traffic_s=time.monotonic() - queue.since)

        emit("step_start", step=5)
        classic.stop()
        # Store-copy checkpoints omit the runtime lock file. Create it only
        # on this private copy before opening either read-only consumer.
        (final_dir / "LOCK").touch(mode=0o600, exist_ok=False)
        baseline = native_baseline(root, converter, final_dir, final_files)
        target_conf = config(root, "live-v2", source, final_dir, False, baseline)
        v2 = start("live-v2", target_conf, False)
        ready_names(v2)
        need(v2_commit(v2, 0, 0), "live v2 must have no test intake")
        verify("v2-final-classic-frontier", v2, queue, final_classic)
        # First parked round contains eight fresh points, eight late points
        # and a byte-identical duplicate. Keep the remaining backlog parked.
        canary = final_classic + 2 * len(NAMES) + 1
        wait_for("parked canary round", lambda: queue.generated >= canary)
        queue.replay(v2.tcp, final_classic, canary)
        commits = v2_commit(v2, canary - final_classic, 1)
        verify("v2-canary-plus-history", v2, queue, canary)
        released = queue.route(v2.tcp, canary)
        need(inventory(final_dir) == final_files, "final history changed on admission")
        emit("step_pass", step=5, frontier=final_classic, canary=canary, routed_through=released,
             service_gap_s=time.monotonic() - fenced, admission=commits, v2=v2.stats())

        wait_for("traffic after switch", lambda: queue.delivered >= released + 3 * len(NAMES))
        emit("step_start", step=6)
        before_restart, restart_fence = queue.fence()
        commits = v2_commit(v2, before_restart - final_classic, 1)
        verify("before-restart", v2, queue, before_restart)
        initial_v2_stats = v2.stats()
        v2.stop()
        v2 = start("restarted-v2", target_conf, False)
        ready_names(v2)
        verify("after-restart", v2, queue, before_restart)
        released = queue.route(v2.tcp, before_restart)
        restart_gap = time.monotonic() - restart_fence
        wait_for("traffic after restart", lambda: queue.delivered >= released + 3 * len(NAMES))
        emit("step_pass", step=6, frontier=before_restart, service_gap_s=restart_gap,
             parked_during_restart=released - before_restart, admission=commits,
             old_process=initial_v2_stats, restarted=v2.stats())

        emit("step_start", step="rollback")
        rollback_fence, rollback_start = queue.fence()
        commits = v2_commit(v2, rollback_fence - before_restart, 0)
        verify("v2-final-rollback-frontier", v2, queue, rollback_fence)
        v2_stats = v2.stats()
        v2.stop()
        need(inventory(final_dir) == final_files, "final history changed on restart")
        reopened = start("classic-reopen", classic_conf, True)
        ready_names(reopened)
        verify("classic-before-replay", reopened, queue, final_classic)
        replay_started = time.monotonic()
        queue.replay(reopened.tcp, final_classic, rollback_fence)
        admission = classic_drain(reopened, rollback_fence - final_classic, 1)
        replay_seconds = time.monotonic() - replay_started
        verify("classic-after-replay", reopened, queue, rollback_fence)
        restored = queue.route(reopened.tcp, rollback_fence)
        emit("step_pass", step="rollback", frontier=rollback_fence, routed_through=restored,
             missing_interval=rollback_fence - final_classic, replay_s=replay_seconds,
             service_gap_s=time.monotonic() - rollback_start, classic_admission=admission,
             v2_admission=commits, v2=v2_stats, classic=reopened.stats())


def main():
    assets = pathlib.Path(sys.argv[1]).resolve(strict=True)
    root = assets / "rehearsal"
    root.mkdir(mode=0o700)
    try:
        run(root, assets / "v1-bkmaster-b18adeeb", assets / "carbon-v2", assets / "native-convert")
    except Exception as error:
        emit("blocked", reason=repr(error))
        for log in sorted(root.glob("*.log")):
            emit("daemon_tail", file=log.name, tail=log.read_text(errors="replace")[-3500:])
        raise
    emit("complete")


if __name__ == "__main__":
    main()
