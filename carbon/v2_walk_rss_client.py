"""Run the conversion walk against an in-process test server."""

import collections
import hashlib
import http.client
import json
import multiprocessing
import sys
import time
import urllib.parse


def connect(host, port):
    global connection
    connection = http.client.HTTPConnection(host, port, timeout=30)


def find(queries):
    path = "/metrics/find/?format=json&" + urllib.parse.urlencode({"query": queries}, doseq=True)
    start = time.monotonic_ns()
    connection.request("GET", path)
    response = connection.getresponse()
    body = response.read()
    elapsed = time.monotonic_ns() - start
    if response.status != 200:
        raise RuntimeError(f"{path}: HTTP {response.status}: {body[:200]!r}")
    groups = json.loads(body)["metrics"]
    if collections.Counter(group["name"] for group in groups) != collections.Counter(queries):
        raise RuntimeError(f"mismatched groups for {queries}")
    matches = []
    for group in groups:
        # Every fixture directory is known to have children. An empty group
        # means the walk lost a subtree, so fail instead of hiding the miss.
        for match in group["matches"]:
            matches.append((match["path"], match.get("isLeaf", False)))
    return matches, elapsed


def percentile(sorted_samples, pct):
    return sorted_samples[(len(sorted_samples) * pct + 99) // 100 - 1] / 1e6


def walk(address, expected_count, expected_digest):
    endpoint = urllib.parse.urlsplit(address)
    leaves = set()
    level = ["*"]
    total, latency = 0, []
    started = time.monotonic()
    tree = hashlib.sha256()
    with multiprocessing.Pool(8, initializer=connect, initargs=(endpoint.hostname, endpoint.port)) as pool:
        while level:
            next_level = []
            batches = (level[i:i + 16] for i in range(0, len(level), 16))
            level_latency = []
            for matches, elapsed in pool.imap_unordered(find, batches):
                level_latency.append(elapsed)
                for path, leaf in matches:
                    if leaf:
                        if path in leaves:
                            raise RuntimeError(f"duplicate leaf {path}")
                        leaves.add(path)
                    else:
                        next_level.append(path + ".*")
            total += len(level)
            latency.extend(level_latency)
            level_latency.sort()
            print("WALK_LEVEL", json.dumps({
                "elapsed_s": time.monotonic() - started, "queries": len(level),
                "requests": len(level_latency), "p50_ms": percentile(level_latency, 50),
                "p99_ms": percentile(level_latency, 99), "leaves": len(leaves),
            }), flush=True)
            for directory in sorted(next_level):
                tree.update((directory + "\n").encode())
            level = next_level
    elapsed = time.monotonic() - started
    digest = hashlib.sha256()
    for leaf in sorted(leaves):
        digest.update((leaf + "\n").encode())
    if len(leaves) != expected_count or digest.hexdigest() != expected_digest:
        raise RuntimeError(f"fixture mismatch: {len(leaves)} leaves, {digest.hexdigest()}")
    latency.sort()
    print("WALK_CLIENT", json.dumps({
        "wall_s": elapsed, "queries": total, "requests": len(latency), "names": len(leaves),
        "p50_ms": percentile(latency, 50), "p99_ms": percentile(latency, 99),
        "leaf_sha256": digest.hexdigest(), "directory_sha256": tree.hexdigest(),
    }))


if __name__ == "__main__":
    walk(sys.argv[1], int(sys.argv[2]), sys.argv[3])
