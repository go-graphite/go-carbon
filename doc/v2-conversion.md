# Convert a classic store to v2 and roll back

The union path leaves classic history in its existing format. Before cutover,
classic serves traffic while an isolated candidate qualifies a frozen snapshot.
After cutover, v2 accepts new writes in its own root and reads historical data
from the frozen classic store. Keep that store and a format-compatible classic
binary for rollback. The full-store rehearsal exercised frozen history and
classic reopen. **UNTESTED** steps below require a separate rehearsal on the
release pair, actual storage policies, and routing configuration before use.

## Prerequisites

- Retain the exact classic binary, launch arguments, storage schemas and
  aggregation rules, original store and source paths, journal and recovery
  settings, and a tested restore point. Record source revisions, binary and
  configuration hashes, the classic format and marker, and the filesystem and
  mount identities. The classic binary must open the format **for writes** and
  recover at the original absolute path. A read-only v2 open can succeed even
  when classic writable recovery fails. [Historical store reader](../carbon/v2_union.go)
- Use a v2 build that can read the stored classic format and policy. The
  rehearsal pair used classic `b18adeeb9cf3` and v2 `90fd2b536`, with a
  test-only full-render endpoint. The kit builds with Go 1.27.0, cgo and
  vendored dependencies. Build and qualify the intended artifacts with the
  project's toolchain and platform settings. [Rehearsal build receipts](#rehearsal-sources) · [Module requirements](../go.mod)
- Put the v2 root, file-list cache and any external L0 files in dedicated
  locations. Check canonical paths and mounts, including symlinks, bind mounts,
  external classic WALs and sidecars. Keep the v2 root physically disjoint
  from the classic roots. Verify permissions, file descriptors, free inodes,
  peak RSS and co-tenant load with both serving and validation processes present.
  [Daemon configuration](../carbon/v2.go) · [v2 operations](v2-operations.md)
- Check stored retention steps, slot counts, aggregation and `xFilesFactor`
  against the new policy for **every** name that will keep receiving writes.
  Multiarchive overlap requires a compatible installed rollup baseline. An
  empty v2 root can read those names historically, but may reject new points
  for them. Full historical parity alone therefore cannot clear the write
  gate. **UNTESTED** at full-store scale. If overlap needs seeding, qualify
  installation via `baseline-path` with the installer bounds and verified
  source identity, or stop before switching. Set `baseline-path` to the
  committed transaction directory containing `receipt.json`. The converter's
  `-output` specifies its parent directory. [Admission guard](../carbonserver/v2_union.go) · [Baseline installer](../internal/v2daemon/baseline.go) · [Native checkpoint converter](../internal/v2convert/README.md)

### Disk and memory budget

Compute the threshold per filesystem, including filesystems for separate WAL,
L0, evidence and replay paths. Use bytes actually available to the daemon after
quotas and reservations. Keep a floor throughout the window, including abort
and rollback.

```text
required free bytes = additional snapshot/copy allocation
                    + retained extents and ingest growth during the hold
                    + peak v2 allocation including temporary seal/merge output
                    + peak transient verification and replay allocation
                    + operational free-space floor
```

For a verified reflink, budget clone metadata and the copy-on-write or pinned
extents the run can retain. Sum concurrently retained copies and allow for
classic compaction, catch-up and retries. For a physical copy, budget the full
allocated size of each extra copy. On the rehearsal source the frozen classic
store was 3.10 TB apparent. A reflink of the fixture reduced available space
by 371 MB initially. That difference excludes later divergence. The earlier
v2 union root was 3.21 GB apparent after a read-only rehearsal. It excludes new
live writes. Size the actual hold from the target store's measured allocation,
growth, merge and queue rates. **UNTESTED** under simultaneous live traffic at
this scale. [Snapshot, reflink and sampled-run receipts](#rehearsal-sources)

### Candidate configuration

This fragment is for `v2-only` union over a retained classic Pebble chunk
store already using exact incremental storage. Use the existing classic
policy files and the real source binding. A completed incremental source can
have a canonical empty source directory. Retain the corresponding marker and
proof. If any source files remain, this empty-source rehearsal does not qualify
that layout. [Classic incremental migration](incremental-storage-migration.md) · [Classic mirrored migration](shared-exact-live-migration.md)

```toml
[whisper]
storage-backend = "pebble-chunk"
store-encoding = "exact"
store-incremental-migration = true
store-time-buckets = true
flock = true
data-dir = "/srv/graphite/classic-source"
store-dir = "/srv/graphite/classic-store"
schemas-file = "/etc/go-carbon/storage-schemas.conf"
aggregation-file = "/etc/go-carbon/storage-aggregation.conf"

[v2]
enabled = true
mode = "v2-only"
path = "/srv/graphite/v2-store"

[carbonserver]
enabled = true
trie-index = true
file-list-cache = "/srv/graphite/v2-state/files.flc"
file-list-cache-version = 2

[tcp]
enabled = true

[prometheus]
enabled = true

[input-log]
enabled = false

[dump]
enabled = false
```

The v2 path requires TCP and carbonserver. Disable UDP, pickle, CarbonLink,
cache gRPC, custom receivers and buckyd in the candidate. Treat any existing
requirement for those interfaces as a cutover blocker. Keep the original
classic config ready with its original durability settings. Pin the v2
producer/shard geometry and L0 location across restarts. Qualify changes to
seal cadence or policy separately. Run both binaries' config checks and
review unknown-key warnings. A successful parse precedes isolated startup
and active-mode verification. [Startup checks](../carbon/v2.go) · [CLI](../go-carbon.go) · [Rehearsal config receipt](#rehearsal-sources)

```sh
"$CLASSIC_BIN" -config "$CLASSIC_CONFIG" -check-config
"$V2_BIN" -config "$V2_CONFIG" -check-config
```

## Sequence and abort gates

1. **Capture a coherent starting point while classic serves.** Use a
   storage-qualified snapshot or previously certified closed checkpoint,
   including required WAL and sidecars. Record the last included durable input
   position and capture time. Preserve or arrange capture of the ordered input
   beyond that position before starting. Abort if coverage or classic
   availability cannot be proved. The small live rehearsal used classic's
   store-copy endpoint to pin its input log and take a Pebble checkpoint.
   Delivery paused at a whole batch while classic kept serving reads and
   the independent queue retained input. The large-store kit starts from
   a closed copy and refuses a held store lock. Copying a directory that Pebble
   is updating cannot substitute for a coherent snapshot.
2. **Stage and qualify the isolated union.** Inventory the closed snapshot
   and hash its file list, `CURRENT`, `MANIFEST` and `OPTIONS`. Make a private
   reflink work copy on a verified reflink filesystem. If the checkpoint
   export omits the Pebble runtime `LOCK` file, create an empty regular
   `LOCK` in the private work copy before starting its read-only holder.
   Start v2 with loopback listeners and upstream intake disconnected. Point its
   historical reader at the copy and let it publish discovery. Verify the
   active mode, known-name find, info and nonempty render. Compare the copy's
   before/after list and manifest hashes. Keep the original snapshot separate.
   Abort on format, binding or path errors, changes to the historical copy,
   resource breaches or failure to become ready within the qualified budget.
   The read-only incremental reader uses `v2.path/.incremental-index` for
   scratch. The eight-name live rehearsal verified the staged history
   inventory after the first index build.
3. **Verify history against classic.** Use an independent classic instance on
   a matched copy. Compare sorted complete leaf-name sets and check both
   one-sided counts. On a shared fixed capture clock, compare a digest for
   every name and retained archive on the same step, slot count and time grid.
   Check timestamp/presence and exact binary64 value bits, including signed
   zero. The rehearsal canonicalizes NaN and absent slots together. Require
   every planned window to complete and zero unexplained differences, missing
   windows, or shapes that disagree. For a sampled check, report the sample
   coverage and any retention clipping on each arm. Investigate clipped ranges
   before using parity as a gate. Count actual new-write tests separately.
   Abort on missing coverage, stale caches or any unexplained difference.
4. **Catch up to the final classic frontier — UNTESTED at full-store scale.** Track source progress
   by durable input position, including late arrivals and corrections. Fence
   new delivery and direct it into a verified queue, then drain the classic
   persister and account for every point admitted before the fence. Record the
   final durable classic frontier. For the union path, use the final drained
   classic store in place or take a verified final checkpoint at that frontier.
   Revalidate the final inventory, changed names and archive windows. If the
   delta or retention changes cannot be enumerated reliably, repeat the full
   compare. Preserve queued input strictly after the frontier for the new
   writer. The live rehearsal kit takes a fresh checkpoint at the final fence.
   Abort and resume classic routing if the queue, drain time, or parity
   exceeds the approved bounds.
5. **Switch live admission and reads — UNTESTED at full-store scale.** Keep client reads and new
   delivery off the candidate until the classic process has stopped, released
   its locks and closed all writers to the historical store. Confirm candidate
   history points at the verified final frontier and its v2 root has served no
   test traffic. Start v2 and verify the active mode via
   `go_carbon_storage_mode{mode="v2-only"}` plus known historical
   find/info/render. Route canary writes, prove that fresh points and late
   corrections are accepted, committed and rendered across the archive
   boundary, then release the queued input in the qualified order. Compare
   names against the final classic set plus the expected changes from new
   traffic. Check reject/drop/error deltas, read tail latency, durable commits,
   queue lag, disk and RSS against the approved bounds before sending client
   reads. A correct TCP connection or HTTP success alone does not clear the
   gates. On failure, fence admission and follow rollback below.
6. **Restart and hold — UNTESTED at full-store scale.** Gracefully stop
   and wait for exit and listener release. Restart with the same roots, geometry
   and policies. Time start-to-discovery, first nonempty render, first exact
   historical and new-point renders, then fresh intake and commit. Check the
   stored cutover frontier and replay/queue cursor. Qualify process crash and
   host restart separately. Graceful stop seals remaining rows. A process
   crash can lose input before L0 publication. An unclean host restart can also
   lose unsealed rows if L0 is on tmpfs. Retain classic, v2 and the ordered
   replay source until the hold and rollback tests pass. Retirement and
   reclamation of classic history are **UNTESTED** here. [Restart behavior](v2-operations.md#seal-threshold)

### Running and resuming a rehearsal

With the separate rehearsal kit, supply the closed checkpoint, prebuilt
binaries, unchanged policy files and a scratch filesystem. The full-digest
kit variant uses `--full-at` with the snapshot's fixed Unix capture time.
Without that variant the kit performs a sampled comparison. The run is a
qualification of frozen history.

```sh
bash "$BENCH" convert --host "$TEST_HOST" --work "$REHEARSAL_ROOT" \
  --v1-dir "$CLOSED_COPY" --v1-bin "$CLASSIC_BUILD" --v2-bin "$V2_BUILD" \
  --schemas "$SCHEMAS" --aggregation "$AGGREGATION" \
  --incremental-source "$BOUND_EMPTY_SOURCE" \
  --rollback-store-path "$RECORDED_CLASSIC_PATH" \
  --full-at "$CAPTURE_EPOCH" --detach
```

The kit's `bash convert-run.sh --check-config` checks both generated configs.
For classic recovery that records an absolute store path, the kit's
`--rollback-store-path` exposes only the verified clone at that path in a
private Linux mount namespace. Check namespace and reflink support in advance.
On a failed writable open, preserve that copy as evidence. Verify a fresh
replacement against the saved pre-open file list and manifest hashes before
using `bench convert --resume RUN_ID --v1-dir VERIFIED_COPY` with the matching
binary, policies, source binding and rollback path. The kit can allow the
explicit, verified source-marker delta on that isolated clone. Preserve all
other marker, proof and manifest information. Resume skips completed steps
using `state/*.done`. `bench attach RUN_ID` collects an existing execution and
can remove its scratch store, so collect only after downstream consumers have
released it. Verify the saved summary and evidence archive before treating
collection as complete. [Launch and rollback receipts](#rehearsal-sources)

## Rollback and the write-loss window

Before any v2 writes, stop the candidate and leave or return authority to the
original classic configuration. Once the classic writer is stopped, restart
it at the original absolute paths using the retained binary and config. Wait
for successful discovery, nonempty historical renders and fresh commits before
restoring normal routing. The rehearsal passed this reopen and checked frozen
history. Live route restoration is **UNTESTED**.

After v2 has accepted writes, fence input and record the time and
last durable frontier of each writer, the v2 pending tail and the queued range.
Drain and stop v2. Retain its root and L0 files. Reopen classic at its recorded
path. Replay only the proven missing interval from the independent retained
input or verified replica, preserving original application order and handling
late corrections and retry duplicates. Validate live commits, names, and paired
renders over the recovered interval before returning reads and writes to
classic. If replay coverage is missing, keep the v2 state available for
recovery and require explicit acceptance of the missing interval before
resuming classic as the sole authority.

| Input range | What classic can serve after cutback |
| --- | --- |
| Through the last durable classic frontier | Retained classic history, subject to normal expiry and verified classic recovery. |
| After that frontier through the final v2 fence | Only writes independently retained and successfully replayed become visible in classic. v2 L0 and sealed parts do not replay automatically into classic. Without replay, all v2-only writes in this interval are absent from classic, including corrections to older timestamps. |
| Arrivals while either writer is fenced | A verified queue preserves its retained range. Unbuffered or expired input is missing. Count it using input positions and queue/drop receipts. Resume normal delivery once replay and write routing have a single owner. |

Measure the rollback service gap from fence to verified classic readiness and
measure replay time separately. An earlier frozen-store rollback reached
successful find after 605.38 s. This measures classic discovery readiness, and
the full-scale live fence, shutdown, replay and routing durations are
**UNTESTED**. A tested classic reopen time cannot bound the write-loss window.
Do not reopen the same v2 union with a newly mutable classic base without a
new verified frontier and precedence for the intervening writes. The
[dual-write fallback](v2-fallback.md) is a separate workflow requiring a
compatible classic configuration and a fresh, tracked root. Starting
`v2-only` finalizes the fallback receipt. [Reopen and comparison receipts](#rehearsal-sources)

## Rehearsal measurements

The [live fixture](../test/live-cutover/README.md) ran eight names at eight
points per second for ten minutes before the final classic input fence. V2
rendered all 4,816 points at that fence and retained all 4,864 distinct points
at the restart fence. Classic logged all 81 lines replayed after rollback and
rendered all 4,896 distinct points through the rollback fence. The queue
included one exact duplicate. The measured switch, restart and rollback
service gaps were 2.379 s, 1.367 s and 2.342 s, respectively. Replaying and
draining the rollback interval took 0.211 s.

The full run used an already closed exact incremental store. Its native leaf
catalogs and fixed-clock digests covered the whole retained history. These are
single-run costs. The separately collected sampled run supplies additional
planning context for copy and reopen.

| When (CET) | Phase | Measurement | Receipt file |
| --- | --- | --- | --- |
| 31 Dec 2026 02:13–02:14 | Build instrumented pair | Classic 54 s, v2 62 s. | `build.log` |
| 31 Dec 2026 05:04:14–05:06:20 | Stage and validate | 126 s through detached launch, both config checks passed. | `convert.log`, `config-check.txt` |
| 31 Dec 2026 05:06–13:52 | Reflink work copy and open union | Exercised in the full run, separate duration and resource totals unavailable. Earlier sampled run work copy 10.71 s, 10.44 CPU-s and 0.233 GB device writes. v2 ready in 80.05 s. | `PLAN.md`, `previous-conversion-summary.log` |
| 31 Dec 2026 05:06–13:52 | Catalog, render and compare | 77,045,192 names per arm, 77,083,305 exact windows, zero mismatches. Classic 9,307 windows/s and 199,234 server CPU-s. v2 4,895 windows/s, 410,693 server CPU-s and 2.33 TB process reads. About 2 h 18 min classic and 4 h 22 min v2 of rendering, calculated from counts and rounded rates. Separate catalog and compare costs, peak RSS and v2 device writes are unavailable for this run. | `PLAN.md`, `v2-realperf-prof.log` |
| 31 Dec 2026 05:06–13:52 | Classic reopen and end-to-end status | Frozen rollback passed. About 8 h 46 min from detached launch to completion, including both arms. Separate reopen timing is unavailable for this run. Earlier sampled reopen took 605.38 s to find readiness. | `convert.log`, `PLAN.md`, `previous-conversion-summary.log` |
| 30 Dec 2026 00:29–17:49 | Earlier sampled v2 open, walk and render | 142.94 GiB peak RSS, 161,757.95 CPU-s, 424.58 GB device writes, 145.99 GB process writes, 8.76 GB process reads. The device write counter covers the filesystem's device and does not measure space occupied. | `previous-conversion-summary.log` |
| 30 Dec 2026 22:50 | Earlier sampled decision | Equal names, 100,952 exact shared windows and both missing-archive and missing-prefix mutations detected. The per-arm retention clipping is recorded in the receipt. | `previous-conversion-summary.log` |

### Rehearsal sources

`PLAN.md` records the full run's completion, parity, rates and rollback.
`v2-realperf-prof.log` records its render CPU and process read volume.
`plan.env`, `build.log`, `config-check.txt`, `binaries.sha256` and
`convert.log` identify the staged pair and plan. The kit's `scripts/bench`
pins the build toolchain. `copy-snapshot.log` and
`reflink.log` record the original frozen fixture's size and reflink footprint.
`previous-conversion-summary.log` records the earlier sampled rehearsal and
`v2-rollback-RESULT.md` its failed relocated open and successful retry.
