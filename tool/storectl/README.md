# Store controller

`storectl sync` discovers, copies, verifies and fills metric histories in one
resumable command. Build with
`GOTOOLCHAIN=go1.27.0 GOFLAGS=-mod=vendor go build ./tool/storectl`.
`storectl --version` reports the release build revision (or the Go VCS stamp).
The owning donor and receiver daemons must also contain the native engine.
A stopped donor can instead use `serve-readonly` (below).

## Copy a sealed native snapshot

`storectl sync --parts` copies the active files of a retained sealed Graphite
owner or a committed Prometheus block into an offline repository. The source
must stay offline and immutable for the duration of the snapshot service. Use
`--native-root DIR` for a packed Graphite owner with no pending L0 segments, or
`--prom-block DIR --tenant TENANT` for a committed import directory containing
`block.json`. The Prometheus reader can decode the copied canonical index.
Run `prom-blockimport prepare-indexes` to build optional mmap images in a
separate cache directory.

Start the read-only server. Use a numeric loopback address for a local copy.
Remote listeners require TLS and a bearer token of at least 32 characters.
The copy client uses the system trust store for the server certificate.

```sh
storectl sync --parts serve --native-root /path/to/retained-owner \
  --listen 192.0.2.10:8443 --tls-cert server.pem --tls-key server.key \
  --token-file snapshot.token
```

Name both the destination store incarnation and an empty repository directory.
Pin the placement map with the digest printed by `storectl placement derive
--digest-only --spec SPEC`.

```sh
storectl sync --parts copy --from https://192.0.2.10:8443 \
  --target /path/to/offline-copy --destination store-b --token-file snapshot.token \
  --map placement.json --expect-digest "$map_digest" \
  --namespace graphite --replica site-a
```

The client opens four concurrent file streams by default and caps their
combined receive bandwidth at 134217728 bytes/s. Set `--streams` (1–64) and
`--bytes-per-second` (positive) to tune the two limits.

Retry the same command after interruption. Files with a verified digest are
rechecked locally and skipped, and incomplete files restart from byte zero.
A different source snapshot, map or destination is rejected for the same
repository. A changed or corrupt source fails the copy with the affected file
in the error. After all files and the final source check pass, the tool
publishes `complete/` atomically. It contains the offline store under
`complete/store/`, the source snapshot manifest, and the placement receipt.
The receipt maps each logical name to its destination group, virtual shard and
write epoch. The copied bytes retain their original format and store-local
keys, so the existing offline readers can open them. Ownership changes and
installation into a writable owner use a separate workflow.

## Verify a writable Prometheus checkpoint

Stop the owner before running the verifier, or run it against an offline copy
of the owner root. Use the root configured in `[v2]`.

```sh
storectl verify-checkpoint -root /absolute/path/to/owner
```

The command acquires the existing store lock and checks the checkpoint chain,
the seals and their canonical parts. It prints the last verified sequence,
the last sequence eligible for journal retirement, the seal count and the
number of journal groups left beyond the checkpoint. Optional query indexes
can be rebuilt from the canonical parts.

Set `checkpoint-retire-journal = true` in `[v2.prometheus]` to let a writable
owner retire a journal group after its checkpoint and retirement marker are
durable. A new owner can open a consistent offline copy with the owner ID,
native seals, compacted archives if present, checkpoint files and an empty
journal directory when every group has been checkpointed and retired. Copy any remaining journal tail
with the checkpoint. Keep the legacy binary out of stores that have retired
journal groups. Disabling the setting stops new retirement on this version.

## Plugins

Downstream builds may replace `site_commands.go` to compile site commands into storectl.
Site commands run in the same executable; upstream built-ins win clashes with a warning.
`storectl plugins` lists site commands separately; plugins cannot shadow them.

`storectl example [args]` runs an executable named `storectl-example` when
`example` is not a built-in command. Names must match `[a-z0-9][a-z0-9-]*`.
Built-ins always take precedence. Search uses each directory in
`STORECTL_PLUGIN_PATH` (colon-separated on Unix), then `PATH`, in order.
`storectl plugins` lists executable plugins with their paths and marks later
matches as shadowed. Built-in collisions are marked as shadowed by a built-in;
non-executable files are omitted.

For example, save this as `storectl-example` in a directory on `PATH` and
make it executable with `chmod +x storectl-example`:

```sh
#!/bin/sh
printf 'Running with %s\n' "$STORECTL"
"$STORECTL" --version
```

Run it with `storectl example`. Plugins receive all remaining arguments verbatim,
inherit stdin, stdout, stderr and the environment, and receive `STORECTL` set to
the current storectl executable's absolute path. Unix replaces the process, so
signals and exit status pass through directly; other platforms run a child and
return its exit status. Only install plugins from sources you trust.

## How it works

storectl keeps its progress in a local state directory. Native transfers
move metric history directly between go-carbon daemons through their embedded
buckyd API (`:4242`). The controller sends names and ranges and collects
durable receipts.

```
storectl ──POST /v1/native/source──▶ donor buckyd    (pin an MVCC snapshot, 15 min idle TTL)
storectl ──POST /v1/native/pull────▶ target buckyd
                                       └─POST /v1/native/export──▶ donor (stored blocks, v2/v3 stream)
                                       └─reserve IDs, build SSTs, ingest hidden, publish absent names
storectl ◀──── NativeReceipt (copied bitmap, skips, SST identities) ── target
```

- **Snapshot, not files.** The donor exports encoded blocks from a pinned Pebble
  snapshot while it keeps ingesting. Raw SSTs are never copied between hosts:
  metric IDs are per store, so the receiver re-keys everything under fresh IDs.
- **Target-wins.** Absent names are published whole. Present names (fill,
  `--combine-existing`, `--window`) are merged natively; existing target points
  win at equal timestamps. The first referenced combine raises the target to
  `go-carbon-chunks-v12` (see [native combine](../../doc/native-combine.md)).
- **Trust.** The target only pulls from its ring nodes plus `transfer-sources`
  in its `[buckyd]` config; others return 403 and that source is skipped.
  storectl signs its own JWT from `--jwt-secret`.
- **Exactly once.** Each range (≤ 4,096 names) has an identity. The controller
  fsyncs an intent before the pull; the target writes a durable receipt with the
  publish. A lost response is resolved by `/v1/native/receipt`, never by a second
  import. Names the target could not take (live in cache, revised since the pin,
  too large) come back as deferred/skipped, not as copied.
- **Admission.** The controller shares the `--streams` budget across the
  hosts. Each daemon enforces its transfer limit and stops native bulk work
  below 10% free disk.

### `sync` phases

`sync` (`internal/downsize/sync*.go`) runs these phases, each checkpointed in
`STATE/sync.jsonl`, so `--resume` continues mid-phase:

1. **discover** — page every source catalog (`/v1/transfer/list`), build the
   selected metric names and identify the names missing on the target.
   `--ring` keeps only names the target owns. `--names` restricts the selected
   names to a fixed list.
2. **copy** — copy missing names from a source that holds them, after batched
   retention checks, in bounded waves. The default `--copy-engine metric` uses
   the metric engine (`/v1/transfer/pull`, target wins). With `--copy-engine
   native` the target native-pulls them whole (`/v1/native/pull`, plain donor
   pin, create-if-absent SSTs) in ranges of at most 4,096 names; names the target
   holds by then, names the donor is still writing (deferred by the pin), failed
   ranges and stores without the native endpoint use the metric engine. Native copies are credited in the same copy journal, so resume
   never repeats them, and `--resume` may switch the engine. The target admits
   `store-native-import-concurrency` native pulls at once (default 1), so on a
   target whose pebble ingest is slow the metric engine's parallel streams are
   faster; compare both on one host first. Window-only exports run with
   `--window --no-full-history`.
3. **verify** — read source and target over every archive and window
   (`/v1/transfer/digest` and `/render/` point reads) and list holes per
   `(name, source)`. Later rounds re-read only names that were filled or changed.
4. **fill** — target-wins pull of the holed names; then verify again. Rounds
   repeat while the hole count shrinks (`--max-rounds` caps them).
5. **ready** — with `--ready`, attest policy parity, cohort read-back through
   `--carbonapi-url` and process restart fences in `STATE/ready.json`.

Exit codes are `0` for success, `2` for unresolved gaps (`residual.json`),
`3` for READY_EXCEPT (`quarantine.json`) and `1` for errors. Progress goes to
`STATE/progress.json` and Graphite (below).

### `plan` + `run` (ring changes)

For resize/rebalance, `storectl plan --spec` (`internal/downsize/ringplan`)
reads old/new ring members and their inventories and writes an immutable plan:
which names move from which member to which. `storectl run --plan P --state J`
executes it: `--engine bulk` for the native baseline, `--combine-existing` for
names already present, `--engine metric` for deferred names, then optionally
`--reconcile` (writer-drain barrier plus final verify) and `--delete`
(remove retired source copies). `storectl status` reads the journal.

### Which command for which job

| Job | Command |
| --- | --- |
| Refill a host from a replica | `sync --source REPLICA --to HOST` |
| Refill an outage window | `sync ... --window id:FROM:UNTIL --no-full-history` |
| Fill a cutover window after a verified bulk copy | `sync ... --window id:FROM:UNTIL --no-full-history --changed-since HORIZON` |
| Copy a name list between clusters | `sync --names FILE --source SRC --to DST` |
| Location to location, ring-aware | one `sync --ring RING --to NODE` per target node, all source nodes as `--source` |
| Rebalance/resize with source deletion | `plan` → `run --engine bulk` → `--reconcile` → `--delete` |
| Rename metrics | not supported; native transfers keep names |
| Move a cluster's writes to fewer or other stores (shrink, merge) | see below: copy, switch, window fill, READY |

### Moving writes to fewer or other stores

When relays move writes to fewer stores (a shrink) or onto another cluster (a merge), copy before the switch and
verify after it:

1. **Bulk copy once**, before the switch: `sync --block BULK --no-verify` (or `--ring RING --to NODE` with every donor
   as `--source`). Names the target lacks take the native import path, which is the fast one. This is the only data
   step that has to precede the switch.
2. **Retry only the recorded copy failures**: `sync --resume STATE --no-verify` copies again just the names the copy
   journal does not mark done (failed, or never reached by an interrupted run).
3. **Switch the writes**, one site at a time. Keep the donors in the read path until READY so readers merge both.
   Watch every target, not only the fullest cache: a target whose commit rate stays below its intake after its share
   of names arrives is falling behind (writeout reads each name's existing data first, so a much wider working set can
   overwhelm the block cache). Back the step out before its write cache fills.
4. **Fill the cutover window**: `sync ... --window cutover:FROM:UNTIL --no-full-history --changed-since COPY_START`
   with `FROM` a little before the copy started and `UNTIL` a little after the last switch. Only names a donor wrote
   since the copy started are scoped.
5. **Verify once as the READY proof** (`--ready`, or `--ready-block` for an exhaustive proof that keeps the copy
   scope), then stop the donors. Every gap window has to be backfilled and verified before READY.

Do not run verify/fill rounds between the copy and the switch. Verification compares each name up to now minus the
settle time, and while the donors still receive the writes every name written after its copy has holes at its tail.
In one shrink, a target's first round found holes in 28M names, about 740 missing points each, which is the time since
each name was copied; a full-history fill then imports each such name again (about 190 KB per name there) to refresh a
tail that is stale again by the time writes move. Such rounds cannot converge before the switch.

The exception is names the target already held before the copy, for example stale leftovers from an earlier layout.
The copy skips existing names, so their missing history only arrives through verify and fill. Run that after the
switch, scoped to those names (`--names FILE`).

## Source and target addresses

`--source` and `--to` take a bare host name, `host:port` or a full URL. No
scheme means `http://`, no port means buckyd's default `4242`; the saved
`config.json` stores the normalized URL, so `--resume` works for old and new
states. On the survivor itself, `--to` may be omitted: it defaults to this
host's own buckyd (the `[buckyd] bind` of the running go-carbon's `-config`,
or `--config`; an unspecified bind address becomes `127.0.0.1`).

```sh
storectl sync --source host-a --source host-b --state /var/lib/carbon/sync-state
storectl sync --source host-a.example.org:4242 --to host-c --state ./state
```

The target authorizes a pull source by the literal host, against its ring
nodes and `transfer-sources`, which normally list addresses. For `http`
origins `storectl` therefore resolves each host name through the system
resolver (search domains apply; IPv4 preferred) before sending it to the
target, and logs an `endpoint_resolved` event per source. An unresolvable
name stops the run with an error naming the host. Addresses and `https`
origins are sent unchanged.

## Copy from a stopped store

Keep go-carbon stopped on the source host. `serve-readonly` opens the existing
store selected by `[whisper]` in its configuration (`storage-backend =
"pebble-chunk"`, `store-dir`, or the normal `data-dir`/`store-encoding` default).
It detects the recorded storage format and retains any incremental source
binding. It never starts a carbon App, ingestion, expiration, maintenance, or
metadata checkpointing. An existing `LOCK` is opened without creating or
truncating it; an unavailable lock, unknown format, invalid binding, or missing
JWT secret makes startup fail. No writable-open fallback exists.

On the stopped host, use a separate port:

```sh
storectl serve-readonly --config /path/to/go-carbon.conf --listen 0.0.0.0:4243 &
source_pid=$!
```

The source requires `[buckyd] auth-jwt-secret-file`. Use the same secret for the
controller and live target, and authorize the stopped host's address in the
live target's `transfer-sources` (or ring nodes), as for any donor. The listener
defaults to `127.0.0.1:4243`; use a reachable bind address for a remote target.

On the ops runner, prepare the byte-sorted name list and run the standard sync:

```sh
LC_ALL=C sort -u names.txt > sorted-names.txt
storectl sync --names sorted-names.txt --source http://stopped-host:4243 \
  --to http://live-host:4242 --jwt-secret /path/to/jwt-secret \
  --state ./stopped-store-sync --no-release-proofs
```

The read-only source rejects maintenance writes; `--no-release-proofs` keeps
terminal closeout from asking it to release persisted proof scopes.

The live target keeps its normal ingest service and carbonserver. Source
metadata and verification point reads use the read-only listener automatically;
no carbonserver is needed on the stopped host. Native exports use one stream at
a time to bound source scratch memory; general reads retain buckyd admission.
The existing sync retention and
settle defaults still apply. Source exports do not require free space for SST
creation; live targets retain their normal disk admission checks.

After sync succeeds, stop the source listener in its original shell:

```sh
kill -TERM "$source_pid"
wait "$source_pid"
```

SIGINT/SIGTERM cancels exports, joins requests, releases in-memory snapshot pins,
and closes the store without a checkpoint. Every source request requires a
buckyd JWT with the root read grant. The only exposed operations are:

- `GET /v1/transfer/status`, `/v1/transfer/list`, `/v1/native/capabilities`;
- `POST /v1/transfer/export`, `/v1/transfer/digest`, `/v1/native/source`,
  `/v1/native/export`, plus exact-name v3 `/info/` and `/render/` reads;
- `DELETE /v1/native/source/ID` to release an in-memory pin.

All other paths/methods, including imports, pulls, metric mutations, deletion,
store-copy and maintenance, return 405 after authorization (403 without a valid
root read JWT). The store's read-only filesystem also rejects writes beneath
the HTTP layer, including WAL, manifest, options, and digest-cache writes.

## Plan retained v2 parts for a resize

Use an offline private checkpoint for one placement group's `core` directory.
Pebble opens the owner DBs read-only and acquires their lock files.

```bash
storectl resize-plan --core /path/to/checkpoint/core --old-shards 8 --new-shards 16 > grow.ndjson
storectl resize-plan --core /path/to/checkpoint/core --old-shards 8 --new-shards 8 --move-owners-from 4 > split.ndjson
```

In the first plan a virtual shard moves when its modulo owner changes. In the
second, owners 4–7 move to another store and keep their owner ordinals. Each
sealed part record has its source owner, checksum, byte sizes, dictionary
generation when applicable, name count, and disjoint moved and kept virtual
shards. Counts are per part, so a name appearing in multiple parts is counted
in each. The inventory covers retained sealed bindings. Pending data, journals,
adopted records without retained originals, and dictionary contents need their
own coverage before an actual move.

The stream starts with the selection and format version, followed by JSON lines
with a `parts` array. The final line contains `complete: true`, the total part
count and the number of part chunks. Require a successful exit and that final
line before using the plan. Each line including its newline is at most 8 MiB.
The command writes chunks as it walks the bindings.

## Controller progress metrics

Sync protects the target's live ingest by default. Before starting work and every
10s, it reads `cache_points`, `cache_limit_points`, and
`cache_overflow_dropped_points_total` from the target's `/metrics` endpoint
(default port 7007; configurable with `--process-metrics-port`). New verify,
fill, and copy batches wait when cache occupancy reaches 75% or the overflow
counter increases. In-flight batches finish. Work resumes below 60% once the
overflow counter stops increasing. Health waits retain every name and do not
consume per-batch timeouts. An unreachable, invalid, or timed-out health endpoint
logs a warning and allows work to continue; each scrape has a 5s timeout.

Use `--target-health-high=0.75 --target-health-low=0.60` to change the thresholds,
or `--target-health=false` to disable monitoring. These operational settings may
also be overridden with `--resume`. `progress.json` exposes
`waiting_for_target_health` and `target_health_pause_seconds`; the summary counts
elapsed pause seconds once per target, including any active pause, for the current
invocation. Pause and resume events include cache occupancy when available.

Every `storectl` command with a `--state` sends Graphite plaintext to `127.0.0.1:2003`
by default. Set `STORECTL_GRAPHITE_ADDR=receiver:2003` when the controller
runs elsewhere. The receiver must accept and route this namespace. No daemon
or scrape configuration change is required when a local receiver already exists.

Series are `tools.storectl.<runner>.<run>.<command>.<phase>.<metric>`:
`done`, `fresh_done`, `total`, `names_per_second`, `active` and `heartbeat` (Unix seconds).
Runner punctuation becomes underscores. The run label is the `--block` filename
without its extension, or the `--resume` state-directory basename (`--state`
basename for direct launches), lowercased with punctuation replaced by `-` and
leading/trailing hyphens removed. For example, `--block history-east.json`
publishes `tools.storectl.<runner>.history-east.sync.<phase>.<metric>`.
Host-local claims in the user's cache directory (`storectl/metric-labels`) keep
separate state paths from sharing a label: a colliding label gets the stable
12-character SHA256 state-path hash appended. Empty labels become `state`.
The first chosen label is retained on resume, including legacy journal adoption.
Keep this cache across client replacements; it contains only state paths and labels.
If the cache cannot be accessed, telemetry falls back to the state-path hash.
Existing processes retain their original metric paths until relaunched.
PID, start time and stream settings do not enter the identity. Snapshots are emitted at
startup, every 15s and on exit. A phase transition clears the previous phase’s activity and rate.
`active=0` records termination, not successful
verification. Consult the command exit status and summary for success/residuals.
Disconnected receivers produce a stderr warning and bounded retries at the next
snapshot; telemetry never changes transfer admission or the command result.

`fresh_done` counts only fresh work in the current controller phase, excluding
journal replay, restored floors and discovery. Progress JSON also exposes
`fresh_done_available`; a false value means the controller does not supply this
counter. Graphite exports `phase_fresh_done`, `fresh_done_available` and
`process_start_time_seconds` at the command root. Measure a fresh rate with
`delta(phase_fresh_done)/elapsed` only when availability is 1 and the process
epoch, phase and round stay constant across the entire interval. The counter
resets on a new phase or process; it is not a lifetime counter. A waiting flag
can coexist with fresh work from other requests.

Sync uses the exact snapshot also written to progress JSON, including
`done` and `total` for the current phase. The legacy missing-copy phase keeps
one total across all preparation and transfer waves: metadata prechecks do not
reset it. Verified, fsynced per-name transfer receipts advance it within a wave;
resuming restores those receipts without reporting them as new throughput.
Exact precheck results and wave inputs are journaled so changes to batch size or
concurrency do not repeat completed metadata requests or transfers. Retryable
transfer failures back off and retry uncovered names using the same journal.
Durable cumulative counters and the rate retain their existing meanings. Nested copy snapshots cannot replace
the parent sync snapshot. Commands without a progress file emit only lifecycle
heartbeats. Phase appears in the series name.

Command-root `eta_seconds` estimates only the current phase. The READY metrics are:

- `eta_ready_seconds`: remaining time through controller READY, or `-1` when
  any required work is unmeasured. Only a completed READY attestation is zero;
  entering the final READY checks does not mean they have passed.
- `eta_ready_known_seconds`: conditional projection for measured work: the
  current phase plus the next planned verification after copying or filling,
  when this client has measured a verification rate. It is a partial estimate,
  not a completion deadline or a guaranteed lower bound.
- `eta_ready_unknown_parts`: number of unmeasured components, including future
  residual repairs/convergence and final parity, gap coverage and read-back.
- `phases_left`: minimum known stages through READY; `-1` means the remaining
  stage count is unknown. Additional repairs may add stages.

READY projections use fresh work observed during this client lifetime, exclude
journal replay, and lose the current rate after a stall. Phase/round changes
reset the measurement window. Progress JSON `next_verify_names` reports the
planned distinct-name convergence count; it is omitted until known. Hole point
observations are never interpreted as a count of repair names. Future repair
volume and final READY checks have no measured work/rate yet, so the full ETA
stays unknown while their measured portion remains visible. Controller READY
covers its configured sources and windows; decommissioning a block additionally
requires every copy, the complete gap ledger, and parity against every required
donor and peer. These metrics do not authorize decommissioning.

These metrics require installing this tool version and launching a new process.
An already running binary cannot start exporting them, and history is not backfilled.


## One end-to-end command (`sync`)


`sync` discovers the source/target union, copies missing names, verifies coverage,
fills gaps, reverifies and runs READY gates in one resumable run. Existing finite target values win.
There is no plan directory or per-name byte estimate. Names absent on the target
go directly to transfer after batched source retention checks; coverage comparison
runs after transfer, when both stores hold the name.

```sh
# sync signs and refreshes JWTs from the secret named by go-carbon's [buckyd] auth-jwt-secret-file (the default here)
storectl sync \
  --source http://donor-a:4242 --source http://donor-b:4242 \
  --to http://target:4242 --state ./block-state \
  --window period:1794500000:1794603600 \
  --window closed:1794592020:1794592680 \
  --window shard:1794595620:1794597120 \
  --window dump:1794600000:1794603600 \
  --period 1794500000:1794603600 --gap-ledger-complete \
  --carbonapi-url https://read.example.org
```

The whole period and all three gap windows are selected, copied, verified and filled in this invocation;
no separate gap commands or shell receipt chain is needed.
`storectl sync --resume ./block-state` restores the saved configuration and
continues the durable discovery cursor, verification batches and native receipts.

SIGINT and SIGTERM cancel active HTTP requests, verification and retry backoff,
join workers, and save interrupted progress before exiting. Native imports use
fsynced intents and durable receipts: an import that committed before its response
was cancelled is recovered on resume without applying the range twice. Source-pin
cleanup is best effort with a shared 2s deadline; a stopped run never declares READY.
Resume with the same state directory after replacing or restarting the client.

Windows are half-open `[FROM, UNTIL)` in Unix seconds.

- Full-history copy/fill is enabled by default, including runs with windows. Every
  selected window is verified for every name; additional full histories are sampled
  (`--sample-every 1` by default, 1=all, 0=none). Set `--no-full-history` with windows to
  restrict all writes to those windows using the native target-wins combiner.
  `--full-history` remains an accepted compatibility spelling.
- `--no-copy` makes verification read-only: missing coverage stays residual.
  `--no-verify` stops after discovery/copy and does not prove readiness.
- `--streams` is the total per-host transfer budget, default 64. Unless set explicitly,
  verification uses the smallest `max_transfers` any source or the target advertises,
  and each donor's copy streams are min(budget, that donor's, the target's
  `max_transfers`), so a small donor no longer slows the others' copy; nothing causes
  429 storms. An explicit value is used as given for every phase. Zero resolves only
  the advertised capacity. Absent-name waves hold verify-batch × that donor's copy
  streams names, at least 8 native ranges (32,768 names) with the native engine.
  `--progress-interval` defaults to 60s for sync. Verify and copy are serial phases, so each can use the
  entire budget. Native window fills run disjoint ranges of at most 4,096 names
  concurrently up to this budget, preserving donor order and durable range receipts.
  Fill `done` and `names_per_second` advance after each range completes all selected
  windows; replayed receipts advance progress without adding fresh throughput.
  `effective_config`, `sync_start` and `progress.json.effective` state the actual
  engine, stream allocation, batch limits and window/full-history scope.
- `--copy-streams` and `--verify-streams` no longer create independent pools: a different positive value is
  rejected; an equal value or zero warns to remove it. In native window mode,
  `--copy-streams`, `--max-batch-bytes` and other metric-engine-only settings are
  rejected. Explicit inactive `--sample-every` warns. `--transport-retries` has
  been removed and is an unknown flag.
- Window retries resume deferred ordinals through chained native receipts, so a
  name omitted by a pending source snapshot can progress after it becomes available.
  Resume retains the initial receipt and recovers lost acknowledgements before
  attempting another transfer. Incomplete boundary buckets remain named residuals.
- `--changed-since T` (Unix seconds or RFC3339, window-only) limits the window
  phases to names some donor wrote at or after `T`. Use the verified horizon of an
  earlier sync of the same donors and target (its `scope.Now - settle`): a name no
  donor wrote since then has exactly the window points that sync verified, so
  re-reading it is wasted work. Discovery lists each donor with
  `/v1/transfer/list?changed_since=T`, which marks names whose stored activity
  (advanced by every write, import, combine and migration) is at or after `T`,
  unknown, or still queued in the write cache. Unchanged names are never in
  `union.tsv`; they are counted as `unchanged_since` in `sync_discovered`,
  `progress.json` (`names_unchanged_since`) and `sync_done`. A donor that answers
  the plain list (an older build) cannot tell, so every name it holds stays in
  scope (`sync_changed_since_unsupported`). The value is part of the scope: a
  state keeps it on `--resume` and refuses a different one; READY and `--names`
  are rejected with it.
- Historical windows require a source server with archive-aware window export;
  update the client as well to resume previously deferred window fills. Existing
  clients can consume the new export format. Older source servers fail closed on
  windows older than their finest archive's retention.
- Use repeated/comma-separated `--source URL`; `--from URL` remains a compatibility
  alias in both spellings. This is distinct from legacy `run --from TIME`.
- `--names FILE` means UTF-8 text, one metric name per line, byte-sorted and unique
  (`LC_ALL=C sort -u`), **not a JSON array**. It restricts discovery while retaining
  actual donor membership through bounded existence probes. It also retains
  explicitly requested names absent from every catalog, so verification can
  classify them. The file hash binds the sync journal. Inventories stream from
  disk, including very large lists; unrelated catalogs are not scanned.
- Names whose every archive retains at most three days are excluded from sync
  unless `--include-short-retention` is set. `--settle 10m` excludes newest points.
  These exclusions are part of the requested coverage, not a READY guarantee.

### Existing copy journals

Plain sync adopts an existing copy journal for the same source/target and scope:

```sh
storectl sync --source http://donor:4242 --to http://target:4242 \
  --names sorted-names.txt --state copy.jsonl --streams 0
```

The original importer, real-byte batching, retry handling and journal identity are
unchanged. Completed donor/name ranges resume without transfer, existing target
points win, and unfinished ranges use the same bulk copy engine and stream budget.
After copying, verification/fill continues in `FILE.sync/`; copy progress remains
in `FILE.progress.json` and sync progress is in `FILE.sync/progress.json`.
`--no-verify` stops after the resumed copy, and `--no-copy` skips all writes,
including the legacy copy phase. No phase selector is needed.

A new `.jsonl` state path also uses this journal format. Other new runs use a
state directory directly. Windows may accompany a legacy journal with full
history enabled; `--no-full-history` requires a directory because the legacy
copy phase transfers complete histories. Source/target and scope must match the
old journal; a mismatched identity fails rather than reusing unrelated ranges.
`--max-batch-bytes` defaults to 16MiB, capped by target `max_body_bytes`; a single
name may use the full target cap. `--max-batch-names` defaults to8192.

Window sync defaults are one contract for every build of this code. Previously,
master copied windows only unless `--full-history` was set, while older forks
verified windows and copied complete histories. The shared default now includes
full history, following the all-phases-by-default contract. Merge this CLI and its
window dispatch into older branches together; use `--no-full-history` to retain
an existing window-only journal, and `--full-history` (or no scope flag) for an
existing full-history journal. Scope is bound to the journal identity, so an
incompatible resume fails rather than silently widening old work.

### Cache guard

`sync` polls every source and the target carbonserver
(`/admin/info?scopes=cache`, `--carbonserver-port`) every 10s and slows the copy
while a write cache fills. It uses the larger of the point and byte fill
ratios. The target ingest health check also gates new batches using cache
occupancy and dropped points from the target's metrics endpoint.

- At or above `--cache-threshold` (default `0.75`): each poll halves the copy
  rate, down to 1 MiB/s.
- At or above 95%: the copy pauses until the cache is below both limits.
  Streams finish their in-flight batch first.
- Under the threshold: each poll raises the rate by a quarter, back to `--rate`
  or unlimited.
- Unreachable telemetry holds the current rate; after three failed polls a
  paused copy resumes at its reduced rate.

`--cache-threshold 0` disables the guard. State changes are logged as
`sync_cache_throttle` events and named in the progress `limiter` field. A store
without a cache limit cannot throttle the copy and is reported once.

### Resume without reconstructing a command

`sync` saves its effective flags and local ring/names/block inputs in the state
folder, alongside its durable journal and progress JSON. Resume it with:

```sh
storectl sync --resume /var/lib/carbon/sync-state
storectl sync --resume /var/lib/carbon/sync-state --streams 8 --rate 100000000
```

Changing the copy rate needs no restart. `storectl rate` writes `rate.json` in
the state folder; the running sync applies it within 5 seconds and logs
`sync_rate_changed`. A later `--resume` without `--rate` keeps it, and an
explicit `--rate` on resume replaces it. Without a value, it prints the live rate:

```sh
storectl rate --state /var/lib/carbon/sync-state 300000000
storectl rate --state /var/lib/carbon/sync-state
```

A resume replays the journal on every CPU (`sync_journal_replayed` reports its
rows, bytes and seconds). A wave that finished with failed names is retried
with its original input on resume. Its child journal credits the completed
batches without a transfer, so the retry logs `sync_wave_retry` and is not
counted as a redo.

`--streams`, `--rate` (aggregate copied bytes/s, paced between completed
batches; zero means unlimited) and `--cache-threshold`, plus the READY inputs `--carbonapi-url`,
`--period` and `--gap-ledger-complete`, may override a saved run. For example,
finish configuring a copy that started before its READY evidence was available:

```sh
storectl sync --resume /var/lib/carbon/sync-state \
  --carbonapi-url https://read.example.org --period 1794500000:1794603600 \
  --gap-ledger-complete=false
```

The replacement period replaces the saved period; it does not append to it or
extend copied windows. READY checks run for changed inputs: an uncovered period or an
incomplete gap ledger still blocks READY. Set the ledger attestation true only
when every known input gap has been backfilled and verified. Overrides are saved
for later resumes. Changes to `--source`/`--from`, `--to`, `--ring`, `--names`, or `--window`
select a deterministic `scope-*` child state and log the invalidating journal
record. The original journal remains intact. Extending completed windows opens
only uncovered intervals with full-history copying disabled. Phase opt-outs and
authentication remain frozen. An old state without `config.json` needs its
original flags once alongside `--resume`; the tool checks the journal identity
and saves the configuration for subsequent resumes.

Sync signs its own buckyd JWT using `--jwt-secret`. Without it, the path comes from
`[buckyd] auth-jwt-secret-file` in the local go-carbon config: `--config` when given,
else the `-config` of the running go-carbon process, else `/etc/go-carbon/go-carbon.conf`,
falling back to `/etc/go-carbon/buckyd_api_jwt_secret` when no config names a secret.
The `sync_jwt_secret` event logs the path and the config it came from; a failing read names the path it tried. The shared signer renews its four-hour
token hourly at request time, including after idle phases. It rereads the secret
file on renewal. Only the secret path is saved; tokens and signing keys remain in
memory. A token-minting wrapper or `BUCKYD_TOKEN` is unnecessary for sync.

## Finish-first merge (`merge`)

`storectl merge` folds donor stores into a target with bucky semantics and no
READY phase. The pass is done when it completes, and skipped names are reported.

```bash
storectl merge --to http://TARGET:4242 --from http://DONOR1:4242,http://DONOR2:4242 \
  --state /var/lib/carbon/merge --streams 32 --until CUTOVER_UNIX
```

- The name list is the union of the donors' names, written once to
  `STATE/names`. `--limit` and `--after` select a range.
- For each batch of names and each donor, the tool reads a `sum-v1` digest of
  both sides over `[1, --until)`; `--until 0` digests the full history. Names
  whose non-empty donor archives already equal the target's are done without a
  write. All other names are merged with `POST /v1/transfer/pull` on the target.
  The target exports them from the donor and imports them with a union: existing
  target points win and donor-only points are added. A retention mismatch is a
  409 and the name is skipped. `--no-digest` pulls every name.
- Choose `--until` at or just after the donor's last write. Target points
  written after that time make the digests differ, which costs only extra pulls.
  A window that ends before the donor's last write can miss donor points written
  after its end.
- `STATE/done.log` and `STATE/errors.log` (name, source, reason) are append-only
  and fsynced. A rerun with the same `--state` skips done names.
- A failing batch is retried and then halved until single names fail on their
  own. A single name gets `--retries` attempts. 429, 502, 503, 504 and
  connection errors are waited out for up to `--wait-out` (default 30m).
  Afterwards, one retry pass runs over every name that is not done.
- `STATE/streams`, when present, sets the stream count and is read before
  each batch, so tuning needs no restart.
- `STATE/report.json` holds the totals, the skipped names with their reasons and
  a digest parity sample of `--sample` names against every donor (equal, missing
  on target, differ). With target-wins merges, "differ" is expected wherever the
  target kept its own value.
- Exit status is 0 when the pass completed, even with skipped names. A
  configuration or state-directory error exits non-zero.

## READY and block inputs

For a closed crash repair, explicitly scope READY to the declared windows:

```sh
storectl sync --source http://replica-a:4242 --source http://replica-b:4242 \
  --to http://target:4242 --state ./crash-state --streams 0 \
  --window early:1794500000:1794501200 --window late:1794503600:1794504800 \
  --no-full-history --settle 0s --include-short-retention \
  --ready-scope windows --gap-ledger-complete \
  --carbonapi-url http://read.example.org
```

This real repair invocation uses the existing native target-wins window importer,
checks every discovered eligible name against all supplied replicas, and finishes
with independent policy, window parity, process fencing and window read-back checks.
`ready.json` records `scope: windows`; this attests only the named windows and is
not a full-history or decommissioning certificate. Omit `--period` for this mode.
Sparse windows do not require 50 names with data. The 100-name policy cohort and
all-name verification still apply. A restart is repaired with fresh window-only
journals without widening the import to full histories.

The report includes `repair.filled_points`, measured as net finite point additions
in the serving archive over each native window transfer, including missing-name
copies. Each bounded name range saves its baseline, imports, and measures its
after-count before advancing to the next range; copying starts without a
whole-catalog point-count scan. Completed measurements are reused on resume.
Completed totals from older clients are retained once; incomplete older totals
are superseded by range measurements, with already-imported ranges left unknown.
An interrupted,
failed or unavailable measurement yields a null total and an unmeasured-transfer
count. These are stored archive points, not the original received point count;
live persistence in the same windows can also contribute to net additions.
`unrecoverable_points` is null: data absent from every replica cannot be counted
without an independent input inventory. Replica parity cannot prove that no such
data was lost.

READY is opt-in (`--ready`); without it sync stops after verification and fill, and verifies only names
some source held at discovery: target-only names have nothing to fill from and are counted as
`target_only_skipped`. `--ready` verifies every discovered name. With `--ready` it writes atomic `STATE/ready.json`
with `verdict: READY` or `NOT_READY`, reasons, scope, process snapshots, sample and
counts. Exit 0 establishes READY; exit 2 reports incomplete sync or READY gates.
An earlier verdict is invalidated before a new run. A run without `--ready`
invalidates a previous READY (states saved by older versions with `no-ready` resume as before); `--no-verify` cannot establish readiness.
`--no-full-history` requires explicit `--ready-scope windows` for a scoped proof.
No separate ready, check, fill or verify command is needed.

Provide every donor and peer as a source, the complete closed block period with
`--period FROM:UNTIL`, all known input gaps with `--window`, the read API URL with
`--carbonapi-url`, and `--gap-ledger-complete`. A windowed run must include a
window enclosing the period. Future/open windows block READY. Default full-history
verification checks all names; sampled full-history verification cannot certify READY.

The final checks compare aggregation, retention and xFilesFactor on every eligible
discovered source name. Deterministic cohorts of up to 100 names per source are independently read
over the whole period, every gap and all retained archives;
require at least 50 names with data per source over full history and the period.
Sparse gap windows have no artificial sample floor. A separate 100-name target
cohort drives carbonapi read-back, which checks
24h and 7d windows ending one hour ago, requiring 50 target-data names and matching
steps, finite coverage and values. Historical parity keeps existing target values;
read-back compares values with 1e-9 relative tolerance. Normal short-retention
exclusions and the 2400s archive-expiration margin remain in effect.

Process snapshots use `process_start_time_seconds` at each store's metrics endpoint
(port 7007; change with `--process-metrics-port`). Target or source restarts add
conservative windows spanning the observation interval. The same invocation closes,
fills and verifies them using fresh full-history journals and copy receipts, then
repeats independent checks and the process fence. Interrupted or legacy journals
without a process snapshot require a fresh verification generation before READY.
An unresolved policy conflict or an open declared gap remains NOT_READY.

A generic JSON file can supply all block inputs. A complete, synthetic
[example-block.json](example-block.json) is included for adaptation:

```json
{
  "target": "http://target:4242",
  "donors": ["http://donor-a:4242", "http://donor-b:4242"],
  "peers": ["http://peer:4242"],
  "ring": "",
  "period": {"from": 1794500000, "until": 1794603600},
  "gaps": [{"name": "restart", "from": 1794592020, "until": 1794592680}],
  "gap_ledger_complete": true,
  "carbonapi_url": "https://read.example.org",
  "state": "./block-state"
}
```

```sh
storectl sync --block block.json --streams 0
storectl sync --resume ./block-state
```

Block fields are strict: unknown fields are rejected. `target` is the receiver
URL; `donors` and `peers` enumerate every source to compare; `ring` is a ring
file path (empty means the full catalog); `period` is the complete closed
cutover interval; `gaps` contains uniquely named closed windows with `from` and
`until` Unix seconds. `gap_ledger_complete` attests that all required windows
are recorded, and `carbonapi_url` supplies independent read-back. `state` is
the durable controller state path. An optional `names` path restricts discovery
to a sorted inventory; omission means full discovery, not a sample.
Use absolute input/state paths on the controller. Draft or open windows and an
incomplete ledger must remain blocking until reviewed against the actual writer
and restart ledger; never clear a flag just to pass validation.

Starting an unchanged finished block again, with either `--block` or `--resume`,
validates its saved scope, process identities, serving schemas and metadata-only
mutation fences. It preserves `ready.json` and the journal, publishes phase
`ready`, and exits zero for both READY and READY_EXCEPT. It performs no copy,
data digest, render, or read-back work. Missing or unauthenticated saved proof
fails closed. Completed verification with a blocked READY step resumes at READY.
Changed metric fences reopen only affected names; a process restart opens only
its new interval. A new attestation retains its prior attestation as provenance.

`storectl sync --block /absolute/path/to/block.json --help` expands the block
before displaying help without starting sync. It checks strict schema and block
prerequisites, but does not check connectivity or establish READY; help returns
the CLI help exit status. Exit status, `ready.json`, and complete source/window
coverage decide readiness. Resume uses the saved local inputs, so the original
campaign file need not remain in a repository.

An optional `names` path restricts discovery to a fixed inventory. Block scope
cannot be overridden by flags. Saved configuration retains the descriptor and READY
inputs; use `--resume ./block-state` to continue. Sync renews its JWT as described above. Existing legacy copy journal FILE
continues to use FILE.sync/ for subsequent verification and READY state.


## Resize / merge baseline

After the campaign owner pauses the existing controller, retains its journal and
approves the concrete binary/plan through the campaign's PLAN-READY/WRITE-OK flow:

```sh
storectl run --plan /path/to/existing-plan --state /path/to/existing-journal \
  --engine bulk --bulk-only --apply
storectl status --plan /path/to/existing-plan --state /path/to/existing-journal
```

Do not create another journal or change the operation identity. The existing
journal lock excludes overlapping controllers. Existing completed ranges are
skipped; an incomplete native intent resolves its daemon receipt before replay.
`--max-batches 1` bounds a canary's scope. The default concurrency comes from
receiver CPUs and the existing independent plan streams; `--streams` can specify
concurrency explicitly. Batch bytes/name pacing, transfer slots, tuner, debt,
cache-age and read-p99 guards do not govern native work.
Pending-intent retries and resolution of a durable lost acknowledgement each
consume that same range budget; a max1 retry cannot also import a new gap.

A pinned donor snapshot exports native stored blocks through the existing v2
framing. Queued/recovery source names and revisions changed since the pin are
conservatively deferred. No cache flush, Whisper conversion or expiration gate
runs on this path. The receiver reserves IDs, writes namespace/time-bucket SSTs,
ingests hidden IDs, then atomically publishes only names still absent under the
normal creation lock. Existing/live-created names remain deferred. The atomic
range receipt binds the plan/name digest, copied bitmap, reserved ID mapping,
stream digest and SST bounds/size/entry identities. Ordinary live writes continue.

Native sessions become ready when restart recovery finishes loading, without
waiting for saved-history writeout. Receiver presence includes restored,
queued and in-flight cache names as well as the catalog, checked both before
export and again under the creation lock at publication. These names remain
for the existing importer/phase 2. Whole-store checkpoint and expiration
readiness still wait for their original recovery boundary.

ID reservation and catalog/receipt publication release the creation lock after
Pebble applies the atomic batch, then wait for WAL sync before acknowledging.
The per-range lock keeps receipt queries and duplicate imports behind that
durability wait. `PublishHoldSeconds` excludes this sync;
`PublishSyncSeconds` reports the separate wait.

Durable native receipts, not client responses alone, authorize completion. A lost
acknowledgement is resolved by receipt query without importing history twice.
Unpublished reserved IDs and private SST directories recover on daemon open.
Write/ingest errors, integrity failures, crashes and less than 10% free disk stop
native work. Native pins expire after inactivity and are released on controller
exit. No store lifecycle, routing or configuration action is performed by this CLI.

`--bulk-only` leaves deferred work for a reviewed handoff. Without it, the same
controller switches to the existing metric importer after the native baseline.
Resuming `--engine metric` also handles only unfinished deferred ordinals. An old
controller must not resume a mixed journal: it fails on the empty-proof native
intent; update the controller/status reader first. `completed_names` and
`native_deferred_names` are the native-aware status counters. Counting entire
`verified` ranges as completed is incorrect for mixed journals.

### Range size, explicit name lists and idle transfers

The daemon rejects native ranges above 4096 names (`chunkstore.NativeMaxRangeNames`).
The controller sends every native plan stream as consecutive sub-ranges of at
most 4096 names, so plans with larger segments (the old 100,000-name default,
or `config --mode plan --segment-metrics 10000`) also work. Resume skips the
sub-ranges that already completed. `storectl plan --segment-metrics N` sets
the names per plan stream segment and defaults to 4096.

`storectl plan --names FILE --source URL --target URL --out DIR --apply` plans an
exact name list (one name per line, byte-sorted and unique: `LC_ALL=C sort -u`)
from one buckyd origin to another. The result is the same plan, byte for byte,
that `config --mode plan` writes for a one-member old ring, a one-member new ring
and a `lines` inventory of that file. Use it for gap, deferred and missing-point
fills with `run --engine metric`. `--estimated-bytes` (default 65536) is the
estimate **per name** that the importer batches by.

A spec input's `estimated_bytes` is also per name for `lines`, `buckyd` and
`transfer` inventories, not the inventory total. Planning rejects values above
64 MiB. With an inventory total there (1.2 GB per name in the 13 Nov user/vm
deferred specs), the importer sent one name per transfer. `run` treats a
committed per-name estimate above 128 MiB as unknown. It logs one
`implausible_estimate` error event and batches those rows at 64 KiB per name.
The target's HTTP 413 still splits any batch whose real export exceeds
`--batch-bytes`.

`run --transfer-idle-timeout` (default 2m, 0 disables) bounds each metric-engine
pull, import and verify request. When no request or response bytes move for that
long, the controller aborts the request and logs a `transfer_idle_timeout` event
with `"level":"error"`. A batch of several names splits in half and retries. A
single name gets 3 attempts, then the run aborts and keeps its journal. Verify is
read-only and retries on its own. A native-deferred child is not retried: its
bulk intent stays uncertain and fail-closed, as with any other lost response.
Re-pulling a plain metric task is a target-wins union, so existing target points
still win.

### Metric importer governor thresholds

The metric importer pauses or halves admission when a target's read p99 rises
above:

```
limit = min(--read-p99-ms, max(--read-p99-floor-ms, --read-p99-ratio × baseline))
```

| Flag | Default | Meaning |
| --- | ---: | --- |
| `--read-p99-ms` | 100 | Absolute ceiling (ms); 0 leaves only the relative limit |
| `--read-p99-floor-ms` | 50 | The limit is never below this (ms) |
| `--read-p99-ratio` | 1.5 | Multiple of the pre-copy read p99 baseline (>= 1) |

The baseline is the median of the valid read-p99 samples taken during the
pre-copy observation window (read-isolated samples and samples with fewer than
20 reads are skipped), not the single last reading. A 1.26 ms baseline therefore
gives a 50 ms limit, not 2 ms. Later baselines (after read isolation, or before
whole-store work) use the latest sample. The cache-backlog ceilings
(`--backlog-hard-ratio`, the 90% host-memory estimate), write errors and the
other hard guards still abort the copy. A process restart or counter reset is
not a guard: the host is re-baselined (`rebaseline` event), a host whose helper
or status does not answer is parked (`host_unavailable`, then `host_back`), and
transfers that fail transiently re-send the same batch. `--stall-timeout`
(30m) fails the run only while both hosts of a transfer are up.

Resuming an existing journal: the read-p99 thresholds and the backlog thresholds
(`--backlog-soft-ratio`, `--backlog-hard-ratio`, `--backlog-growth-samples`,
`--cache-bytes-per-point`) are saved in the journal. A resume without these flags
keeps the saved values. A resume that passes one of them overrides the saved
value, raising or lowering it, without a new journal or re-copy. Each override
is printed as a `policy_override` event and a `WARNING` line on stderr, saved in
the journal before any transfer is admitted, and listed with the effective
policy under `backlog_policy`, `read_p99_policy` and `policy_overrides` in
`storectl status`. `--backlog-baseline-window` is fixed: it describes how the
saved baseline was learned. Journals written before the read policy was saved
adopt this run's read flags (default floor 50 ms) and record the replaced 2 ms
floor as an override.

```sh
storectl run --engine metric --plan SAME_PLAN --state SAME_STATE \
  --health-map SAME_HEALTH_MAP --apply --read-p99-floor-ms 80 --backlog-soft-ratio 4
```

Phase 1 is copy-only. Retirement and a writer-drained final delta reconciliation
still require the campaign's separate existing approval. Overlap combining is
currently the reviewed importer and retains its existing admission policy;
phase 2 will replace that combine stage with exact native unions.

### Preserve the campaign's maximum-speed metric policy

The native baseline and deferred metric importer have separate admission paths.
`--engine bulk --bulk-only` remains governor-free and does not inspect metric
policy or host-JWT-renewal environment variables. For a campaign already using
the owner's maximum-speed amendments, a compatible `--engine metric` handoff
must explicitly restore that same policy instead of falling back to the older
metric governor. Preserve the original plan, state, operation, metric flags and
health map; set these bindings to the existing immutable host-local artifacts:

```sh
export RESIZE_MAX_SPEED_DECISION=/campaign/resize-MAX-SPEED-DECISION-v3.json
export RESIZE_MAX_SPEED_DECISION_SHA256=EXACT_RAW_DECISION_SHA256
export RESIZE_MAX_SPEED_WRITE_OK=/campaign/existing-WRITE-OK.json
export RESIZE_MAX_SPEED_WRITE_OK_SHA256=EXACT_EXISTING_WRITE_OK_SHA256
export RESIZE_HOST_JWT_REFRESH=1
storectl run --engine metric --plan SAME_PLAN --state SAME_STATE \
  --health-map SAME_HEALTH_MAP --apply # retain the original metric arguments
```

The decision requires the explicit 14:50 debt removal, 15:20 relative read
thresholds and 15:45 cache-headroom amendments. Its existing copy-only WRITE-OK
must bind the actual manifest ID and SHA256. Host JWT renewal is optional; when
enabled, it reads only the fixed host secret path, keeps key/JWT material in
memory, renews hourly or after401, and grants only read/update. Delete, read
isolation, whole-store and checkpoint-local modes cannot use this override.
There is no new admission baseline or warm-up. Saved normal envelopes and MAX
cache/read/write/process state survive resumes. A real inherited destination
cache pause can be adopted once with `RESIZE_CACHE_PAUSED_ON_START=1`; an already
initialized recovered guard is never rearmed by a retained startup flag.

Metric work retains the exact MAXv3 behavior: pair-local write/process pauses,
destination free-disk and sustained one-minute read guards, cache/age hysteresis,
CPU/NIC/disk/L0/write-stall throttles, no compaction-debt or unlogged throttle,
and measured server transfer limits. Independent source pools and releasing
admission before a429 retry keep a busy source from starving other pairs. The
former90-second response-header deadline is disabled only in this explicit
metric mode; the ten-minute overall request bound and contexts remain.

Only native-deferred bitmap ordinals reach the metric importer. Native-copied
names are never replayed as ordinary empty-proof tasks. An acknowledged native
range resolves its exact durable receipt first; a missing/mismatched receipt
requires native recovery. A deferred child's known proof is checkpointed before
verification and reused after a transient verification failure. If a crash or
lost response leaves only its `bulk-intent` without a proof, metric retry/resume
fails closed instead of importing it twice. Integrity splits retain exact native
ordinals; every permitted skip is separately journaled. Source absence still
requires authenticated HEAD404 plus a fresh exact-prefix catalog absence proof,
bounded to eight concurrent proofs per source, with no MAX count/ratio budget.

Old policy/decision rows, original baselines and unknown campaign audit fields
remain byte-preserved. Mixed/MAX journals therefore retain their history instead
of compacting unknown fields away. This controller changes no daemon API or
storage behavior and includes no optional receipt-reuse or initial-copy-marker
accelerator. Normal metric behavior is unchanged when MAX has never been enabled;
an audited MAX metric resume cannot silently drop its explicit decision.

## Proof input and profiles

These commands write private proof artifacts and stores, never a live destination.
Use a root read token in `BUCKYD_TOKEN`; no token is written to capture metadata.
Check free disk before capture, and remove private captures/profiles afterward.

```sh
storectl capture-native --source http://DONOR:PORT \
  --names planned-sample-names.json --out /private/scratch/native.json
storectl bulk-eval --native --native-capture /private/scratch/native.json \
  --scratch /private/scratch --batch 100000 --workers 32 \
  --overlap-percent 50 --profile-prefix /private/scratch/native-proof
```

The evaluator seeds its donor through the reviewed importer, compares the native
candidate with that importer, includes native build/ingest/publication in timing,
and compares every archive's retention and point bits. Deferred combines run
outside native timing. `--memory` uses virtual Pebble files and must not be reported
as physical disk/NIC performance. Classic `--fixtures` inputs retain real archive
values but do not prove original production native layout. `--repeat` is reported
as replication and is allowed only for classic fixtures.

The private donor defaults to a 1 GiB block cache with 128 data shards, matching
production export concurrency rather than the old 32 MiB / seven-shard fixture.
`--source-cache-bytes` and `--source-cache-shards` permit matched controls.
`--source-scratch` places the donor on a separate disk when available. Native
daemon sessions use the owning daemon's configured cache directly.

An opt-in Linux diagnostic compares both cache topologies on synthetic native
histories and checks every point bit; it does not qualify production throughput:

```sh
GRAPHITE_NATIVE_CACHE_EVAL=/private/evidence TMPDIR=/private/scratch \
  GOTOOLCHAIN=go1.27.0 go test -mod=vendor ./internal/downsize \
  -run '^TestNativeExportCacheScaling$' -v -count=1
```

`GET /v1/native/stats` reports native wire/SST bytes, build/ingest time and creation
lock wait/hold/max-hold. CPU/mutex/block profiles and Linux device/NIC/CPU counters
must establish what binds before claiming sustained physical throughput.

## Time-window gap fills

Native export, transfer and combine accept an optional **[from, until)** window
of archive timestamps. Both endpoints are required, in Unix seconds or whole
second RFC3339. Use the target-wins engine for existing names:

```sh
storectl plan --spec gap-spec.json --out gap-plan --apply \
  --from 2026-01-01T00:00:00Z --until 2026-01-01T01:00:00Z
storectl run --plan gap-plan --state gap-window.jsonl \
  --engine bulk --bulk-only --combine-existing --apply
```

Alternatively supply `--from` and `--until` on `run` with an existing range plan
and a separate gap-fill journal. The window is hashed into new plans and range
identities, checksummed into v3 transfer headers, and saved in the journal domain.
Resumes inherit saved endpoints; changing them requires a separate operation.
All peers must advertise `NativeTimeWindow`. Windowed runs require `--bulk-only`;
metric fallback, whole-store replacement and `--merge-session` are refused.
Without a window, the original v2 protocol and full-retention behavior remain.

Each archive keeps the same normalized, ring-selected source values as the full
native copy. Equal target timestamps win, including signed zero. Target points
outside the window retain their exact timestamp and IEEE-754 value bits, including
NaN payloads. A ring alias that would evict an outside target point fails closed. Sources with
newer ring owners a full retention span beyond `from` also fail closed, since
those omitted owners could invalidate target timestamps inside an expired window.
An overlapping leading bucket has its timestamp before `from` and is skipped.
A coarse bucket starting inside the window but ending after `until` is copied
only when its entire source interval has elapsed and every immediate finer
sample is present and non-NaN. Its stored coarse value stays authoritative;
it is never recomputed. Other partial boundary buckets are skipped. Receipts
persist `WindowSkipped` (ordinal, archive, timestamp, reason), also emitted as
`boundary_skipped`; inspect these before declaring the gap covered.

Only window points go over the wire. The source still checks retained groups for
ring ownership and integrity; the receiver may read/reassemble the target history.
Existing per-name and worker memory limits continue to apply. This reduces network
bytes, without promising throughput proportional to the byte reduction.

Local Apple M4 Max benchmark (32 names, 2M physical points per archive on both
sides, real target-wins publication, in-memory Pebble, three 1× runs):

| Mode | Median names/s | Wire bytes/name |
| --- | ---: | ---: |
| Full retention | 17.48 | 1,060,362 |
| 1-hour window | 17.80 | 2,201 |

The throughput ratio is 1.02×; wire reduction is 481.8×. This measures the existing
heavy synthetic fixture, not production disk/NIC throughput. Run with
`go test -p 1 -parallel 1 ./internal/chunkstore -run '^$' -bench
'^BenchmarkNativeWindowHeavy$' -benchtime=1x -count=3`.

Sync also accepts `--max-batch-bytes` and `--transfer-idle-timeout` and
forwards them to every missing-name and hole-fill transfer, including probes
and retries. Configure these limits when starting a new run:

```sh
storectl sync --source http://source:4242 --to http://target:4242 \
  --state ./sync-state --max-batch-bytes=16777216 --transfer-idle-timeout=80s
```

If a long-name catalog page exceeds the HTTP decoder byte limit, discovery
retries the same cursor with fewer names and retains the smaller page size.
Existing sync and single-source copy journals remain reusable.

Missing-name retention checks use `--streams` bounded parallel batches and
checkpoint each completed `--verify-batch` in the sync journal. Each bounded
wave is copied before checking the next wave, so large catalogs start importing
without waiting for every source name to be checked. A batch `/info` 404 falls
back to recursive halves until missing names are isolated; healthy sub-batches
remain batched. An absent name can be tried on a later source. Before resolving
an empty name, sync checks the target and every configured source, including
peer survivors, over all native retention archives. Proven empty names receive
`absent_all_sources` in `sync.jsonl` and `resolved.json`, and do not remain residual.
Failed or incomplete proofs retain machine-readable reasons in `residual.json`.
Fill rounds continue while the remaining hole/skip count decreases; use
`--max-rounds N` to impose a limit (`0`, the default, converges). Stalled fills
retain `persisted_after_fill` with source, step, count and timestamp evidence.
Resume with the same batch and stream settings to reuse the copy wave journals.
If a metadata request ends in EOF or a timeout, the client halves its name
batch and retries the same cursor. It remembers the smaller cap per source
for the rest of the run; single-name failures still use `--host-wait`.

### Recover a recent gap in short-retention metrics

Sync normally skips names whose archives all retain at most three days. For a
recent gap, explicitly include those names so a two-day archive is compared and
filled over the requested window too:

```sh
storectl sync --source http://peer-a:4242 --from http://peer-b:4242 \
  --to http://target:4242 --window incident:1794595620:1794597120 \
  --include-short-retention --state ./incident-fill
# Independent verification: use a new state directory with the same options.
storectl sync --source http://peer-a:4242 --from http://peer-b:4242 \
  --to http://target:4242 --window incident:1794595620:1794597120 \
  --include-short-retention --state ./incident-verify
```

Existing target points still win. The opt-in is part of the journal identity:
use a fresh state directory when enabling it after a default run, so earlier
skipped comparisons cannot be reused as verification.

### Window-only sync copies

With `sync --window`, missing names are selected by source native exports over
those windows. Names with no window points are skipped; selected names are
copied immediately in bounded batches through the existing native window
exporter and target-wins combiner. Hole fills use the same window restriction.
The catalog still has to be scanned, but full-history metadata and transfers
are avoided. Sources must support native time windows, and the
target must support native window combine; missing support fails explicitly.
No full-history transfer fallback is used. Incomplete trailing coarse buckets
omitted by the native window exporter are reported as failed names/residuals,
so a partial boundary copy cannot be reported as complete.

```sh
storectl sync --source http://source:4242 --to http://target:4242 \
  --state ./gap-state --window incident:1794592020:1794592680
```

Window ranges are planned against both the name-count and total name-byte
limits before a pull or selection export. Planned splits retain the same child
journal identities as older failure-driven splits, so resume reuses their receipts.
A target-side window conflict leaves that name unchanged and records its name,
ordinal and reason in the durable receipt's `Skipped` list. Other names in the
range continue. Sparse compressed history can contain multiple timestamps for
one circular slot; the combiner must retain such a conflict rather than rebuild
it into a ring that loses outside points. These deferred names remain failed
copies for exhaustive verification and prevent readiness until resolved. Older
servers still return a range-level conflict and require client isolation retries.

Existing target values and points outside the windows remain unchanged. The
usual `--settle` cutoff and short-retention policy still apply. Full-history
sampling is disabled in window-only mode. To request the previous full-history
missing-name copies, fills and `--sample-every` behavior, add `--full-history`.
Without `--window`, behavior is unchanged.

The saved configuration fixes the full-history/window-only scope, windows,
verification batches and settle cutoff. Changed donor, target, ownership or window
inputs select a named child scope as described under resume above.

A catalogued source name whose native snapshot omits retention metadata is unresolved (for example, pending writer state). Window selection records that name as an unresolved residual and continues copying healthy peers in the batch. Skipped selections are retried on fresh native pins when resuming and again after the missing-name scan. Only a complete window selection, followed by a successful window-only copy when points exist, writes a durable resolution. Original selection and native copy intents stay unchanged. Unresolved source coverage still prevents a successful exit even if another replica or serving-archive verification finds no holes; it is never treated as empty history.

### Durable discovery and progress snapshots

Run `storectl sync --resume <state-dir>` after SIGINT, a deadline, or a crash.
Sync appends its union and missing-name files in bounded chunks, fsyncs
both, and journals their byte offsets and each source's last consumed name.
Recovery discards only bytes after that checkpoint and continues each source
with `after=<saved name>`. Prefetched pages never advance the saved cursor.
Completed verify, retention-check, and fill batches keep their existing journals.
Existing state directories remain valid; earlier completed listings are reused.
Old interrupted listings without checkpoints require one fresh discovery.

Plan-free `copy` also saves each source's catalogue in fsynced pages beside its
state journal. On resume, saved names are replayed through completed transfer
ranges before listing the remaining pages. This keeps discovered but not yet
copied names pending. The copier and background name counter share this log,
so counting does not relist the source. Keep these sidecar files with the journal.
Only one process may use a state at a time.

Watch `STATE/progress.json` for `sync`, or `STATE.progress.json` for `copy`
(where copy's `STATE` is a journal filename). The file is atomically replaced
at startup, every three seconds, and on exit. It includes `phase`, `round`,
`cursors` keyed by source origin, `names_discovered`, `names_verified`,
`names_copied`, `names_filled`, `holes`, `names_per_second`, `last_update`,
`status`, and an optional `error`. Counts come from durable journals: discovery
counts the union for sync and source catalogue entries for copy; verification
and hole observations accumulate across rounds. `holes` counts observed missing
points, including observations repeated in later rounds. The rate counts newly
checkpointed work per second since this invocation started. Journals remain
the source of truth; the snapshot is for monitoring. No tokens enter these files.

Copy progress events and the final summary separate `http_429s` across all
peers from `target_429s` and `source_429s`. `target_429_reasons` counts observed
`transfer_slots`, `storage_pressure`, and `unknown` responses. Each backpressure
event includes its rejecting `host`, request `via_endpoint`, and `reason`.
Recognized forwarded source-export rejections belong to the source; unrecognized
responses remain unclassified. A later debt sample does not establish why an
earlier request was rejected. Retry and admission behavior is unchanged.

Resume verification with more parallel reads while keeping copy batch receipts stable:

```sh
storectl sync --from http://source:4242 --to http://target:4242 \
  --state ./sync-state --streams 16 --verify-streams 128
```

Keep the original `--streams` and `--verify-batch` when resuming. `--verify-streams`
changes verification workers only; zero keeps the original shared worker count.

### Pre-cutover merge from a live donor

Use an explicit session only when a later backfill owns the donor's cached and
post-snapshot delta:

```sh
storectl run --plan plan --state merge-state.jsonl \
  --engine bulk --bulk-only --merge-session precutover-history --apply
```

Both donor and destination must advertise `NativePinnedMerge`; upgrade hosts
before using this mode. It exports the donor's committed MVCC snapshot even for
names already in cache or revised after the pin. A name that exists only in cache
has no committed history to export and remains deferred. Every target name is
still created only if absent at publication, including a name created while the
import was being prepared. Existing names are skipped. Combine, metric fallback,
deferred combine, deletion and reconciliation are refused in this mode.

The controller fsyncs a `NativeSource` journal row before the first pull from each
pin. It contains the donor origin, merge session, source pin ID,
`SnapshotStartedAt` (before the pin), `SnapshotPinnedAt` (after the pin),
`BackfillFromUnix: 0` and `BackfillFullRetention: true`. The explicit safe event
lower bound is Unix 0, so no queued or historical timestamp can fall before it.
Retain every row across resumes and use the earliest start per donor for the
post-cutover delta. This is a **commit boundary**, not an event-time watermark:
queued points and late input can carry earlier timestamps. Backfill all retained
history for those names (or use an independently proven earlier event bound),
then require complete timestamp/IEEE-754 parity. Do not truncate backfill to the
wall-clock pin time. A restarted controller takes a new pin and records another
boundary; completed range receipts remain authoritative.

Without `--merge-session`, live cached/revised names retain their existing
conservative deferral behavior.

## Local maintenance

The same binary provides maintenance commands; no separate maintenance binaries
are installed. Run `storectl maintain ACTION --help` for action flags.

| Command | Use |
| --- | --- |
| `storectl maintain cold-pack` | Pack, unpack or downgrade an exclusively opened offline store; see [cold-pack](../../doc/cold-pack.md). |
| `storectl maintain convert` | Import complete Whisper archives with identity-bound resume and verification; see [conversion](../../doc/shared-exact-blocks.md#bulk-conversion). |
| `storectl maintain prune-empty-dirs` | Remove empty original directories while checking daemon readiness; see [pruning](../../internal/storemaint/prune/README.md). |
| `storectl maintain reclaim-orphans` | With `-online -host URL`, sweep unreferenced IDs through the live daemon; otherwise inspect orphaned staged imports offline; `-apply` publishes reclaimed ownership. With `-unreferenced-ids -below-id ID`, count (or with `-apply` delete) the keys of metric IDs that nothing references. |

Offline actions retain the store's exclusive-open and source-binding checks.
Stop the daemon before cold-pack, conversion into its store, or orphan reclaim.

### Unreferenced metric IDs

A metric generation keeps its data under per-ID key spaces: chunks (`c`),
metric-prefixed continuation keys (`u`), continuation keys in every time bucket
(`t` + bucket + `u`), revisions (`r`), transfer receipts (`a`) and mutation
histories (`proof/ranges/`). When a catalog record is replaced or removed
without dropping them, nothing reads them again and compaction keeps them.

`storectl maintain reclaim-orphans -store DIR -unreferenced-ids -below-id ID`
builds a bitmap of every referenced ID: catalog records, native reservations
and receipts, combine intents, origins and pieces, staged transfer deletes and
pending file cleanups. It then reports each maximal run of other IDs in
`[-from-id, -below-id)` that still holds keys, per key space, with byte
estimates (`EstimateDiskUsage`). The fence must be at least `-margin-ids`
(default 16,777,216) below the allocator watermark, so recent reservations are
never swept. The dry run opens the store read-only; `-apply` writes one range
deletion per run and key space, and compaction frees the space later.
`-min-run-ids N` leaves shorter runs alone, which bounds the number of range
deletions; `-count-keys` also counts the keys (it scans every range).

```sh
storectl maintain reclaim-orphans -store /var/lib/carbon/store -unreferenced-ids -below-id 300000000 -from-id 90000000
storectl maintain reclaim-orphans -store /var/lib/carbon/store -unreferenced-ids -below-id 300000000 -from-id 90000000 -apply
```
Pruning checks the running local daemon and retains its health and filesystem
guards. Existing maintenance checkpoints and receipts retain their data format.

### Online unreferenced-ID reclamation

Use the running daemon's open database through buckyd; ingestion and render
requests continue. Dry run is the default. The URL is the buckyd admin listener,
and the secret file is the same JWT secret used by other maintenance commands.
Root (`namespaces: ["*"]`) `read` permits status and dry-run jobs; root `update`
is required to start or advance an apply job, and to cancel a job.

```sh
storectl maintain reclaim-orphans -online -host http://127.0.0.1:4242 \
  -secret-file /path/to/buckyd-secret -below-id 300000000 -from-id 90000000 -min-run-ids 64
# After reviewing the dry-run result, repeat with -apply.
storectl maintain reclaim-orphans -online -host http://127.0.0.1:4242 \
  -secret-file /path/to/buckyd-secret -action status
storectl maintain reclaim-orphans -online -host http://127.0.0.1:4242 \
  -secret-file /path/to/buckyd-secret -action cancel
# Resume an apply job after cancellation, client loss or daemon restart:
storectl maintain reclaim-orphans -online -host http://127.0.0.1:4242 \
  -secret-file /path/to/buckyd-secret -action resume
# Ramp an unfinished job to 256MiB/s without moving its cursor:
storectl maintain reclaim-orphans -online -host http://127.0.0.1:4242 \
  -secret-file /path/to/buckyd-secret -action set-rate -bytes-per-second 268435456
# Or resume it unpaced, retaining write-stall and L0 guards:
storectl maintain reclaim-orphans -online -host http://127.0.0.1:4242 \
  -secret-file /path/to/buckyd-secret -action resume -bytes-per-second 0
```

`-batch-ids` (default 2^33) bounds each range deletion. `-batch-bytes`
(default 1TiB) splits ranges by estimated disk usage, down to one ID.
`-bytes-per-second` (default 32MiB/s) optionally caps estimated tombstone input;
a positive rate additionally limits a range to about one second of input.
A zero rate permits whole orphan runs, subject to the explicit bounds and store
pressure. Each deletion checkpoints its cursor and pending span atomically;
the next step flushes the tombstone so Pebble can form delete-only compaction
hints. There is no synchronous manual compaction per range. Fully covered older
SSTs can be dropped without rewriting their contents; partially covered files
are left to normal background compaction. `done` means the tombstones are
flushed, not that every physical byte has already been returned.

Jobs pause during Pebble write stalls, at `-l0-threshold` (default 12 L0 sublevels),
or when compaction debt reaches 5% of the disk footprint (bounded to 1..64GiB).
Pressure guards remain active when unpaced. Existing store-wide I/O pacing applies.

`resume` and `set-rate` accept `-bytes-per-second`, `-batch-ids`, `-batch-bytes`
and `-l0-threshold`. Only explicitly supplied flags replace saved values, and
the replacement is synced before another step. Existing jobs retain their old
small bounds until explicitly widened, for example with `-batch-ids 8589934592
-batch-bytes 1099511627776 -bytes-per-second 0`. `set-rate` prints status and exits
without advancing or resuming; it takes effect between bounded requests and also
works on paused or canceled jobs. Cancel interrupts a rate or flush wait; pending
work remains durable. Pebble owns already submitted I/O, which can finish after
cancel. New limits survive client loss and daemon restart. Fence, cursor and
apply/dry mode cannot be overridden; even explicit `-apply=false` or fence flags
on resume/set-rate are rejected. Start a new job to change those options. Resume
signs an update-capable token automatically; repeating `-apply` is unnecessary
and rejected.

`GET /v1/maintenance/reclaim-orphans` returns status. POST accepts
`{"Action":"start","Options":{"Below":300000000,"From":90000000,"Margin":16777216,"MinRunIDs":64,"Apply":false}}`,
or `{"Action":"step"}`, `{"Action":"resume"}`, `{"Action":"cancel"}`.
Rate patches use a separate, restricted object, for example
`{"Action":"set-rate","Rate":{"BytesPerSecond":0,"MaxIDs":131072,"MaxBytes":134217728,"L0Threshold":8}}`
or `{"Action":"resume","Rate":{"BytesPerSecond":268435456}}`.
Omitted or null rate fields retain the saved value; byte/ID bounds and the L0
threshold must be positive. Unknown fields (including fence, mode or cursor
fields inside `Rate`) and `Options` on resume/set-rate are rejected. The API
retains its start default of 32MiB/s for omitted/zero `Options.BytesPerSecond`;
use an explicit zero in `Rate` to remove pacing. Changing an apply job's rate
requires root `update`, just like advancing it; dry-run rate changes need `read`.
Only one job exists per store. Every POST step performs at most one range
deletion or pending flush; storectl drives those steps until done. Disconnecting
leaves a durable cursor without an unattended background sweep. Resume retains
stored options except explicitly patched rate limits; a completed or canceled job can be replaced with a new
start. If a canceled job has a pending flush, resume it before starting a
new job. No `-store` open occurs in online mode; offline mode remains available.

The job captures the allocator watermark and one consistent snapshot of all
durable references. It also retains IDs from this process's earliest import
reservation onward: those reservations can still publish from memory. This also covers
non-contiguous combine preparation reservations beyond an intent's first-ID
plus count envelope.
This deliberately leaves some new orphans for a later process lifetime; an ID
margin alone cannot protect an old, long-running reservation. Native/combine
intents, receipts, pieces and origins are included in the live bitmap. A fresh
bitmap is built after restart; the original fence, bucket list and cursor stay
fixed. The snapshot is released before deletion so it does not pin SST files.

A synced transaction records each tombstone together with its pending
flush span and next cursor. Restart replays the pending flush before
advancing, including when the deleted keys are already invisible. Status
reports estimated orphan bytes and disk bytes before/after. Reclaimed bytes
are the positive net disk reduction, affected by concurrent writes and delayed
obsolete-file removal. Prometheus exports `store_orphan_reclaim_ids_swept`
(ID/key-space pairs), `ranges_deleted`, `estimated_bytes`, `reclaimed_bytes`,
`paused`, and `state` under the same `store_orphan_reclaim_` prefix. These are
per-job gauges, restored from the durable checkpoint on daemon startup; state codes are idle=0, running=1, paused=2, canceled=3 and done=4.


## Input journal inventory

`storectl inventory inputlog -manifest snapshot.json -output candidates.jsonl.gz`
reads an immutable, exact-length input journal prefix. It verifies the full
captured SHA256 and every payload CRC, then writes sorted candidate names for
the manifest's timestamp windows. It never opens a running journal or writes
metric data. See the [manifest and limits](../../internal/inputlog/inventory/README.md).
The candidate list alone does not authorize filling; use `storectl sync` with
the appropriate acknowledged source and gap windows for recovery.

`storectl maintain anchors -secret-file /path/to/secret -journal dry-run.jsonl`
inspects archive anchors through buckyd. Applying requires `-apply -plan PLAN
-write-ok WRITE-OK`, with the plan SHA256 in WRITE-OK. See
[anchor maintenance](../../internal/storemaint/anchors/README.md).

`storectl inventory sealed -sst-dir SNAPSHOT -out inventory.json` inspects
immutable SST classes and ordinary eligibility; see [limits and interpretation](../../internal/sealedinventory/README.md).

## Offline part identities and digests

```sh
storectl inventory parts -dir ./snapshot/parts
storectl inventory parts -dir ./legacy-ssts -allow-legacy
storectl inventory parts -format prom-import -dir ./imported-block
storectl inventory parts -native-root ./native
```

Run against a stable offline copy. The command opens files read-only, writes
one JSON object to stdout, and exits nonzero after reporting any inventory
issue. It opens only the directory and its files. `-dir` and `-format`
errors are command usage errors.

The default `gcp3` format pairs `NAME.sst` with `NAME.sst.descriptor` in a
single directory. It supports canonical GCP3 descriptor schemas 1 and 2,
including group-wide schema-2 SSTs. The verifier checks the SST size and
SHA-256, first and last encoded keys, and table record count. The complete
identity is the group, virtual shard, signed time partition and 16-byte part
ID. A virtual shard of `65535` represents a group-wide part. The directory
scan can detect a missing member of a pair. It needs an independent inventory
to establish whether an entire pair is absent.

`-allow-legacy` accepts a single-scope GCP3 SST with no sidecar. It scans its
keys for scope and order and reports its computed SHA-256. An operator needs
an independent fingerprint to verify those bytes and a sidecar to recover
provenance. `prom-import` audits the active parts in one committed `block.json`
directory using its manifest-bound descriptors and their `data.part` and
`index.bin` fingerprints. Parts outside the manifest and optional index images
are outside this audit.

## Offline native owners

Use the converter's completed export. With a dictionary-backed export, pass
the completed dictionary used by the converter.

```sh
storectl native bootstrap -from ./converted -dictionary ./dictionary -root ./native
storectl inventory parts -native-root ./native
storectl native snapshot -root ./native -dest ./retained
storectl inventory parts -native-root ./retained
```

Bootstrap verifies the receipt, the logical row count, and any scoped IDs
before publishing a native catalog. The destination must be a new root or an
empty root. A retry can reuse a root with an unpublished staging directory.
The root lock excludes a second writer. Each snapshot destination has its
own catalog and exact SST bytes and can be reopened independently.

Native inventory uses the committed catalog and reads the bound files through
a pinned snapshot. Use a stable offline root. Inline descriptor bindings in
older name-keyed owners remain readable after copying, even if the old
sidecar or absolute directory hint is stale. Native inventory reports the
bytes of the bound SSTs. The owner and snapshot commands leave the source
files read-only.

### Replay pending archive rows

For a packed export, bootstrap with `-key-policy packed`. Pass bounded
batches of resolved archive samples to `native replay`. Each JSON Lines
record has base64 `Key` and `Value` fields in the same format as
`native scan -data-only`. Supply GCP3 name keys and singleton archive
values in the target owner's existing group, shard, UTC month, and part.
Replay checks the exact dictionary policy, archive step, and ring slot.

```sh
storectl native bootstrap -key-policy packed -from ./converted -dictionary ./dictionary -root ./native
storectl native replay -root ./native -input ./tail-001.jsonl
storectl native snapshot -root ./native -dest ./resumed
storectl native replay -root ./resumed -input ./tail-002.jsonl
storectl native scan -root ./resumed > ./archive.jsonl
```

Replay publishes one segment per batch and prints cumulative `Segments`,
`Rows`, and `Bytes` before duplicate resolution. The owner admits at most
128 segments, 262,144 rows, and 32 MiB of segment data. Each segment has
an 8 MiB limit. Long group prefixes can lower the row limit to bound the
expanded view. An empty batch leaves the owner as it was.

The catalog commits a segment only after its file and directory are synced.
Reopen ignores unpublished segments and checks the length, digest, and
checksum of every committed segment. Retry the same batch after a failure.
If the catalog already references it or maintenance has folded it in,
replay returns the existing totals.
A saved snapshot includes exactly the segments committed when it was opened.

Scans emit each key once within its committed part scope. A sealed SST value
from the original archive has priority. Among replayed versions, including
rows already folded into a sealed part, the greatest timestamp wins, then a
correction wins over a baseline, then the greatest order wins. Equal ranks
keep the first admitted value. Scans include policy envelopes by default.
Inventory continues to report the verified physical SSTs. Older readers
refuse a catalog with committed L0. Keep a pre-replay snapshot when an older
reader needs access.

### Compact an offline packed owner

```sh
storectl native maintain -root ./resumed -retain-retired 10m -max-part-bytes 536870912
storectl inventory parts -native-root ./resumed
```

With the native owner offline, maintenance folds committed replay segments
into the corresponding sealed SSTs. The default processes every scope with
pending rows, committing each scope separately. Supply all four of
`-group`, `-vshard`, `-partition`, and `-part` to process just one
inventory scope. The partition is the UTC month start in Unix seconds and
the part ID is the hexadecimal inventory ID. A segment that spans scopes
stays live until all of those scopes have been compacted.

Maintenance syncs the replacement SST before atomically committing its
descriptor, the replay progress, and the retirement bindings. Retry the same
command after interruption. Already compacted scopes need no work. The
replacement file must fit both the configured per-part budget and a quarter
of available filesystem space. An oversized scope retains its committed
inventory and pending rows. Earlier scope commits remain valid.

Retirement waits for both the recorded grace period and release of any
snapshot that references the file. The default grace period is one minute.
A later maintenance invocation sweeps eligible files even with no pending
rows. Use `-retain-retired 0` to make replacements eligible as soon as the
last reference releases them. This option sets deadlines for new retirements.
Maintenance preserves logical archive rows and policies. A catalog that has
undergone maintenance requires a reader that supports its new version.


### Seal closed windows in an offline packed owner

```sh
storectl native maintain -root ./resumed -rollup-policy classic-closed \
  -rollup-through 1735689600 -rollup-workers 4
```

The Unix-second fence is exclusive. A coarse window is eligible when its
end is at or before the fence. Maintenance first compacts pending rows,
then evaluates windows using each metric's packed archive policy. The
ordinary archive scan keeps its input rows, including the open window.
The owner exposes the last complete coarse checkpoint to snapshot readers.

The command processes the whole owner and accepts one to eight workers.
`-rollup-max-batches N` limits the invocation to N groups of packed metric
IDs. Use the same fence to resume. Each batch syncs its chunk files and
output directory before one catalog commit records the descriptors and
cursor together. A completed checkpoint stays visible during a new build.
If source parts change before a build completes, maintenance starts a new
build from the new input. The fence can advance or stay the same.

The JSON `Rollup` object records the cursor, batches, chunks, output bytes,
and archived cells written by the invocation. `Complete` marks publication.
The same input and fence produce a no-op on retry. Older readers require a
snapshot from before rollup maintenance.

### Serve Find, Render and Info from an offline packed owner

This example uses the differential test's metric and clock.

```sh
storectl native serve-readonly -root ./resumed -listen 127.0.0.1:8080 -as-of 1706745721
curl 'http://127.0.0.1:8080/metrics/find/?query=fixture.archive.step1.*&format=json'
curl 'http://127.0.0.1:8080/info/?target=fixture.archive.step1.method1&format=json'
curl 'http://127.0.0.1:8080/render/?target=fixture.archive.step1.method1&from=1706745337&until=1706745721&format=json'
```

The listener binds to numeric loopback addresses and prints the bound address
on startup. It pins the committed snapshot for its lifetime and serves exact
metric names through the carbonserver Render and Info formats. Find serves
Graphite globs in JSON, CarbonAPI protobuf v2/v3 and pickle. Its default trie
order emits a leaf before a same-named branch. Use `-find-order=trigram` for
the classic trigram index's virtual path order. Find uses the pinned
dictionary's normalized names. It reuses the derived `find-index` beside the
catalog on restart, builds it again after a dictionary change, and can build
it in memory on a read-only filesystem.

Render selects
one archive for the whole interval under the stored retention policy. The
most recent complete rollup checkpoint supplies closed coarse windows, and
the input archive supplies fine points and open coarse windows. Responses are
limited to 1,048,576 points per request.

Archive selection uses the wall clock by default. Supply `-as-of UNIX` to
replay an offline snapshot at a fixed clock. Stop the listener to release
its snapshot and allow maintenance to take the root lock.

### JSON version 1

| Field | Type and meaning |
| --- | --- |
| `version`, `format` | Integer `1` and string `gcp3` or `prom-import`. |
| `bytes` | Total bytes of the files listed in `parts[].files`. |
| `parts` | Array, in filename order for GCP3 or postings-span order for a Prometheus import. |
| `parts[].name`, `identity` | Relative part name and an object with `group`, `id` (32 lowercase hex digits), and GCP3 `vshard` and `partition` integers. `identity` is `null` when unavailable. |
| `parts[].provenance` | Producer `incarnation` (32 lowercase hex digits), `stream`, inclusive `minOrder` and `maxOrder`, and optional nonzero `sequence`. `null` when unavailable. |
| `parts[].encoding`, `tableFormat` | Descriptor value encoding and the SST container format, when available. |
| `parts[].descriptorDigest` | When available, 64 lowercase hex digits. GCP3 uses SHA-256 of `go-carbon-v2part-descriptor-v1` followed by a zero byte and the canonical descriptor. `prom-import` uses the raw descriptor hash from `block.json`. |
| `parts[].digestStatus` | `verified` when declared checks passed, `computed` for a legacy SST without an expected digest, `mismatch` when size or hash differs, or `unavailable` when verification could not complete. |
| `parts[].files` | Array of observed fingerprints with part-relative `name`, integer `bytes` and 64 lowercase hex digits in `sha256`. |
| `issues` | Array with stable `code`, human-readable `message` and, where applicable, the relative part `name`. For `duplicate_part`, `other` is the first part with that identity. |

Issue codes are `missing_part`, `missing_descriptor`, `invalid_descriptor`,
`invalid_part`, `duplicate_part`, `digest_mismatch`, `empty_inventory`,
`invalid_inventory` and `inventory_unavailable`. The report records producer
provenance as stored. Its integrity checks cover physical files and SST key
boundaries. Use an independent source to establish authenticity, logical
sample coverage, or the completeness of a snapshot.

`storectl maintain fold-ooo -secret-file /path/to/secret -dry-run` inspects
sidecars through authenticated buckyd maintenance. Omit `-dry-run` and supply
`-checkpoint cursor.json` to fold with resumable progress. See [sidecar maintenance](../../doc/store-ooo-fold.md).

`storectl maintain migration rebind -proof FILE` preserves reboot-stable
source/store bindings for systemd ExecStartPre. Use `record` once and `inspect`
for a read-only qualification. See [installation and safety contract](../../internal/storemaint/migration/README.md).

### Store restarts during sync

`sync` waits through refused/reset connections, truncated responses, HTTP
502/503/504 (including source errors forwarded by native pulls), and store
recovery/readiness errors during copy, verification, fill and final READY checks.
Restart waits use jittered exponential backoff capped at 30 seconds and have no
time limit by default; `--host-wait` remains the admission busy budget.
Authorization, invalid data, consistency and storage failures still fail.

Native snapshot pins lost during restart are replaced, while durable range
receipts and discovery/verification cursors retain the original journal identity.
After stopping the client, use `storectl sync --resume STATE_DIRECTORY` to load its
saved settings. Keep that directory and any adopted legacy copy journal.

Use `storectl sync --resume STATE --timeout 2h` to bound the whole invocation,
including restart waits, or `--timeout 0` to remove a saved deadline on resume.
Cancellation keeps durable progress for the next `--resume`.

Rate-limited WARN events report retry attempts and waiting seconds. Graphite
exports `store_retries`, `store_wait_seconds` (wall time with at least one pending
restart wait), and `waiting_for_store` under the existing run prefix, including
capacity probes and READY read-back before/after the main transfer phases.
The main transfer's `progress.json` also exposes `waiting_for_store`.

A terminal sync with residuals emits `sync_done` with `level: "ERROR"` and returns
a nonzero exit status. Each distinct metric that still has holes after an
accepted fill also emits `sync_repair_failed` with `level: "ERROR"`, `metric`,
`reason: "persisted_after_fill"`, and its source/window/archive evidence. These
failures publish the fixed Graphite gauge
`tools.storectl.<runner>.<run>.sync.repair_failed_names`; metric names remain in
logs rather than becoming Graphite series. The count is retained through parent
READY finalization within that client invocation and starts at zero for a new
invocation. `residual.json` retains the full terminal residual evidence. An
accepted transfer alone never proves a repair.

Fill progress totals count distinct `(metric, source)` transfers. A metric with
holes in multiple archives or windows is selected once per source; donor fan-out
can legitimately make this count exceed the preceding distinct verified-name
count. `sync_round.holes` separately retains archive/window hole observations.

### Named sync exceptions

`storectl sync` records names exceeding the store's 4,096-byte creation limit in
`policy-skipped.json`. These names never reach copy, verification or READY reads
and do not prevent READY. Names still unresolved after the existing bounded
selection or repair retries are recorded in `quarantine.json`; the remaining
names continue through every phase. Both files contain the name, reason, phase,
and first/last observation time and survive `--resume`. Recovery jobs share their
parent's lists, preserving the original journals and immutable copy selections.

Each issue update is durably appended to `quarantine.json.jsonl` or
`policy-skipped.json.jsonl` before a phase can acknowledge the exclusion.
Phase completion and exit checkpoint these journals into the same sorted JSON
arrays using atomic rename. Resume replays pending transactions; a torn final
append is discarded, while complete corrupt records fail loudly. Keep journals
with their snapshots. Before downgrading to an older client, let the new client
checkpoint so the legacy arrays include every acknowledged exception.

Each newly excluded name emits an ERROR event. Progress JSON and Graphite expose
`quarantined` and `policy_skipped` counts under the existing sync metric prefix.
An otherwise successful final attestation is `READY_EXCEPT` when quarantined
names remain, with their count and list path in `ready.json` and exit code **3**.
It does not certify coverage for those names or count them as copied. Exit **2**
continues to mean incomplete readiness; process, scope and read-back gates still
apply to every other name. Keep both lists with the unit's saved state; resume
preserves the exceptions rather than repeatedly attempting their failed work.
# Immutable part staging (experimental)

`storectl sync --parts` transfers complete encoded files from a retained,
coherent v2 snapshot. It does not decode metric names or values. A format reader
implements `v2core.PartSnapshotReader`; its lease must cover hard-link creation.
The command also accepts that reader's trusted local JSON inventory:

```json
{"Version":1,"Parts":[{"Path":"/scratch/sealed/part.sst"}]}
```

```sh
storectl sync --parts --snapshot-source /scratch/parts.json --snapshot-dir /scratch/snapshot-1
storectl sync --parts --snapshot-dir /scratch/snapshot-1 --part-listen 127.0.0.1:8048
storectl sync --parts --part-from http://127.0.0.1:8048 --part-target /scratch/replica --part-streams 8
```

Make a fresh hard-link snapshot from the reader's next committed inventory and
reuse the target directory. Only new content-addressed part IDs are downloaded.
Restart the same receiver command after interruption: completed files are
checksum-verified locally and skipped; at most one unfinished file per stream
needs retransmission. The OS target lock releases even after SIGKILL. Files are
SHA256-verified and fsynced before rename and directory sync. The snapshot manifest
is published last. Corrupt completed files fail loudly. Target-only files remain.

This mode stages parts; it does not install them into a live engine or declare
placement coverage, tail catch-up, target fencing or READY. The format owner must
include catalogue, policies, tombstones and frontiers in its coherent inventory.
Never pass a scan of an active database directory as an inventory. Hard links
require the snapshot and original parts to share a filesystem and retain disk
space until the snapshot is deleted.

The standalone HTTP server is for trusted fixtures. Binding outside loopback
requires both `--part-allow-http` and `--part-token-file` (at least 32 characters).
Clients must explicitly opt into unencrypted cross-host fixture traffic with
`--part-allow-http`; production transport requires an authenticated HTTPS endpoint.
Keep tokens in private files and supply the same file to sender and receiver.

A retained canonical `v2part.Manifest` can supply the file inventory directly:

```sh
storectl sync --parts --portable-manifest /owned/retained/manifest.json \
  --snapshot-dir /owned/new-hardlink-snapshot
```

Its immutable data files must be named `<descriptor-SHA256>.sst` beside the
manifest and retained until snapshot linking completes. The adapter validates
canonical descriptors and uses their size/checksum without decoding names.
The manifest itself is pinned and copied as another checksum-addressed object,
preserving original logical scopes, policies and frontier assertions. Subsequent
transfers use the existing `--snapshot-dir` / `--part-from` interface and resume
by whole-file checksums. This stages portable files; external authority files,
retention leases, authenticated live installation and complete coverage remain
the retained snapshot owner's responsibility.

For qualification, time snapshot creation separately from transfer: snapshot
creation reads and hashes every retained file before publishing hard links.
The receiver's JSON `Bytes` counts newly downloaded parts, `Skipped` counts
locally revalidated parts, and `GBps` is decimal GB/s over the entire receive
operation, including checksum verification, file syncs and manifest publication.
A zero-payload resume still reads completed target files to validate their hashes.

Measure loopback before cross-host transfer using the same retained inventory.
Record the stream count, elapsed time, process CPU, physical disk and NIC byte
deltas, cache state and concurrent workload for each run. Loopback throughput
cannot establish physical NIC capacity. Evict only owned fixture files when
qualifying cold reads; never clear the host's shared page cache. For an abrupt
resume check, record completed IDs while a different part is in flight, SIGKILL
only the fixture receiver, then repeat its exact command and target directory.
The resumed result must skip every recorded verified ID; unfinished files may
restart from their beginning. Repeat once more to confirm zero payload.

### Run a standalone full-history READY proof

Use a fresh state directory after the campaign fills. The READY block supplies
the complete donor and ownership scope, closed period and gap windows, and
read-back endpoint. The primary journal records the exhaustive comparison,
repairs and re-verification of residuals before the final policy and parity
checks.

```sh
storectl sync --to http://target.example:4242 --source http://donor.example:4242 \
  --state ./full-history-proof --ready --ready-proof-only --ready-block ./readiness.json
```

Include all donors and any required ring or selected names in the block. The
target URL must match the block. Include all known gaps, enclose them in the
period and close the ledger before launching. Resume with
`storectl sync --resume ./full-history-proof`. Read the verdict from that
directory's `ready.json`.

### Widen final readiness without changing a saved copy

A legacy copy may have selected one donor or only restart windows. Attach an
independent block definition to the same command:

```sh
storectl sync --resume ./existing-copy --ready-block ./complete-readiness.json
```

`complete-readiness.json` uses the block schema (`target`, `donors`, `peers`,
`ring` or `names` if ownership requires them, `period`, `gaps`,
`gap_ledger_complete`, `carbonapi_url`); `state` is optional and ignored here.
Its target must match the saved copy. List every required donor and peer and
all closed gap windows. Omitted names/ring fields mean the entire source union,
not the original copy's restricted cohort: provide the authoritative target
ownership ring when only part of that union belongs on the receiver.

The copy keeps its original journal identity. After all gap receipts and the
complete-ledger attestation are present, READY resumes that copy and runs
exhaustive retained-history and period/gap verification with
sample-every=1, including short retentions, in `ready-proof-<scope hash>/`.
Changing the descriptor or ownership inputs creates a new proof journal;
unchanged scope resumes the same proof. The descriptor is saved with the copy,
its exact bytes are retained in the proof directory, and `ready-proof.json`
points to that proof. Accepted quarantine/policy exclusions remain in the
original ledger and are never counted as repaired. READY/READY_EXCEPT still
requires policy checks, donor/peer parity, read-back and a true complete-gap
attestation. The tool does not infer closure of unknown input gaps.

Closed gaps can be filled while the READY block still contains open gaps:

```sh
storectl sync --resume ./existing-copy --ready-block ./readiness.json \
  --gapfill-window outage-a --gapfill-window outage-b
```

`--gapfill-window` selects gap IDs, without changing the saved copy scope. Omit
it to fill every closed gap without a receipt. Open gaps are never assigned an
estimated end. Each completed window has its own receipt under
`gapfill-window-*/receipt-*.json`, recording the target, all donors and peers,
processed names, source-name fill transfers, measured point additions and retention
samples. Point additions remain explicitly unknown if an interrupted measurement
cannot establish the original baseline. Identical bounds share the fill work.

The gap phase shares one durable discovery snapshot across windows. It never
runs the original copy or full-history proof while gaps are open, the ledger is
incomplete, or any window lacks a receipt. After interruption, completed windows
are skipped; `filled.json` also preserves a finished native fill while
`samples.json` resumes its bounded retention samples. Receipts are bound to the
source list and ownership/name inputs, independently of other ledger entries.

The command finishes `NOT_READY` and lists every open gap and pending receipt.
READY still requires all windows closed with receipts, an explicitly complete
ledger, and the independent all-donor proof and read-back. That final proof also
covers names created after the gap inventory snapshot. Keep the existing state
directory and provide the updated `--ready-block` when end evidence arrives.

### Retire verification bookkeeping

Successful `storectl sync` terminal closeout now releases window mutation-proof
scopes on the target and every donor, including independent READY/recovery
holders. The default is on; `--no-release-proofs` retains scopes for overlapping
verification jobs or older servers. Copy completion, intermediate rounds and
process exit do not release scopes. A failed comparison retains them. A terminal
`READY_EXCEPT` keeps its exclusions and verdict.

`STATE/proof-closeout.json` durably records terminal closeout and cleanup cursors.
If cleanup fails, keep the state/catalogues and run `storectl sync --resume STATE`
to finish the pending cleanup. This invocation completes that historical closeout
without publishing a new attestation. Later normal passes still validate their
saved frontier and recompare changed names. Pages with durable acknowledgements
are skipped; requests with lost replies can be retried idempotently. State is
retained until an operator removes it after successful cleanup.

For a host whose old sync state has already been removed:

```sh
# Prints the exact POST URL and empty request body; makes no network request.
storectl proof-reset --host http://host-a:4242

# Explicitly apply on this one host, without restarting it.
storectl proof-reset --host http://host-a:4242 --jwt-secret ./jwt-secret --apply
# Or use an existing root/update JWT from BUCKYD_TOKEN (custom --token-env allowed).
storectl proof-reset --host http://host-a:4242 --apply
```

`proof-reset` also accepts `--config FILE` for the usual signing-secret lookup and
`--timeout 10m`. Dry-run is the default and needs no credential file. Apply
requires an authenticated root/update token and returns a UTC completion receipt.
Coordinate active local and remote verification before resetting: scopes have no
owners, so release can conservatively invalidate other consumers' proof reuse.
Reset changes only proof history, not points, receipts or lineage. No rollback is
needed; the next verification registers fresh scopes. See
[window mutation proofs](../../doc/window-mutation-proofs.md#explicit-retirement)
for the per-name API, fencing protocol and counters.

## Whole-store clone

`storectl clone` copies a whole Pebble store as raw files into an empty
directory on another host, for fixtures and rehearsals. File numbers and
metric IDs stay as they are, so raw tables are valid there; merging into a
live store still uses the re-keyed native transfer.

```
target$ storectl clone recv -listen :18431 -dir /data/clone/v1
source$ sudo nice -n 10 storectl clone send -source /var/lib/carbon/store/shared \
          -staging /var/lib/carbon/clone-staging -to target:18431 -streams 16 \
          -cache-metrics http://localhost:7007/metrics
target$ storectl clone verify -dir /data/clone/v1
```

- `send` never writes the store directory and needs no daemon change. It
  hard-links every table into a new staging directory on the same
  filesystem, copies the current manifest up to its last complete record,
  and links any table that manifest names but the first pass missed. When a
  named table was compacted away meanwhile, it copies a newer manifest and
  repeats. WAL files are skipped: the clone is the last flushed state.
- It streams only the live tables plus the small metadata files over N TCP
  connections with a SHA-256 per file, and removes the staging directory on
  exit, error or SIGTERM. It pauses while the source cache is at or above
  `-pause-at` of its limit or its overflow-drop counter rises, resumes below
  `-resume-at`, and aborts below `-abort-free` free space on the staging
  filesystem, because the links keep compacted tables alive.
- `recv` refuses to overwrite files, checks size and SHA-256 per file, syncs
  each file and the directory, and writes `CLONE-FILES.json` once the
  sender's list matches what arrived.
- `verify` opens the clone read-only, checks that every live table exists at
  its recorded size, and validates every block checksum in parallel.
- `send -raw DIR` streams a plain directory as it is (network probes).
- A store with an incremental-migration binding keeps its recorded source
  path; rewrite that line to the clone's own empty original directory before
  starting a daemon on it.

### Re-resolving terminal window selections

A window selection with missing metadata or a pending native snapshot is unknown
coverage. Normal native pins omit a name while cached writes or a revision change
make that pin incomplete. The expiration evidence field `Pending` also describes
live activity; it is not an asynchronous digest job ID. `sum-v1` runs synchronously
and returns all native archives. There is no snapshot job queue or job lifetime
in this protocol.

For saved unresolved names, sync flushes the source and retries fresh selection.
If selection is still unknown, it reads bounded `sum-v1` digests for every selected
window. Committed positive counts select the name for the existing native window
copy, which preserves finite target values. Zero counts resolve a source only
with known, non-pending evidence before and after the read. A name counts as
`expected_absent_source_window` only if every donor proves every selected window
empty. The journal's `window_evidence` preserves the donor, name, window, archive
digests and both live evidence responses. This scoped absence is distinct from
whole-history absence and target expiration.

Transient flush/evidence failures retain the dirty set for retry. A frontier with
no progress for 30 minutes fails with named residuals; cancellation preserves it. Pending peer donors receive the same targeted read-export flush, including peers without an original skipped selection row.
Copy rejection still fails immediately. Previously resolved selections and
completed copy receipts are reused.

A normal resume preserves terminal selection failures. To request fresh evidence
for those selections, explicitly run:

```sh
storectl sync --resume /path/to/state --retry-window-selections --streams 32 --rate 0
```

This operational flag is not saved and does not change the data scope. It allows
only original unresolved selection membership to be re-resolved; it does not
waive copy failures or edit/delete the original terminal rows. Once their names
have durable resolutions, those terminal rows no longer block a normal resume.

### Rechecking window quarantine

For a windows-only job, an explicit resume can retry verification quarantines:

```sh
storectl sync --resume /path/to/state --retry-quarantine --retry-window-selections --streams 32 --rate 0
```

`--retry-quarantine` defaults off and is never saved in the configuration. It
requires copying and verification. It accepts only entries from the `verify`
phase with reason `schema_step_mismatch`, `round_limit`, or
`native window copy unconverged: window boundary: incomplete source boundary bucket`.
Policy exclusions and other quarantine reasons remain excluded.

Each explicit retry creates `quarantine-retry-*/` with the exact original entries
in `original-quarantine.json`, the selected names, a fresh sync journal, and a
`resolved.json` closeout. It compares and repairs only those names over the
original windows, with the original donors in priority order. Root quarantine
entries remain in force until fresh verification succeeds for each name.
Cancellation and unresolved names retain their original exclusions and evidence;
retrying again creates a new observation. Successful names are removed from the
active quarantine, with their prior entries and proof retained in the child.
The remaining root job must still pass its normal completion gates.

Window verification compares donors at the target's serving step. When another
donor matches that step, a coarser donor is skipped for that name and window;
`donor_steps` in the verification journal records its source, both steps, and
`coarser_donor_skipped`. Coarse data never certifies missing fine points. Without
a matching donor the step mismatch still fails. Finite target values keep their
original bits, including conflicts with donor values.

Historical boundary exports end at the donor pin's snapshot, rounded down to the
archive step. An expired pin gets one private refresh. HTTP failures report the
donor, metric, status and at most 4096 response-body bytes. This fixes exports
that previously extended past a committed snapshot; it does not waive an
`incomplete source boundary bucket`. A missing target bucket still requires its
source point and a later closed coarse bucket, even for the client's own metrics
or a sparse daily archive.
## Inspect native placement

`storectl placement derive` renders a portable revision-one map from explicit
legacy slots, replica domains and namespace prefixes. For example, save this
bootstrap spec as `bootstrap.json`.

```json
{
  "domain": "example",
  "operation": "bootstrap",
  "span": 1024,
  "namespaces": [{"id": "metrics", "prefix": ""}, {"id": "team-a", "prefix": "team-a/"}],
  "replicas": [{
    "id": "site-a",
    "slots": ["store-a", "store-b", "store-a"],
    "producers": [{"producer": "relay-a/inc-1", "stream": "lane-0"}]
  }],
  "stores": [
    {"id": "store-a", "write": "a.example:2003", "read": "a.example:8080", "copy": "a.example:8081"},
    {"id": "store-b", "write": "b.example:2003", "read": "b.example:8080", "copy": "b.example:8081"}
  ]
}
```

```sh
storectl placement derive --spec bootstrap.json > placement.json
digest=$(storectl placement derive --spec bootstrap.json --digest-only)
storectl placement inspect --map placement.json --expect-digest "$digest" \
  --namespace metrics --replica site-a --name metric.path --expect-epoch 1
storectl inventory placement --map placement.json --expect-digest "$digest" \
  --namespace metrics --replica site-a --store store-a --native-root ./packed-store
storectl inventory placement --map placement.json --expect-digest "$digest" \
  --namespace team-a --replica site-a --store store-a --prom-root ./import --tenant team-a
```

Inspect uses a literal post-rewrite name and emits the map revision and digest,
group, vshard, writer, readers, copy sources and write epoch. Supply
`--authority ./placement-authority.json --store store-a` to validate the
persisted authority file against that selection. A stale map or epoch, a name
outside the requested namespace, or a malformed authority exits with a
diagnostic before emitting JSON. An accepted closed epoch may be pending a
completed fence.

Inventory lists distinct names present in the selected store and namespace in
byte order. It reports map-derived write, read and copy-source authority for
the requested incarnation. The Graphite variant reads an offline packed
catalog and counts excluded names without printing them. The Prometheus
variant selects distinct `__name__` values in the explicit tenant across
committed imported blocks. Its routing key is the percent-escaped tenant
(Go `url.PathEscape`), a slash, then the exact metric name. Configure the
namespace for that tenant with the corresponding slash-terminated prefix.
These are metric names and map assignments. Physical coverage and authority
receipts are checked separately. `storectl placement inventory` accepts the
same flags. Inputs are opened read-only and reports are written to stdout.

See the [placement v1 contract](../../internal/v2placement/README.md) for
the frozen selectors, digest and authority receipts.

## Stage verified native parts at the destination

Use a completed `storectl sync --parts copy` repository and an existing
writable packed native owner. Get the snapshot SHA-256 from the copy result
and the map SHA-256 from the current placement revision. Bind the destination
store incarnation to that local owner before staging. The owner must be
offline while the command holds its native lock.

```sh
digest=$(storectl placement derive --spec bootstrap.json --digest-only)
storectl move bind --root ./destination --map ./placement.json \
  --expect-digest "$digest" --destination store-b
storectl move stage --root ./destination --copy ./verified-copy \
  --id move-001 --map ./placement.json --expect-digest "$digest" \
  --destination store-b --replica site-a --namespace graphite \
  --expect-snapshot "$snapshot_sha256" --expect-epoch 1
```

Staging checks both copy receipts, every native file, and every logical key
against the map, including its write epoch. Supply `--expect-epoch` to require
one epoch for all keys. For a copy spanning groups at distinct epochs, omit
that flag to check each key against its own map entry. Use the same namespace
and replica that the copy receipt used. For a Prometheus block the namespace
is the tenant. Prometheus series references are scoped to their immutable
parts. The intent records destination IDs for the tenant's logical metric
names.

The command records the donor and destination bindings under
`moves/staged-<id>/intent.json` alongside the verified files and receipts.
It retains a compatible existing ID for a shared name and reserves an ID for
each new name. The active catalog, placement map and read inventory stay at
the same generation. Until an explicit adoption, readers cannot see the
staged payload.

After interruption, repeat the same command with the same ID and receipts.
The command reuses verified files under `moves/pending-<id>/`. After
publication it verifies the saved intent and files and returns
`"installed":false`. A changed receipt, destination, map or catalog for
the same operation is an error. Rebinding and ownership changes require a
separate operation.

To clean up an abandoned operation before adoption, run
`storectl move discard --root ./destination --id move-001`. Discard is
idempotent and removes the private payload and its ID reservations.

## Adopt and verify a staged move

Supply the staged intent's SHA-256, its predecessor map and digest, a
successor map, and one matching fence and coverage receipt per moved
group/replica. Each moved replica advances one epoch and names the staged
destination as writer. Keep the existing read and copy locations through
adoption. Stop the destination owner before opening it for administration.

```sh
storectl move apply --root ./destination --id move-001 \
  --map ./placement.json --expect-digest "$digest" \
  --namespace graphite --replica site-a \
  --expect-intent "$intent_sha256" --next-map ./successor.json \
  --activations ./activations.json
storectl move verify --root ./destination --id move-001 \
  --map ./placement.json --expect-digest "$digest" \
  --namespace graphite --replica site-a \
  --expect-intent "$intent_sha256" --next-map ./successor.json \
  --activations ./activations.json
```

For the first Prometheus adoption, pass `--prom-root` to apply when the
destination already has an immutable local import inventory. Later moves
inherit the committed inventory. A repeated block ULID must have the
same committed manifest. The same block appears only once in the new
inventory. For distinct blocks the historical reader emits one sample per
label set and timestamp. Higher float values win. Mixed kinds follow the
reader's sample-type order. Histograms of equal kind compare count, then
sum. A tie, including an unordered float comparison with NaN, keeps the
earlier sample in the reader's chunk order.

In Graphite, each input first resolves its own archive using native read
precedence. At the same timestamp the destination value wins. The donor
fills empty timestamps, subject to normal archive ring slot reuse, where
the latest timestamp owns a slot. Shared metrics must have compatible
policies. Each tier is resolved independently.

The transaction prepares all files before atomically selecting
`moves/current`, which contains both the placement document and read roots.
`storectl native serve-readonly --root ./destination` selects the committed
Graphite generation on open. The Prometheus read-only backend can open
`./destination/moves/current/prom` after the first Prometheus adoption.
Existing processes keep their opened generation. Restart a serving process
to select the current generation. Retry the same apply after interruption.
It resumes preparation or reports `"installed":false` if already published.
Verify checks the staged evidence and committed file digests. Source
retirement is a separate operation.

## Retire a relocated source

Retirement requires the original adoption proof and the donor store
incarnation from its fence receipts. The operation covers a complete offline
Graphite catalog or one immutable local Prometheus block. Prepare rechecks the
current adoption, the donor fence and the copied inventory. Commit atomically
detaches the archive. Purge unlinks the pinned files after existing readers
close, and reports `"deferred":true` while a reader still holds the archive.

Repeat this command with `--phase commit` and then `--phase purge`, keeping
the same proof and source arguments. Use progress to inspect the donor journal.

```sh
storectl move retire --root ./destination --id move-001 \
  --map ./placement.json --expect-digest "$digest" \
  --namespace graphite --replica site-a \
  --expect-intent "$intent_sha256" --next-map ./successor.json \
  --activations ./activations.json --source-root ./donor --source store-a \
  --phase prepare
storectl move progress --source-root ./donor --id move-001
```

A Graphite donor can run `storectl native serve-readonly --retirable`.
Requests admitted before detach finish using the pinned catalog. New requests
receive the ordinary missing-metric response. Stop the listener to release
its catalog lease. Local Prometheus readers keep the block open for their
lifetime. Readers opened after detach omit that block.

While all files remain intact, use `--phase rollback --rollback-map
./handback.json --handback ./handback-activations.json` with the original
retirement arguments. Supply a successor map and receipts that fence the
destination and return the same durable coverage to the donor at the next
epoch. A destination that has accepted additional writes needs a verified
move back with that coverage. After rollback, use `storectl move placement
--root ./destination` to read the effective map for routing and future moves.
Repeat the same phase with the same arguments after interruption.
