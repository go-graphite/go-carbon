# Shared-store operations

Use [storectl](../../tool/storectl/README.md) for supported local inventories,
maintenance and resumable synchronization. Fleet dashboards and host collectors
belong to the deployment's monitoring and configuration management.

## Moving metrics with bucky2

`bucky2` (buckytools repo) is the bucky-style client for the embedded buckyd
API: `list`, `stat`, `du`, `locate`, `servers`, `delete`, `inconsistent`,
`rebalance`, `backfill` and `copy`. Its transfers use one endpoint:

`POST /v1/transfer/sync` with `{Source, Names, From, Until, MaxBytes, Recover}`
asks the target to compare `Names` with `Source` (`sum-v1` digests, as
`/v1/transfer/digest`) and pull only the names that differ, through the same
export and target-wins import as `/v1/transfer/pull`. The reply has one row
per name: `equal`, `copied`, `merged` or `absent_on_source`. `From`/`Until`
bound the comparison only; a differing name is merged whole.

`POST /v1/transfer/scan-digest` with `{Mode: "nsum-v2", Names, From, Until,
Buckets, Seed, Workers, BudgetMs, Lane2}` is the bulk verify read: up to
65,536 sorted names (optionally gzip) in one request, answered as NDJSON with
one additive, name-bound sum per bucket (`NameHash(Seed, name) % Buckets`) or
per name (`Buckets: 0`), then a trailer `{End, Names, Absent, Next,
Truncated}`. Sums add up across names, donors and `Next` continuations, so a
target bucket equals the sum of its donors' buckets when together they hold
the same points. Like the per-name window digest, finite points count by
`From <= timestamp < Until` in the serving archive, at every archive step.
A slot starting before `From` is excluded; one starting inside the window
and spanning `Until` is included. A frozen horizon fixes the window bounds,
not the slot contents: later writes rolling into that edge slot can dirty a
bucket, which must drill down to per-name verification. Use mutation fences
when reusing comparisons; do not round away an unaligned edge.

`nsum-v2` binds each point to the serving archive step so a schema difference
cannot pass solely because finite values coincide. The step does not change the
bucket index. Existing clients can still request `nsum-v1`. Each request takes
one transfer slot. `/v1/transfer/status` lists the supported `ScanDigest` modes.

Only a `copied` row carries the source's `TransferVersion`, for a fenced
`/v1/transfer/delete`: the name was absent on the target and its keys were
copied verbatim, so the target durably holds every stored point of that
version (the import commits with a synced WAL). `equal` and `merged` rows
carry none. A digest ends at the daemon's clock while the store accepts
future-dated points, and a merge can drop a source point into an occupied
slot, so neither proves full coverage.

The deletion version states one fact: at one instant the target durably held
every stored point of that source version. The target checks this after its
WAL sync: a copy written between publication and that sync is reported
`copied` without a version, and stays on the source. Writes that reach the target copy
afterwards, before or after the source is deleted, are the metric's ordinary
history. Applied to the same keys they change it exactly as they would have on
the source, including overwriting an archive slot that held a future-dated
point. `VerifyTransfer` gives `storectl` the same contract, so the target
holds no lock across the source delete.

`Recover: true` lets an interrupted run finish. A copy whose reply was lost,
or that committed before a later name failed its batch, compares `equal` on
the next request. With `Recover` the target re-exports those names and checks
the import receipt: a name it holds as a verbatim copy of the unchanged source
export, and that was not written on the target since the copy, is reported
`copied` again, with its version. Recovery checks that the copy exists at the
same revision before and after the WAL sync, since an interrupted import can
leave its copies visible before they are durable. A target write after the copy
ends recoverability: it can displace a copied
point from its archive slot, so the metric stays on the source. Recovery costs
the export bytes of every equal name, so only callers that delete sources
should set it. `/v1/transfer/status` reports `SyncRecover: true` on daemons
that accept the field.

Archive capacity is part of the equality check; a retention mismatch reaches
the import and is rejected with 409. A source digest reply larger than
`max_body_bytes` returns 413 so the caller can split its batch. Refusals that
no smaller batch can pass carry the `X-Buckyd-Store-Fence` header: the
whole-store copy fence (423 on this endpoint, 409 elsewhere) and a source
whose store format the target cannot accept (409, with the source's
diagnostic in the message).

A sync whose source is the target itself under another name (a hostname alias)
is refused with 421: the target sends its per-process identity in
`X-Buckyd-Sync-Origin` and a daemon that sees its own identity rejects the
request, so a store is never compared with itself and reported equal. Authorization, trusted
sources, transfer slots and storage-pressure 429s are those of `pull`.
`/v1/transfer/status` reports `Sync: true` on daemons that have it.

## Dashboard

Import [operations-dashboard.json](operations-dashboard.json) into Grafana using
its dashboard import UI. Select a Prometheus datasource, the go-carbon scrape job,
the target label (default `instance`), and the targets to compare. The datasource
is a variable; the file has no fixed datasource or dashboard identity. Target-label
names must be valid Prometheus label identifiers. A relabeled installation can use
`host`, for example. All panels follow that label, including the phase CPU legend.
Avoid selecting jobs whose target identifiers refer to unrelated services.

The dashboard includes process/HTTP health, incremental migration and reclaim,
persister stage cost, Go GC/heap and metadata-cache memory, continuous input-log
coverage and stage costs, Pebble compaction/ingestion I/O, sampled phase CPU,
heartbeat failures, and receiver/read restart gaps. Values have explicit units;
missing samples remain gaps. Hover descriptions explain counter scope and
measurement limits.

Feature prerequisites are U04 (phase CPU), U05 (restart/heartbeat), U08 (I/O),
U10/U11/U12 (migration and reclaim), U15/U16 (cache accounting) and U21 (input log),
with U29 required for the complete persister stage instrumentation. These are
feature-slice identifiers from the submission stack, not release or GitHub PR
numbers. Earlier builds can use the available panels, with missing capabilities
left visibly empty. Scraping must be enabled. Phase sampling and heartbeat/input
logging must be configured before their optional panels have data.

Process CPU per point includes read traffic, GC, migration and compaction. The
stage series measure worker elapsed time and may exceed process CPU. The dashboard
uses Pebble point/update counters for those panels; adjust the dashboard queries
when comparing with an original-file backend.
During mixed-backend/mirror conversion, stage time is not exclusively attributable
to one backend. Compare completed stores and equivalent traffic windows. Never
average histogram bucket quantiles to claim a fleet p99.

This is an importable static artifact; no dashboard publishing script or live
Grafana write is needed. Offline checks verify panel IDs, layout and variable
references. Live query and visual rendering checks still belong to the importing
operator because no monitoring endpoint is assumed.

## Restart warming and maintenance

With metadata prewarm and a positive metadata cache enabled, history relayout,
cold-pack, expiration, compact-once, catalog membership and invalid-name purge
wait for warming to finish and restart CPU pacing to end. Warming ends after the
checkpoint load/validation or its fallback scan finishes or gives up. Pacing
normally lasts at least 30 minutes and can extend while restart backlog drains.
Maintenance waits at most 35 minutes from store startup; this fixed safety bound
survives SIGHUP and needs no new configuration. Expiration still waits separately
for pending-point restoration. WAL writes, flushes, ordinary Pebble compaction
and foreground operations continue throughout.

Look for `store maintenance waiting for restart warm-up` and
`store maintenance starting`, with the maintenance name, wait duration and release
reason. `store maintenance restart wait expired` is WARN and means the maximum
wait released maintenance despite unfinished warming or pacing. Shutdown cancels
pending workers. SIGHUP can update/disable cold-pack or expiration policy without
starting it through the current startup gate or resetting the deadline.

A valid checkpoint reports `metadata cache checkpoint loaded` at INFO. Every
invalid or failed enabled load reports `metadata cache checkpoint load failed`
at WARN, including entries, validated/fenced counts, bytes, runtime, timeout flag
and any error. Disabled checkpointing makes no load attempt. An unavailable
checkpoint on a first start counts as invalid, as does a rejected clean fence.
Failed accelerators remain safe: missing metadata uses the durable store.

| Prometheus metric | Meaning |
| --- | --- |
| `restart_cpu_checkpoint_load_failures_total` | Enabled load attempts ending invalid or with an error, including unavailable files, corruption and deadlines; final legacy validation is included. |
| `restart_cpu_checkpoint_load_timeouts_total` | Subset of failures ending with a deadline error. |
| `restart_cpu_granted_cores{consumer="checkpoint_load"}` | Bounded duty share reserved for active checkpoint workers, including under process CPU debt; this is admission, not attributed CPU use. |
| `restart_cpu_grants_total{consumer="checkpoint_load"}` | Number of admitted checkpoint work windows. |

The failure counters belong to the process's shared restart budget and survive
persister reloads. Alert on a nonzero timeout counter or increases in failures;
allow for a missing checkpoint on first start. A nonzero checkpoint grant does
not guarantee completion before the ten-minute load deadline under slow I/O.
Workers duty-pace at most half the allowance (one eighth during a material
writeout shortfall near the CPU allowance), retaining progress when mandatory
CPU or maintenance released by the safety bound runs concurrently. See
[restart CPU allowance](../restart-cpu.md) for admission and history details.

## Reclaim, free space and discard

After migration, distinguish logical ownership, original-file reclamation,
empty-directory pruning, filesystem free space and SSD discard. They are separate
steps with different evidence:

1. Inspect the daemon's complete migration receipt through its authenticated
   administrative API. Require shared phase, no active conversion, no skipped
   originals and no error before source-tree pruning.
2. Follow reclaim queue/completion counters and record free bytes and used inodes
   for the source mount. Use U28's `storectl maintain prune-empty-dirs` with its own readiness,
   lock, exclusion and no-follow safeguards. Complete read-only inventories before
   and after can confirm remaining originals/empty directories; truncated samples
   cannot prove completion.
3. Check compaction debt, L0 pressure and write stalls. File deletion frees
   filesystem blocks; Pebble key deletion can retain space until compaction.
   Do not remove live SST, WAL, lock, checkpoint or archive files by hand.
4. On SSD storage, inspect discard support through every filesystem, device-mapper
   and RAID layer. A filesystem reporting free space does not prove the SSD has
   received discard for it. Run trim only after checking support and headroom.

## fstrim guidance

On Linux, inspect the selected mount and device topology locally:

```sh
findmnt --target /var/lib/carbon
lsblk --discard
systemctl status fstrim.timer
```

Choose your actual data mount rather than assuming it shares a device with `/`.
Record write/read latency, compaction throughput/debt, stalls and device utilization
before trimming. Test one host from one failure domain first, and watch its peers'
traffic/latency. Preserve enough serving replicas while conversion or maintenance
changes read availability. For an immediate local run on a supported filesystem:

```sh
sudo fstrim --verbose --minimum 524288 /var/lib/carbon
```

This example requests a minimum contiguous discard range of 512 KiB. Kernel,
filesystem and device support determine the actual behavior. Trim can contend
with foreground I/O; avoid overlapping trims on replicas or already saturated
storage. Use a detached local service for long operations if your terminal is
unreliable, and inspect its exit status and journal before advancing to another
host. Do not launch a fleet-wide trim from a guessed host list.

Prefer the distribution's `fstrim.timer` when it meets your mount/scheduling needs.
If a mount-specific schedule is needed, install neutral, administrator-owned
units through your configuration management. For example:

```ini
# go-carbon-fstrim.service
[Unit]
Description=Discard unused blocks on the go-carbon data mount
RequiresMountsFor=/var/lib/carbon

[Service]
Type=oneshot
ExecStart=/usr/sbin/fstrim --verbose --minimum 524288 /var/lib/carbon
```

```ini
# go-carbon-fstrim.timer
[Unit]
Description=Periodic discard for the go-carbon data mount

[Timer]
OnCalendar=weekly
RandomizedDelaySec=6h
Persistent=true
Unit=go-carbon-fstrim.service

[Install]
WantedBy=timers.target
```

Verify the local `fstrim` executable path before installation. Select a frequency
from workload/device measurements; a sample weekly schedule is not a recommendation
for every SSD. Do not also enable a second overlapping schedule for the same mount.
Randomization reduces coincidence; it does not enforce replica coordination, so
schedule related replicas in explicit separate maintenance windows. Afterward,
compare the same I/O/latency counters and SMART write/error measurements. A trim's
reported byte count may include already-discarded ranges and is not a direct
measurement of recovered capacity or NAND wear reduction.

## Metric expiration

`store-expiration-delete-workers` defaults to 8. A scan feeds bounded batches of
up to 512 candidates to these workers. The delete rate is shared by every worker;
the successful-delete cap includes in-flight reservations, with slots returned
for conflicts and pending cache writes. Raising workers alone does not raise the
configured rate or per-sweep cap.

Each worker checks pressure after pacing and queueing. L0, debt or a write stall
pauses further deletes for the rest of that sweep; already started batches may
finish. Pending points are checked again before a batch enters the store, and
metadata identity/generation/revision are validated under writer stripes. New
arrivals after that check stay queued for persistence and recreate the metric if
deletion wins. Shutdown and reload join every worker before closing the store.

Expiration uses atomic NoSync WAL batches. Catalog, revision, data tombstones and
sidecar inventory recover together. A crash may lose an expiration; the next sweep
retries it. A later durable write also syncs preceding deletes, and each sweep
starts an asynchronous flush after joining its deletions, including partial or
cancelled sweeps. Administrative single-metric deletes retain their sync policy.

Expiration enumerates existing data keys and uses point tombstones, including
older chunk/continuation generations and the current generation's time buckets.
It emits no range tombstones: those repeatedly rebuild Pebble's shared memtable
fragment cache and block unrelated renders. Info metadata reads use a consistent
read view rather than waiting for the delete workers' mutation stripes.

Expiration does not invalidate render caches. A cached reply may include an expired
name for up to the normal 60-second query-cache TTL, or until the cache is cleared,
as with ordinary ingestion. This keeps unrelated cached reads warm without extra
work on cache hits. The catalog change journal and index refresher still remove
expired names from discovery. Administrative mutations retain their base cache
invalidation behavior.

Local scale probes use `TestPrepareExpirationScaleStore` in bounded one-million
name increments. Set `EXPIRATION_SCALE_DIR` and `EXPIRATION_SCALE_ADD`; preparation
compacts the exact-format fixture. Run destructive benchmarks on independent
copies with `-benchtime=1x`: `BenchmarkExpirationScaleDelete` accepts
`EXPIRATION_SCALE_BATCH`, `EXPIRATION_SCALE_WORKERS`, `EXPIRATION_SCALE_DELETES`
and `EXPIRATION_SCALE_SYNC=1`. `BenchmarkExpirationScaleSweep` measures the full
scan and deletion path. Both report CPU per delete and settled compaction bytes;
compaction settling is outside the deletion timer.

`BenchmarkExpirationReadLatency` in carbonserver runs exact/wildcard HTTP render,
find and info handlers at 600 requests/s against a disposable fixture copy named
by `EXPIRATION_READ_DIR`. Most renders hit the query cache; cold requests retain a
constant time range. It reports off/on/recovery latency percentiles and deletion
throughput, with eight workers, 512-candidate batches and the 30-second discovery
refresh. Deletion stops after 45 seconds or `EXPIRATION_READ_DELETES` successes.
Use `-run '^$' -bench '^BenchmarkExpirationReadLatency$' -benchtime=1x` and optional
`-mutexprofile`, `-blockprofile` and `-cpuprofile` to inspect contention.
