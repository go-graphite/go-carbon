# Online orphan sweep safety

The authority is the running Store, never a second Pebble open. `onlineLive`
takes `Store.mu`, creates a Pebble snapshot, reads `z/sequence` and the
in-process unpublished import reservation floor, then releases the allocator mutex.
The fence is exclusive and no higher than that watermark minus the requested
margin. All references are decoded from that one immutable snapshot. The
snapshot closes before a deletion or compaction starts.

The live set is deliberately conservative. An ID which is live at snapshot time
stays protected for the entire sweep, even if its name is deleted meanwhile.
IDs at/above the fence are always excluded. For an ID below the fence absent
from the live set, every possible publication path is accounted for:

| Publisher / lifecycle | Why it cannot publish an unprotected old ID |
| --- | --- |
| `Create`, `createReplacement` (`store.go`, `admin.go`) | Hold `mu`; publish sequence and catalog in one batch; use previous sequence + 1, check overflow. Deleting a name never decrements the sequence. Snapshot replacement of a present name retains its already-live ID; replacement of an absent name ignores the incoming ID and allocates a fresh one. |
| `reserveFileMetricID`, `reserveFileMetricIDs` (`file_migration.go`, `file_ingest.go`) | Under `mu`, advance the sequence and call `protectUnpublishedIDs` before returning. The sweep retains every ID from the process's earliest such reservation to the fence. This covers the ingester's unconsumed block and all unpublished individual file stages and `ImportTransfer` reservations, regardless of reservation age. |
| `ImportTransfer` / file ownership publication | Fresh imports use the protected reservation path. An in-place operation preserves the current catalog ID and validates name/version under its mutation stripe/publication reservation. A removed or replaced catalog causes conflict, rather than resurrecting an absent old ID. |
| `reserveNativeIDs`, `reserveNativeCombineIDs` | Under `mu`, protect the in-process reservation floor and publish sequence and durable intent together with `ApplyNoSyncWait` before releasing the allocator lock. This floor also covers prepared combine batches: their reservations may be interleaved with other allocations, so FirstID + ReservedIDs alone is insufficient. A later reservation is above the fence. After restart old unpublished preparation is rebuilt under fresh IDs; durable raw inputs stay inside the initial contiguous intent reservation. Intent/piece references persist until publication or abandonment. |
| Native/combine publication and resume | Snapshot includes native receipts' mapping targets, combine intent reservations/mappings/origins, and each piece's new and old IDs. Publication preserves these references until catalogs/receipts take ownership. Resuming a durable piece cannot introduce an unprotected ID. New combine reservations always increase the sequence. |
| Rename / name movement | There is no separate API that installs an arbitrary historical ID under another name. Snapshot/transfer imports allocate a new local ID or update the current name's validated ID. New names created while sweeping are above the fence or covered by an earlier reservation. |
| Delete, expiration, abandon, retire | Remove catalogs/data/references, never lower the allocator sequence or make an ID available again. Staged transfer deletes and pending file cleanup IDs are also protected. Combine retirement retains the piece until old-generation retirement is complete. A concurrent delete can only leave extra protected data for a later sweep. |

On daemon restart all in-memory stages are gone; durable native/combine work
remains protected by the rebuilt reference snapshot. The original job's fence
and cursor are retained. The deletion, next cursor and pending span are one
synced WAL transaction. The next step flushes the pending tombstone before
advancing, including when replaying an older version's pending-compaction
checkpoint. A failed commit retains the last synced cursor. Flush waits are
cancelable and keep the pending span; in-process retries reuse the existing
flush channel. Recovery may safely repeat a flush. Read-cache invalidation
still follows every committed range deletion.

## Reclamation without repeated manual compaction

Each apply step writes one range tombstone. The default ID bound covers the
entire supported fence (2^33 IDs), and the default estimated-byte bound is 1TiB.
An orphan run ends before the next protected ID; widening a tombstone never
crosses a live reference. Explicit smaller bounds remain supported. An existing
job retains its saved bounds: use set-rate/resume to widen them.

There is no manual `Compact` in this path. In Pebble v1.1.5, `DB.Compact`
(`vendor/github.com/cockroachdb/pebble/db.go:1765`) flushes overlapping memtables,
then submits and waits for manual compaction at each populated level.
`pickManualCompaction` (`compaction_picker.go:1857`) selects whole overlapping
files and expands its inputs; conflicting background work makes it retry.
Repeating that for small adjacent spans rewrites retained neighbors repeatedly.
The estimated range size is not the size of the overlapping SST inputs.

Instead, a subsequent cooperative step flushes the pending range. Pebble's
`loadTableRangeDelStats` (`table_stats.go:318`) produces deletion hints when a
flushed range tombstone completely covers older SSTs. The scheduler checks
these cheap delete-only compactions before manual and normal compactions
(`compaction.go:2343`). Sequence numbers and snapshot stripes must also permit
deletion (`checkDeleteCompactionHints`, `compaction.go:2586`). Our reference
snapshot is closed before deletion and therefore does not pin these files.
Other readers' snapshots may delay physical reclamation safely. No Pebble fork
or vendor change is introduced.

Files only partly covered by tombstones require normal background compaction.
The sweep deliberately does not submit an uncancelable full-space manual
rewrite at completion. `done` means the logical sweep and its flushes finished;
background compaction and obsolete-file removal may still run. Disk counters
are net store observations, including concurrent ingestion, not exact deletion
accounting. Scattered tiny orphan runs can return little space immediately;
large runs covering whole SSTs are the intended fast physical-reclaim case.

## Admission and operator controls

Active write stalls and the configured L0 sublevel threshold (default 12) pause
admission even at a zero byte rate. Compaction debt also pauses admission at
5% of the current disk footprint, bounded to 1..64GiB. Both deletion and pending
flush admission check pressure; ordinary background compaction can drain it.
The existing store-wide compaction and flush pacing still controls device I/O.

The optional estimated-byte rate remains an admission cap, not device bandwidth.
For positive rates, ranges also split to at most one second of estimated input
(one oversized ID remains the minimum unit). The cancelable pre-publication
wait therefore normally lasts at most one second, keeping set-rate responsive.
At zero rate, whole runs use only the explicit ID/byte bounds and pressure gates.
Each committed range is flushed before the next is admitted, bounding the
number of outstanding unflushed tombstones without a background sweep worker.

`SetOnlineReclaimRate` uses the step mutex and syncs only a patched copy of the
saved options. Its patch type exposes byte rate, ID/byte bounds and L0 threshold,
never reference selection, fence, cursor, pending span, watermark or apply mode.
HTTP resume/set-rate rejects immutable options even when explicitly zero/false.
An explicit zero rate survives restart without reverting to the start default.
New API jobs still default to 32MiB/s; the CLI checkpoints an explicit zero
before its first destructive step.

For an existing job with small saved bounds, for example:

```sh
storectl maintain reclaim-orphans -online -host http://127.0.0.1:4242 \
  -secret-file /path/to/secret -action resume -bytes-per-second 0 \
  -batch-ids 8589934592 -batch-bytes 1099511627776
```

This changes admission limits only; the original fence and mode remain immutable.
Cancel interrupts a rate/flush wait and retains the durable pending span. Pebble
owns already submitted flush/background I/O, which may finish after cancellation;
client loss does not launch further maintenance steps.

## Local qualification

The following runs an opt-in 2GiB disk fixture (automatically removed) and an
8192-tombstone live-read probe:

```sh
RECLAIM_FAST_MEASURE=1 go test ./internal/chunkstore \
  -run 'TestOnlineReclaim(FastMeasure|TombstoneReadMeasure)$' -v -count=1
```
The disk fixture asserts multiple populated LSM levels, retains live quarters
between orphan runs, counts delete-only input files through Pebble events, and
reports allocated SST blocks freed, compaction bytes per byte freed, wall time
per GiB, synced-Set/live-Get p99 and an exhaustive live-key oracle. It waits for
fixture obsolete files to disappear before starting its accounting. Latencies
measure the storage operations; the separate concurrent bit-identical render
oracle exercises the real continuation codec and HTTP maintenance driver.

A local qualification on 2026-12-02 (Go 1.26.6, Darwin arm64, uncompressed
32MiB SSTs, initially L0 plus 66 L6 files) produced the following. Both fixtures
contain 2GiB of values, including 1.5GiB orphan payload in eight runs per key
space, interleaved with protected quarters. Foreground operations are synced
Pebble Set and live-key Get. Fixture creation and its obsolete files are excluded.

| Measurement | Previous per-range Compact | Large tombstone + flush |
| --- | ---: | ---: |
| Logical sweep seconds | 115.41 | 1.11 |
| Wall seconds including physical cleanup observation | 117.43 | 14.57 |
| Seconds per allocated GiB returned | 76.12 | 9.96 |
| Compaction GiB written per GiB returned | 3.023 | 0.310 |
| Files dropped by delete-only compactions | 0 | 32 |
| Synced-write p99 ms | 19.359 | 16.386 |
| Live-read p99 ms | 1.402 | 1.494 |
| Allocated SST GiB returned | 1.543 | 1.464 |

Both exhaustive oracles retained all 524,288 live values byte-for-byte, with
all orphan keys invisible. Physical GiB includes SST/key overhead, unlike the
1.5GiB payload figure. The new path left about 0.079GiB more boundary-file
space than the manual path at observation end; later normal compaction may
return it. The wall figure includes a two-second quiet observation and is a
local result, not a production completion guarantee.

With automatic compaction disabled, 8192 retained disjoint tombstones increased
live-Get p99 from 6.5us to 50us after flush (6us before flush), over 50,000 reads
per phase. Every live value remained identical. This measures the cost when
normal compaction cannot remove the tombstones, rather than hiding that cost
behind a forced cleanup.

The reference decoder and per-ID key-space list remain shared with offline
reclamation. Data writes, reads and normal catalog mutation locks retain their
existing boundaries.
