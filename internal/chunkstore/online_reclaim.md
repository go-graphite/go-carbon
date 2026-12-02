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
and cursor are retained. The deletion and pending compaction span are one
synced WAL transaction. The next step always finishes a pending compaction
before examining the cursor, so a crash after a tombstone cannot silently skip
physical reclamation. A failed commit retains the last synced cursor.

Pacing updates use `SetOnlineReclaimRate` under the same step mutex and sync
only a patched copy of the saved options. The patch type exposes byte rate,
ID/byte step bounds and L0 threshold, never reference selection, fence, cursor,
pending compaction, watermark or apply mode. HTTP `resume` and `set-rate` reject
immutable options even when explicitly zero/false. An explicit zero rate is
stored as zero and skips only the timer: both pressure checks, including the
one before pending-compaction replay, remain independent of rate. Active write
stalls always pause immediately; there is no tunable stall grace period. Updates
take effect between bounded requests and survive restart without normalizing
zero back to the start default. Defaults for new jobs remain unchanged.

No dependency fork or vendor change is needed. The existing per-ID key-space
list and reference decoder are shared with offline reclamation. Data writes,
reads and normal catalog mutation locks retain their existing boundaries.
