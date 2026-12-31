The GCP3 key codec is stable for offline copy/conversion consumers. The full
production record, catalogue and lifecycle contract remains unfrozen.

The offline key order is:

```text
GCP3 | placement group length:u32 | exact group bytes |
virtual shard:u16 | signed time partition:u64 |
part UUID:16 bytes | canonical name length:u32 | exact canonical name bytes |
archive:u32 | signed block start:u64 | block ordinal:u32
```

All integers use big endian encoding; signed fields flip the sign bit to keep
time ordering. `AssignGroup` chooses the longest configured complete path prefix,
or the first base-name path component by default, ignoring canonical tag suffixes.
The catalogue must persist the exact assignment at admission. Rule changes apply
to new names; relocating existing data needs an explicit fenced group move.
Group labels are exact portable bytes, not hashed or host-local ordinals.
`GroupRange` bounds a namespace move, `VShardRangeForGroup` bounds a resize, and
`PartitionPrefixForGroup` bounds repair/expiry. Original range helper signatures
use the reserved empty group for existing experiments. Version3 rejects old
version2 bytes rather than guessing their layout.

Routing is CRC32C of canonical name bytes modulo 4096. Ownership
maps sets of virtual shards onto physical Pebble owners. Routing hashes never
replace exact identity. Replicas use the same normalized canonical name bytes,
so copied keys need neither ID remapping nor a collision-resolution protocol.
Repeated name prefixes cost bytes and must be measured with SST compression.

A globally unique immutable part ID precedes metric ID so separate part files
have non-overlapping ranges. The [v2part package](../v2part/README.md) defines
the portable manifest and validates file ranges against each descriptor's
scope. Stock Pebble compaction can merge these boundaries, so whole-file copy
requires retaining the original part files or a separately proved
boundary-preserving storage path.

The format-1 atomic raw/frontier SST cannot simply be reused. Portable data SSTs
must have bounded disjoint ranges; owner-global frontier metadata needs its own
non-overlapping SST, ingested atomically with all data files. Preserve original
apply batch/clock/policy metadata before integrating authoritative rollups.
Reader publication, retained-file lifetime, snapshot/copy pins, garbage collection,
write fencing during ownership changes, and log retirement remain integration
requirements before this format can be frozen or enabled in a daemon.
Per-name incarnation tombstones, legacy-vs-live priority, schema-aware retention
horizons, and group catalogue atomicity are additional unfrozen contracts; this
codec alone does not implement those lifecycle operations.

The core decision keeps incarnation and source-tier provenance out of replica-local
numeric IDs and immutable part UUIDs. Any production envelope must carry a fenced,
replicated name-incarnation authority, with live post-cutover records outranking
converted legacy records even at historical timestamps. A local chunkstore
generation is not portable authority. Group/vshard moves must carry catalogue,
incarnation tombstones and durable journal frontiers from the same pinned snapshot
as data and publish them atomically before READY. This key codec alone supplies
none of those guarantees; it remains unsafe to activate live copying or deletion
from the offline file-shipping measurements.
