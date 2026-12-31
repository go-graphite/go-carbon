# Convert a native checkpoint to portable parts

`v2convert` is an offline command for an immutable, operator-owned chunkstore
checkpoint. Use a checkpoint made by `chunkstore.Store.Checkpoint` or a
complete offline copy. A checkpoint captured while intake is running covers
the data persisted by that checkpoint. The operator owns the intake fence and
any data still in memory or in an external input log.

Give the converter a version 1 JSON plan with the following fields.

| Field | Value |
| --- | --- |
| `Version` | `1` |
| `Names` | Exact metric names to export, each listed once |
| `Files` | Flat inventory of every regular checkpoint file except `LOCK`. Each entry has a base `Name`, integer `Bytes` and lowercase hex `SHA256`. Include `CHUNKSTORE`, `CURRENT`, and the checkpoint's Pebble files. |
| `Now` | Unix seconds for native archive interpretation and the optional rollup fence |
| `RollupPolicy` | Optional. Omit to copy occupied slots. Use `classic-closed` to evaluate closed rollups. |
| `Group`, `Stream` | Portable placement group and producer stream |
| `Incarnation`, `Part` | Nonzero 16-byte IDs expressed as JSON arrays of integers. Use a fresh part ID for a different materialization. |
| `Order` | Positive producer order assigned to all rows in this baseline. Native storage does not preserve the original admission order of each slot. |

Run these commands from the repository root with the vendored dependencies.

```sh
go build -mod=vendor -o v2convert ./internal/v2convert/cmd
go build -mod=vendor -o storectl ./tool/storectl
./v2convert -checkpoint ./checkpoint -plan ./plan.json -dest ./sealed
./storectl inventory parts -dir ./sealed
```

The destination must be absent or empty, with an existing parent directory
outside the checkpoint. The converter reads the checkpoint through Pebble's
read-only mode. It preserves every occupied archive slot's timestamp and
floating-point bits, including coarse values already present in the source.
It writes singleton GCP3 SSTs and canonical descriptors scoped to a virtual
shard and UTC month. The part holds the policy and original metadata for each
name. The receipt binds the checkpoint inventory, name selection, ordering
identity and output fingerprints.

The converter checks every written key and value before publishing the directory
in one rename. A failed conversion before publication can be retried with the
same empty destination. After publication, retain the receipt and use a new
destination for another conversion. `-max-row-bytes` limits materialized row
storage and defaults to 512 MiB. The native reader also holds its read cache
and the current metric snapshot. Choose a smaller name selection when a plan
exceeds the row budget.

## Evaluate closed rollups

Set `"RollupPolicy": "classic-closed"` in the plan to use the checkpoint's
retention ladder, aggregation method and xFilesFactor to evaluate coarse cells.
The converter walks adjacent archives from fine to coarse. It evaluates a
window when its start is within the finer archive's retention and its end is
at or before `Now`. Missing slots reduce coverage. An occupied NaN counts
toward xFilesFactor, as in classic Whisper. A window that meets the threshold
replaces its coarse slot. An existing closed cell can supply older history
or survive when the finer archive has insufficient coverage. Open coarse
cells are omitted. The finest archive is copied as checkpoint data.

A native checkpoint contains the winning sample in each slot. This policy
evaluates those samples as of the plan clock. Use a fresh part ID and
destination when changing the policy. The receipt records the opted-in
policy. Omitting `RollupPolicy` keeps the occupied-slot export above.

## Assign stable dictionary IDs

Pass `-dictionary ./names` to attach a durable ID map to the conversion receipt.
The directory may be new or an existing dictionary. Give it an existing parent
and keep it disjoint from the checkpoint and destination. Reuse this directory
for subsequent selections and snapshots of the same allocation history.

```sh
./v2convert -checkpoint ./checkpoint -plan ./plan.json -dest ./sealed -dictionary ./names
```

Each `Dictionary` entry in `receipt.json` records the full name, virtual shard and
local ID in the receipt's placement group. IDs start at zero per group and
virtual shard. A replay reuses existing IDs even if the selection changes.
A new dictionary starts a separate allocation history.

The converter commits assignments before publishing output. A failed
publication can leave reserved IDs in the dictionary, and retries reuse them.
The dictionary has one exclusive directory owner. Sealed SSTs and descriptors
retain the portable GCP3 name keys and values. With the flag omitted the
receipt omits the `Dictionary` field.

## Select dense parts

Use `-part-layout dense` to group occupied slots of each metric and archive
into bounded runs. The converter keeps the GCP3 name keys, month and shard
boundaries, dictionary assignments, and exact timestamps, sample bits and
metadata. It checks every expanded row before publishing. The default
`-part-layout singleton` emits one SST row per logical row.

```sh
./v2convert -checkpoint ./checkpoint -plan ./plan.json -dest ./sealed-dense \
  -dictionary ./names -part-layout dense
./storectl inventory parts -dir ./sealed-dense
```

A dense descriptor uses `core-rollup-dense-v1` and counts physical SST rows.
The receipt records `PartLayout: "dense"` and counts expanded logical rows.
On Linux with cgo the reader can map the read-only SST. It can also use
positional reads, which is the default on other builds. Both paths use the
same descriptor, checksum validation and run decoder.

The converter syncs staged data before writing and syncing its descriptor.
It syncs the completed staging directory, renames it into place, then syncs
the parent directory. A process killed before the rename may leave a hidden
staging directory. A retry in the empty destination creates its own staging
directory and reuses any assigned dictionary IDs.

## Create a packed native owner

Use `-key-policy packed` on both the conversion and the owner bootstrap.
Supply the converter's completed dictionary at bootstrap.

```sh
./v2convert -checkpoint ./checkpoint -plan ./plan.json -dest ./sealed-packed \
  -dictionary ./names -part-layout dense -key-policy packed
./storectl native bootstrap -root ./owner -from ./sealed-packed \
  -dictionary ./names -key-policy packed
./storectl inventory parts -native-root ./owner
./storectl native snapshot -root ./owner -dest ./saved-owner
```

Packed parts use GCI2 keys with a scoped local ID, archive and slot. The
receipt and each descriptor bind the selected IDs, exact names and application
policies by digest. Bootstrap verifies the dictionary and every part before
publishing the bindings and descriptors in the same owner catalog. The owner
and its snapshots can reopen independently of the converter's dictionary.
Snapshot scans resolve GCI2 keys to logical name keys in physical part order.

For names containing non-UTF-8 bytes, packed plans can specify `NameBytes` as
a list of base64 strings in place of `Names`. The catalog preserves the exact
bytes. Omitting `-key-policy` selects the name-keyed export and owner format.
A reader that only supports the name-keyed catalog requires a new export
from the checkpoint for a format rollback.
