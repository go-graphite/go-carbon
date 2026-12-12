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
| `Now` | Unix seconds for native archive interpretation |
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
