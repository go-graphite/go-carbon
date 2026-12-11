# Verify a Prometheus TSDB block

Run the verifier against a closed block directory named after its ULID. Supply
the tenant that will own the series.

```sh
go build -o prom-blockimport ./tool/prom-blockimport
./prom-blockimport verify -tenant example.team /path/to/blocks/00000000000000000000000001
```

On success it writes one JSON record to stdout.

```json
{"tenant":"example.team","block":"00000000000000000000000001","minTime":0,"maxTime":101,"series":2,"chunks":3}
```

Block times are milliseconds since the Unix epoch, with an inclusive lower
bound and an exclusive upper bound. Series and chunk counts come from the
source index before deletions are applied. The verifier checks the metadata,
label order and UTF-8, canonical series identities, chunk bounds and checksums,
and readability of the tombstone file. A validation failure exits with status 1
and writes a diagnostic to stderr. Invalid command usage exits with status 2.

Run this command on an immutable snapshot. The command opens source files
read-only and works offline.

## Import a local part

```sh
./prom-blockimport import -tenant example.team -dest ./sealed-part /path/to/blocks/00000000000000000000000001
```

Choose a new destination directory under an existing writable parent. Keep the
source block immutable until the command exits. The importer accepts float,
integer histogram, and float histogram chunks and applies each series' TSDB
tombstones. It preserves surviving sample timestamps, float bits and native
histogram fields, including stale markers. Source provenance is retained for
fully deleted series, too.

A successful command publishes one directory containing `data.part`,
`index.bin`, and `descriptor.json`. The descriptor records the format, tenant,
source block identity and bounds, sample coverage, and the length and SHA-256
of each object. New parts use `prom-part-local-source-v1` and store one row per
source series. The row key is the ordered label tuple. Each chunk carries its
original reference, encoding, indexed bounds and SHA-256. The importer packs
XOR chunks when it can reconstruct the exact source bytes in less space. It
keeps the original payload for other chunks. Both files use checksummed
Zstandard blocks. The local reader can also open `prom-part-local-native-v1`
and `prom-part-local-float-v1` parts by descriptor version.

The importer builds and syncs files in a private sibling directory. It opens
that seal with the expected descriptor digest and checks row keys, chunk
references, bounds, digests and surviving samples against another pass over
the source. It then renames the
complete directory into place and syncs the parent. Failures before rename
remove the temporary directory. If the process is forcibly terminated before
rename, a hidden `.prom-part-*` directory can be removed once the importer has
exited. If the parent sync fails after rename, the diagnostic identifies the
complete part whose durability could not be confirmed.

On success the JSON report includes the sealed part ID and descriptor SHA-256,
coverage in milliseconds, series and sample counts (including stale markers),
source and verified chunk counts, and total bytes across the three files.
Import uses exits 1 and 2 for operational and usage errors, respectively.

## Import a batch and publish an inventory

```sh
./prom-blockimport import -tenant example.team -root ./import-store "$BLOCK_DIR"
```

The importer walks the source series in index order and builds independent
batches of at most `-batch-series` series (default 1,048,576). Within each
batch it starts a new part at a series boundary as needed. Each sealed part
occupies at most `-part-bytes` across its data, index and descriptor files
(default 805,306,368). A series that cannot fit by itself fails the import.

Use a separate offline store root. The command takes its exclusive
`restart.lock` and refuses a root held by another writer or containing writable
restart geometry. Each part uses the same format as a single-part import and
passes the same bitwise readback. The command publishes the block inventory at
`prometheus/imported/<block-id>/block.json` only after all of the source ranges
have verified. The receipt includes the inventory directory, manifest SHA-256,
total and reused part counts, and verified
series, samples, stale markers, source chunks and part bytes.

To resume, run the same command against the same immutable source and root
with the same tenant and caps. The importer removes any interrupted staging
directories, reads the already sealed ranges back against the source, and
writes the missing ranges. The manifest is deterministic across interruption
and worker scheduling.

## Select raw samples from sealed source parts

```sh
./prom-blockimport select -tenant example.team -start 0 -end 100 \
  -match '__name__=request_total' ./sealed-part "$DESCRIPTOR_SHA256"
```

To read a batch, supply the inventory directory from the import receipt.

```sh
./prom-blockimport select -tenant example.team -start 0 -end 100 \
  -match '__name__=request_total' -inventory "$INVENTORY_DIR"
```

The selector requires the committed manifest and checks the complete set of
part ranges, pinned descriptor hashes, object contents and row order before
emitting any result. An interrupted import is unreadable until it completes.

Use the descriptor digest from each part's import receipt. Pass additional
directory and digest pairs to read several blocks for the same tenant. The
selector scans and verifies all supplied source parts before writing a JSON
array of series. Both time bounds are inclusive. Repeat `-match` to require
several exact label matches. Samples carry their timestamp and exact float
bits in hexadecimal or their typed histogram payload in base64.

Within an overlapping window the selector uses Prometheus's chained storage
merge. Blocks enter the merge ordered by their original minimum time and ULID.
For conflicting samples at the same timestamp, the first iterator selected by
that merge supplies the value and the other samples at that timestamp are
skipped. A different window can change which iterator wins.

## Prepare optional memory-mapped indexes

```sh
mkdir -p ./index-images
./prom-blockimport prepare-indexes -inventory ./import-store -output ./index-images
```

The command also accepts the path to one committed inventory. It verifies
and processes one sealed part at a time, then atomically publishes a
read-only image named by that part's descriptor SHA-256. A separate image
directory lets the inventory and its canonical files be mounted read-only.

Set `prom-mmap-index-dir` to the absolute image directory in an enabled
`[v2]` Prometheus read-only configuration. On Linux and macOS, go-carbon
checks the image's descriptor binding, checksum and section bounds before
using it. It verifies the canonical index and data against the descriptor.
The reader uses its decoded index for missing or invalid images and on
platforms without mapping support. The default configuration uses the
existing decoded reader. Keep image files immutable while a reader has
them open. The preparation command replaces images by rename, which lets
an open reader retain its existing mapping until it closes.
