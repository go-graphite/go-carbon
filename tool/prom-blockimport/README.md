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
histogram fields, including stale markers. Zero surviving samples produce an
empty sealed part.

A successful command publishes one directory containing `data.part`,
`index.bin`, and `descriptor.json`. The descriptor records the format, tenant,
source block identity and bounds, sample coverage, and the length and SHA-256
of each object. New parts use `prom-part-local-native-v1`. They store one run
per surviving series in source index order. Runs contain packed scalar or
native histogram frames, and both files use checksummed Zstandard blocks.
The local reader uses the descriptor version to open the corresponding layout,
including fixed-width `prom-part-local-float-v1` parts.

The importer builds and syncs files in a private sibling directory. It opens
that seal with the expected descriptor digest and checks labels, timestamps,
float bits and histogram fields against another pass over the source. It then renames the
complete directory into place and syncs the parent. Failures before rename
remove the temporary directory. If the process is forcibly terminated before
rename, a hidden `.prom-part-*` directory can be removed once the importer has
exited. If the parent sync fails after rename, the diagnostic identifies the
complete part whose durability could not be confirmed.

On success the JSON report includes the sealed part ID and descriptor SHA-256,
coverage in milliseconds, series and sample counts (including stale markers),
verified counts and total bytes across the three files. Import uses exits 1 and
2 for operational and usage errors, respectively.
