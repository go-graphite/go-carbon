# SST metadata inspection

```sh
GOTOOLCHAIN=go1.27.0 go build -o /tmp/sstblocks ./tool/sstblocks
nice -n 19 ionice -c3 /tmp/sstblocks -dir /path/to/pebble > /tmp/sstblocks.jsonl
```

The directory must directly contain the `*.sst` files. The tool opens each file
with `os.Open`, uses the vendored Pebble SST reader for properties, and emits
one JSON object per file followed by a summary. It never opens a database,
acquires a database lock, replays a WAL, or writes into the directory. All
output goes to stdout; errors also cause a nonzero exit status.

`top_level_index_size`, `index_size`, `index_partitions`, `filter_size`, and
`num_data_blocks` are Pebble properties. `index_size` is an aggregate, not a
single cache admission. `disk_bytes` gives individual block payload sizes
without the five-byte trailer. `decoded_bytes` gives their decompressed cache
sizes. For a single-level index, `index_partition` is the single index block;
for a two-level index it is the largest lower partition.

The scanner reads the footer, properties, metaindex, and top-level index, plus
compression headers for every index partition and filter. It does not read
data blocks, filter payloads, or lower index payloads. Snappy and Zstd encode
decompressed lengths in their headers. Walking a top-level index requires
decoding that block; a 2 GiB allocation limit rejects larger walks. The SST
reader validates its normal eagerly loaded metadata; this tool is not a full
block checksum validator.

The summary counts successfully inspected files, errors, files that disappeared
before opening, total SST bytes, and per-field maxima. Threshold counts use
the largest **single decoded metadata block**, strictly greater than 128, 256,
284, 512, and 1024 MiB. Errors are emitted per file and excluded from maxima;
inspect them before trusting a summary. A live directory is not an atomic
snapshot: new files after the initial listing are excluded, already opened
unlinked files remain readable, and unfinished files can produce errors.

Levels and effective sequence numbers require a MANIFEST snapshot and are
intentionally omitted. `external_format_version` and `global_seq_num` are the
stored properties, not proof of a particular ingest command. Pebble can assign
an ingested table's effective sequence number in its MANIFEST without changing
the zero global-sequence property in the SST. Built-in and go-carbon mergers
are accepted; use `-merger NAME` to accept another merger. No merge function
or key comparator is invoked by the metadata walk.
