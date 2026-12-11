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
