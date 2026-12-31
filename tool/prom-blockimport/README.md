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
of each object. Each row represents one source series and is keyed by its
ordered label tuple. The importer packs XOR chunks when it can reconstruct
the exact source bytes in less space. It keeps the original payload for other
chunks. Both files use checksummed Zstandard blocks.

New single-part and batch imports write `prom-part-local-source-v2` by default.
This format stores each chunk's original reference, encoding, block-relative
start and duration. Readback checks original chunk bytes against the source.
The sealed object digest authenticates the data, and random reads verify
the frames from that object. Use `-compact-source-data=false` to write the
legacy `prom-part-local-source-v1` format for an older reader. The local reader
opens both source formats as well as `prom-part-local-native-v1` and
`prom-part-local-float-v1` by descriptor version.

The importer builds and syncs files in a private sibling directory. It opens
that seal with the expected descriptor digest and checks row keys, chunk
references, bounds, exact original chunk bytes and surviving samples against
another pass over the source. It then renames the complete directory into place
and syncs the parent. Failures before rename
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
with the same tenant and caps. Omitting `-compact-source-data` preserves
the format recorded in the existing inventory or interrupted checkpoint.
An explicit format must match the saved format. The importer removes
interrupted staging directories, reads the sealed ranges back against the
source, and writes the missing ranges. The manifest is deterministic across
interruption and worker scheduling.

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

Within an overlapping window, the selector groups identical label sets and
returns one sample per timestamp. It applies the same duplicate preference as
the file-bucket reader. It prefers a floating-point histogram over an integer
histogram over a scalar, a higher count then sum within one histogram type,
and a greater ordered scalar value. When a comparison is equal or unordered,
the selector keeps the current candidate in chunk order. Mimir can return
different winners for some NaN and stale-marker conflicts.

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

### Prepare during batch import

```sh
./prom-blockimport import -tenant example.team -root ./import-store -prepare-index-images "$BLOCK_DIR"
```

This opt-in prepares an image before each part is published. The importer
stores the image and a verification receipt beside its canonical files.
Images with label-pair postings store ordered row runs for nonempty label
values. GCPMAPS4 adds a value-ordered directory alongside the hash lookup
for exact values. The reader can seek to a regular expression's literal
prefix, test each distinct value in that range and intersect the resulting
postings with the other matchers. A regular expression that accepts an
empty value subtracts the postings of nonempty values it rejects. The
reader uses ordinary label checks when the value walk would cost more
than scanning candidate rows.

GCPMAPS5 groups consecutive label tuples in blocks of up to 32 rows.
Each group stores the local base and packed deltas for each label name
and value column. The row ordinal locates the group and slot. The writer
uses the dense representation for wide groups or when grouping would
increase the size. It emits GCPMAPS5 only when the tuple payload and
directory together are smaller. GCPMAPS1–4 images remain readable.

The image is derived from the verified source part and adds local disk
usage beyond the sealed part byte cap. The descriptor and manifest remain
the same. A resumed import reuses verified images and prepares any
missing or invalid ones. Use `prepare-indexes` to generate fresh images
from an existing inventory, or `-skip-index-images` to suppress image
preparation in an import script.

Set `prom-use-imported-indexes = true` in the enabled `[v2]` read-only
configuration to use these images. The reader tries an imported image,
then the configured separate image directory, then its decoded index.
Startup verifies every sealed part before the listener becomes ready.

### Verify a copied or read-only inventory

```sh
mkdir -p ./index-receipts
./prom-blockimport verify-indexes -inventory ./import-store -receipt-dir "$PWD/index-receipts"
```

Use `-image-dir` to also look in an existing separate image directory.
The command checks every part's descriptor, canonical index and prepared
image and writes receipts only to the separate directory. It reports the
number of verified parts and the number with a matching receipt. Copying an
inventory changes its file identities, so verification runs on the destination.

Set `prom-index-receipt-dir` to that absolute directory on the reader
when using either image source. A matching receipt checks file identity,
including inode and change time, along with the descriptor and image header.
A missing or stale receipt triggers full index verification. The reader
always verifies the data frames and leaves the inventory and receipt
directories read-only. Keep image and receipt directories under the control
of the same operator as the sealed inventory.

## Sparse indexes for older parts

Create sparse directories during batch import alongside the full images:

```sh
./prom-blockimport import -tenant example.team -root ./import-store \
    -prepare-index-images -build-sparse-index "$BLOCK_DIR"
```

For a writable offline inventory, including a copy on a new filesystem,
use `./prom-blockimport prepare-sparse-indexes -inventory ./import-store`.
Both commands verify the canonical index and publish the directory and
its local verification receipt beside each sealed part. Keep the
directory and receipt under the inventory operator's control. They are
derived files, so the part descriptor and inventory stay compatible with
existing readers.

Enable the sparse reader in the read-only configuration:

```toml
[v2]
enabled = true
prom-read-only = true
prom-parts-path = "/var/lib/go-carbon/import-store"
prom-use-imported-indexes = true
prom-sparse-index-min-age = "168h"
```

A positive age opts in parts whose latest sample is older than that age
at startup. Zero takes the existing full-index path. An eligible reader
checks the local receipt and directory, then authenticates compressed
index frames as exact, nonempty metric lookups need them. All other
matchers still apply to the selected rows. Selectors without a usable
metric equality, or that exceed the sparse read budget, open the full
index on demand. A missing, invalid or copied directory follows the
existing mmap and decoded fallback chain. The reader verifies the sealed
data at startup in either mode.

### Budgeted sealed reads

The read-only server accepts these optional settings in its existing `[v2]` section.

```toml
prom-select-workers = 4
prom-cache-shards = 0
prom-row-read-bytes = 131072
prom-label-resident-bytes = 134217728
prom-select-memory-budget-bytes = 0
```

- `prom-select-workers` caps the lanes per wide Select, including its calling
  goroutine. Requests share the spare lanes. A local sealed scan with a
  second selected batch decodes ordered batches of at most 512 source rows
  or 1 MiB on spare lanes, also within one part, and the caller consumes
  them in source order. Series, chunk and sample limits are charged on the
  ordered prefix, so a limit or error keeps its serial position. Long pushed
  ranges (six hours or more, or a whole source block), cross-block series
  deduplication and S3 scans keep their existing paths.
- `prom-cache-shards` controls the local postings and decoded-frame caches.
  The default `0` and explicit `1` use one LRU per cache. Counts from `2`
  through `16` request independently evicting shards. Each cache's byte
  budget limits it to one shard per 2 MiB, with smaller nonzero budgets
  using one LRU. A zero byte budget disables that cache. S3 readers use
  one full-budget LRU per cache regardless of this setting. Restart the
  reader to change the layout.
  For high query concurrency with frontend admission, the measured
  configuration used `prom-cache-shards = 16`, `prom-select-workers = 4`,
  32 MiB for each cache, and a frontend cap of 8 active evaluations and
  48 queued requests. Sharding increased tail latency without frontend
  admission.
- `prom-row-read-bytes` caps how many bytes of mapped run records each part
  may inspect for cold pages per scan. On Linux, consecutive cold pages can
  be warmed with a positional read through the verified image descriptor.
- `prom-label-resident-bytes` caps the total bytes reserved for read-only
  copies of verified symbol text and offsets, rounded up to pages. On Linux
  and Darwin, the default label representation can use the same budget for
  up to 256 recently reused, decoded label sets per resident image. The
  reader releases the reservations with their mappings.
- `prom-select-memory-budget-bytes` shares a byte budget across Prometheus
  Select requests and defaults to `0` (disabled). Requests wait within their
  existing deadline. Metered reads reserve an initial allowance and grow it
  with their retained data. If a reader would have to wait for other readers
  to release memory, it retries as the only reader, sharing the budget with
  responses already being written. Sample, XOR and source-chunk HTTP Selects
  on file mounts can encode one series at a time into an anonymous file in
  the daemon's temporary directory. Use a disk-backed temporary directory
  with room for the largest encoded response. A working set that exceeds the
  budget can grow past it after all other reservations drain. Reads with
  unmetered materialization still reserve the full allowance. Size caches
  and process memory headroom separately. Observe
  `prom_select_memory_exclusive_total` for sole-reader admissions and
  `prom_select_memory_overflow_bytes` and `prom_select_memory_oversized_total`
  for live overflow and its frequency.

A positive row-read or label-residency budget also enables reuse of scratch
for sparse label tuples and sample runs. Unset settings have a zero budget.
The same import can serve both configurations.

## Read existing blocks from a local directory

Mount closed Prometheus TSDB blocks directly for a specific tenant. Put the
tenant's ULID-named block directories directly under the file-bucket path.
The read-only listener opens this inventory at startup, so restart it after
changing which immutable blocks the directory contains. Use a directory that
contains exactly the blocks the tenant should serve.

```toml
[v2]
enabled = true
prom-read-only = true

[v2.prom-history.tenants."example.team"]
file-bucket = "/var/lib/tsdb/example.team"
```

Apply the receiver and storage settings for read-only mode as usual. Add
`prom-parts-path` under `[v2]` when other tenants use an imported inventory.
A mount without a cutover serves the tenant's full query window. At the
frontend switch, send that tenant's requests to this listener after checking
the mounted block inventory. Select, series, label names and label values use
the same read-only API as imported inventories.

Set `[common] max-cpu` to the CPU budget for this listener. The default allows
one Go execution thread, which can serialize concurrent Prometheus queries.

For either a local or an S3 history mount, set `index-lookup-cache-bytes` on
the tenant to reuse postings and decoded series metadata across queries. The
budget is per tenant and defaults to zero. This cache is process-local. S3
mounts can additionally reuse the existing verified disk headers and pages
after a restart.

### Cut over a tenant to the native inventory

Configure `cutover-ms` as a signed Unix timestamp in milliseconds on the
tenant mount. Set `prom-parts-path` or `prom-parts-s3` to a verified native
inventory containing the tenant's data from that instant onward. Before
switching traffic, check both inventories against the chosen boundary.

```toml
[v2]
enabled = true
prom-read-only = true
prom-parts-path = "/var/lib/go-carbon/prometheus-parts"

[v2.prom-history.tenants."example.team"]
cutover-ms = 1735689600000
startup-header-prepare-timeout = "2m"

[v2.prom-history.tenants."example.team".s3]
bucket = "example-metrics-history"
prefix = "archive/example.team"
region = "us-east-1"
cache-dir = "/var/cache/go-carbon/example-team-history"
header-cache-bytes = 268435456
disk-page-cache-bytes = 34359738368
page-cache-bytes = 33554432
```

History owns sample timestamps strictly below the cutover. Native parts
own timestamps at and above it. A Select spanning the boundary merges
both sides by series and timestamp before evaluating a window or returning
samples to the frontend. The fetch bounds include the selector's lookback
or range, so an evaluation after cutover can use older history samples.
Source series are counted once per label set. Chunk and byte limits count
physical chunks fetched on either side against one request budget.
Discovery uses the index of each source's overlapping blocks and unions
the results. Cutover tenants bypass result cache versions until both
sources can be included in the version.

The listener opens only after the history snapshot and its headers are
ready. The optional positive `startup-header-prepare-timeout` caps each
mount's preparation. S3 mounts also retain their `startup-timeout` cap
(five minutes by default). The earlier deadline applies. An expired
history deadline fails startup so the listener cannot serve partial
answers. Restart the listener after changing the mount or boundary.

`header-cache-bytes` bounds the sparse index headers kept in `cache-dir`,
one per block, and accepts up to 1 TiB. Size it for every block the
tenant keeps: one production week of 160 blocks used about 2 GiB. Startup
fails when the headers do not fit.

### Follow a live bucket

Set a positive `sync-interval` on a history tenant to refresh from
`bucket-index.json.gz`. The reader observes the configured `deletion-delay`
before omitting a marked block. Set `scan-if-index-missing = true` to allow a
scan when the bucket has no published index. Set `meta-fetch-concurrency` to
limit parallel metadata fetches per tenant. It defaults to 32. A value of 1
fetches metadata serially.

If a newly discovered block loses a required object during refresh, the
reader logs and counts the missing block and publishes the blocks it opened.
Each refresh reads a fresh inventory and retries a skipped block if it is
still listed. The Prometheus backend's `/ready` returns 503 until all live
history tenants have published a generation.

## Enable sealed query metadata

The read-only listener can expose the query-side auxiliary routes.

```toml
[carbonserver]
request-timeout = "15s"

[v2.prom-query]
auxiliary-enabled = true
max_fetched_series_per_query = 50000
```

CarbonAPI can use `POST /prom/v1/metadata`, `POST /prom/v1/exemplars`,
and `GET /prom/v1/user_stats` against this listener. The sealed store has
no metadata or exemplars, so those requests return empty protobuf
responses. User stats report zero head series and omit live rate fields.
Auxiliary POST bodies are limited to 1 MiB.

`GET /prom/v1/cardinality` defaults to the empty head inventory. Use
`mode=sealed` for the label sets in the tenant's immutable blocks. The
result contains one row per distinct label set, sorted by labels. For
example, to scan at most 5,000 source rows for a single metric:

```sh
curl -G 'http://localhost:8080/prom/v1/cardinality' \
  -H 'X-Scope-OrgID: example.team' \
  --data-urlencode 'mode=sealed' \
  --data-urlencode 'limit=5000' \
  --data-urlencode 'match=[{"Name":"__name__","Type":"=","Value":"http_requests_total"}]'
```

`start` and `end` optionally select overlapping blocks using inclusive
Unix milliseconds. The source series budget counts matching rows across
parts or blocks before deduplication. Use `limit` to lower the tenant's
budget for a request. A census requires a positive tenant source series
budget and request timeout. A scan that exceeds either returns an error.

## Read a sealed inventory from S3

Publish the files of a completed `import` with a separate writer. Choose a
publication name, then use `prom-pub-v1/<hex publication name>/` as the
object key prefix. Hex-encode the UTF-8 bytes of the name. The rest of each
key is `<kind>/<lowercase hex SHA-256 of the file>`.

| Kind | Exact file to publish |
| --- | --- |
| `descriptor` | Each part's `descriptor.json`, using the digest from `block.json` |
| `index` | Each part's `index.bin`, using the digest from `descriptor.json` |
| `data` | Each part's `data.part`, using the digest from `descriptor.json` |
| `manifest` | The unmodified `block.json`, published after its referenced files |

To open an inventory without reading the full index and data objects,
export the completed import to a new directory:

```sh
prom-blockimport export-s3 -inventory INVENTORY_DIR -dest OUTPUT_DIR -shard example
```

Upload the files under `OUTPUT_DIR` with their relative paths as object
keys. Upload the manifest last. The command prints its new SHA-256 pin.
The export preserves the canonical index and data bytes. It writes one
`frames` object per part, with compressed frame lengths and SHA-256
digests, index row anchors, label membership filters, and the part's
first and last row keys. Each exported descriptor pins its frame table.
Use a reader that supports filtered frame tables with the exported pin. Keep the original publication and
pin available when an older reader may need to open the inventory.

Keep published objects immutable and allow the daemon to GET objects
under the publication prefix. Provide `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`,
and, for session credentials, `AWS_SESSION_TOKEN` in the daemon environment.
Use `[v2.prom-parts-s3]` as the sealed source in the normal read-only listener
configuration. Omit `prom-parts-path` and the local index settings.

```toml
[v2]
enabled = true
prom-read-only = true

[v2.prom-parts-s3]
bucket = "example-metrics"
region = "us-east-1"
concurrent-gets = 8
startup-timeout = "10m"
request-timeout = "30s"

[v2.prom-parts-s3.manifests]
example = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
```

Replace the example digest with the import or export's manifest digest. Add
one entry per publication. Set `endpoint` to use an S3-compatible service
and enable `path-style` if that endpoint requires path-style addressing.

When a descriptor pins a frame table, the reader verifies the manifest,
descriptors and tables before opening the listener. Metric matchers
select row spans, and the published label filters skip spans that cannot
satisfy a positive label matcher. The reader verifies compressed index
and data ranges before decoding them and streams large matches in bounded
batches. A missing or invalid pinned table fails the open. Publications
with no frame table still stream and verify the canonical index and data
files on open.

`concurrent-gets` bounds open response bodies across queries.
`request-timeout` covers admission, retries, and response transfer for each
GET. `startup-timeout` covers verification of the full inventory. Restart
the listener after changing the manifest pins.

### Cache the sealed inventory on local disk

Add both settings under `[v2.prom-parts-s3]` to enable the disk cache.

```toml
cache-path = "/var/cache/go-carbon/prom-inventory"
cache-bytes = 10737418240
```

Use a private local directory writable by one go-carbon process. The
budget covers cached objects, frame ranges, their verification receipts,
and writes in progress. The reader evicts the least recently used
entries it can release. Files in use stay charged until their readers
finish. An object larger than the budget is streamed from S3.

Receipts bind verified bytes to the pinned publication, object key,
SHA-256 and local file identity. A restart can reuse matching files and
the verified metadata without hashing the canonical objects again. An
exported publication can reuse its cached frame tables and verified
ranges. Matching rows share the configured postings budget, and the disk
cache stores contiguous verified index frames together. A legacy
publication rebuilds query indexes from the canonical index bytes.
For a mount that discovers intake seals with `block-uploads-prefix`, set
`cache-intake-seals-only = true` to reserve the budget for compressed seal
data and its receipts. The mount caches data as it verifies the seals so
matching queries can read from disk immediately. Indexes and other
publication objects do not use that budget.

Missing or invalid cache entries are fetched and verified against S3.
Changing the budget or disabling the disk cache takes effect on restart.
Omit both settings to stream directly from S3. To reclaim the cache
directory manually, stop its reader first.

## Validate cached query results

A frontend can send `X-Prom-Cache-Read: 1` on a Select that belongs to a
cacheable query extent. Use `2` when fetch limits make the part layout
part of the result. A successful Select from a verified local or pinned S3
inventory can return `X-Prom-Cache-Version: <version>~<series limit>/<chunk limit>`.
Keep the full value opaque, along with the Select's inclusive millisecond
bounds and matchers. A pinned S3 inventory contributes its verified manifest
digest to its tenant's version. Cache validation uses the opened snapshot and
issues no S3 requests. File-bucket tenants bypass cache versioning.

Before reusing an extent, send `POST /prom/v1/cache-validate` to the same
backend with the tenant in `X-Scope-OrgID`. The JSON body contains 1–128
reads and fits within 128 KiB.

```json
[
  {
    "Start": 1000,
    "End": 2000,
    "Matchers": [{"Name": "__name__", "Type": "=", "Value": "http_requests_total"}],
    "Version": "<value from X-Prom-Cache-Version>"
  }
]
```

A `204` confirms all reads. A `409` means the backend, data or effective
limits changed. Invalid requests return `400`, and other methods return
`405`. Validation responses carry `Cache-Control: no-store`. Treat a
missing version or any failed validation as a cache miss. Restarting the
sealed listener in a new process invalidates every previously issued version.
