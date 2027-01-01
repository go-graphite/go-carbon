# Performance

These rules guard shipped runtime budgets and avoidable work in the storage paths. Changing a rule or budget requires a Before / After table in the pull request description.

## Native archive reads

- Repeated scans of a pinned metric reuse cached blocks within a shared 1 MiB cache.
- Two scans of the same pinned metric use 1 table reader.
- A nonempty native archive scan spanning 3 monthly partitions skips the 1 partition older than the requested start.
- Two full 4096-slot dense archive decodes reuse 1 scratch buffer.

## Chunk store

- A mutation-history miss cache funded for 2 slots per shard never grows a shard beyond 2 slots.
- Automatic chunk block-load concurrency follows the execution thread count, clamped to 16–256.
- Automatic chunk read concurrency is 4 times the execution thread count, clamped to 32–1024.
- An exact chunk store with a 2 GiB memtable targets 16 MiB SSTs at levels 0 and 1 by default.
- An 89 GiB chunk block cache leaves room for a 158 MiB ingest index in each shard at 16–256 execution threads.
- The exact chunk store queues at most 4 memtables before stalling writes when each memtable is 2 GiB.
- Concurrent expiration workers share 1 disk pressure sample per 2-second sampling interval.
- The continuation state cache packs a compressible 4096-byte tail without packing an incompressible tail of the same size.
- Chunk relayout accepts an explicit ceiling of 32 workers and rejects 33.
- Concurrent relayout workers share 1 pressure sample while the sample remains fresh.
- A reused sealed block decoder holds at most 8192 points and 160 KiB of decoded bytes.
- Transfer revision validation leaves a colliding stripe available for 1 unrelated foreground write.
- Legacy import preparation allows 1 colliding foreground write to finish and re-prepares only once.
- Automatic native export admission adds 1 stream per 8 execution threads, with a floor of 1 and a ceiling of 16.
- Automatic flush pacing targets approximately 8 MiB/s after learning 2 MiB/s of ingress.
- Compaction headroom scales 60 MiB/s of learned output to 90 MiB/s at a factor of 1.5 without changing fixed budgets.
- Concurrent native imports share the store memory budget and receive 1 GiB of scratch per worker in the 8 GiB fixture.
- Relayout keeps all 4 workers active when 16 of 128 metrics have a much larger copy cost.
- A native combine of 8 independent names prepares all 8 concurrently when configured for 8 workers.
- Looking up an already existing chunk metric waits for 0 new metric ID allocations.
- Native transfer reservation lets a second reservation allocate IDs before the first WAL sync completes.
- Native combine reservation lets a second reservation allocate IDs before the first WAL sync completes.
- Four indexed mutation-history lookups with a repeated committed miss make 3 Pebble reads and 1 cache hit.
- A merged continuation transfer for 8 metrics emits 0 continuation range tombstones.
- A restart during a 3-metric cold-pack pass repacks only the 4 ranges after its durable cursor.
- Cold-pack uses 8 distinct metric workers when configured for 8 without advancing the cursor before they finish.
- A metadata checkpoint of 300 names completed during writes reloads every untouched stripe without rebuilding it.
- Native history staging splits 4 KiB entries into WAL batches of at most 16 KiB, without ingesting an SST.
- Bulk history staging uses 1 WAL commit for 2 two-KiB values and 2 commits for 6, with an 8 KiB batch limit and 0 SST ingests.
- Online orphan reclamation pauses at 1 GiB of compaction debt on an empty LSM, not at 1 GiB minus 1 byte.
- A matching continuation baseline can read 2 copies of the old value without reading the database.
- Store shutdown cancels all 128 reads registered across 32 distinct cancellation parents.
- A full 65536-slot circular retention reuses 8 KiB of bitmap scratch with 0 warm allocations and at most 32 KiB cold.
- The first ordered SST read warms the ordinary block cache, adding more than 0 bytes without a separate enable step.
- A native pin checks 0 pending names until export, then checks each of 4 requested names once per export.
- Native publication releases the writer stripe for 1 imported name before waiting for durability.
- Decoding a native continuation record does not allocate a temporary store; 1 small record costs at most 4 KiB of Go allocations.
- Preparing a transfer view adds 0 Pebble snapshots, even while an existing snapshot is live.
- Replacing 1 imported generation collects retirement keys outside the writer stripe and publishes their deletes with the new catalog in 1 batch.
- Publishing 8 contended transfer names uses 3 preparation calls instead of the former 10 for single-name publication.
- A 48-name unchanged transfer validates all 48 names by stripe epoch rather than reading their catalog records again.
- A transfer union which drops 1 NaN point bypasses the append merge with the NaN fallback reason.
- With 1 configured read slot, a second cold read queues instead of starting another read.
- A missing native sidecar summary is discovered with 1 in-memory codec call and 0 writes for the probe itself.
- A native stream with a 1 KiB metric limit rejects a 1 MiB value before growing its payload arena past 64 KiB.
- A native combine rejects 1 over-budget record before materializing any archives.
- A transfer group with 1 busy stripe starts with partitioned preparation instead of first preparing the entire group.
- Canonical proofs of 8192-slot dense byte planes expand 0 points.
- A canonical proof of 128 scalar points performs 0 heap allocations for the uncompressed run.
- Reading 128 raw keys from a native stream uses at most 20 heap allocations.
- Visiting sorted native record keys uses 1 binary seek before scanning matching keys.
- A disjoint union of 4096 archive points uses 0 allocations with caller-provided output storage.
- Anchor census performs 0 whole-history scans when the main-file descriptor needs no repair.
- Enabling exhaustive float selection resets both cold-pack cursors to their initial positions, including block cursor 0.
- Adaptive sealed encoding fits 512 points drawn from 4 non-integer values in fewer than 80 bytes and preserves their exact bits.
- Stopping background maintenance leaves 1 explicit cold-pack operation available before close.
- Metadata checkpoint workers share at most half the CPU allowance across 2 overlapping loads.
- Relayout admits at most 320 bytes of new reclaim work with 740 bytes free and a 100-byte reserve.
- Encoding a sealed run of 128 equal integer values allocates at most 2 times.
- A metadata state cache slot occupies 32 bytes even when fingerprints collide.
- With debt bypass disabled, automatic compaction keeps pacing at 10 GiB of debt instead of dropping to 0 bytes per second.
- Cold packing with a 1 MiB/s budget waits another 900 ms after reading 1 MiB in 100 ms.
- Expiration allows a concurrent write during preparation of a 2-name delete batch and rejects the changed candidate.
- Deleting 1 unchanged expiration candidate opens 0 additional catalog views under its writer stripe.
- Expiration releases its writer stripes before the 1 deferred validation view cleanup.
- Expiring 1 metric without requesting cache invalidation preserves hits for the other metric until TTL.
- Decoding an exact 128-point block uses 0 warm heap allocations and encoding it allocates only its result.
- The chunk header decoder returns 0 chunk values by value, filling a caller-owned chunk instead.
- A warm transfer receipt encoder allocates 0 times for the same proof, excluding construction of the proof.
- An unordered export of 4 live metrics reuses their cached metadata with 4 cache hits.
- A length-delimited raw transfer of 128 keys decodes in at most 22 allocations.
- The vendored Pebble cache bounds unproductive cold-hand passes at 512.
- Decoding a merged transfer archive with 64 ordered stored points and 64 sidecar points uses at most 20 allocations.
- At least 1 in 4 present names in the transfer merge fixture use the append path instead of restoring all archives.
- Decoding a second archive from an immutable transfer record issues 0 extra store reads.
- Merging sorted histories of 64 points each allocates at most 1 output buffer.
- Publication cleanup blocked on a metadata cache shard holds 0 of the batch's 2 mutation stripes.
- Decoding cached continuation state holds 0 mutation stripes for the reserved metric.
- Idle mutation-proof scopes expire after the default age of 72 hours.
- Releasing the last 2 mutation-proof scopes in one batch leaves 0 history keys for the metric.
- Online orphan reclamation defaults to 32 MiB per second, at most 1 TiB or 8,589,934,592 IDs per tombstone, and a pause at 12 L0 sublevels.
- A stored metric's metadata remains readable while 1 mutation stripe is held.
- A catalog page with 2 names reads 0 metric revisions.
- An online cold-pack pass with 1 failed metric still packs all 3 blocks of the next metric before the retry interval.
- All 3 names in a digest batch share 1 immutable read view, including a missing name.
- Three classic digest probes in one snapshot use 1 shared iterator.
- The transfer decoder accepts a 1 MiB wire name before applying the storage name limit.

## Input log and recovery

- The input log writes 200 records with independent tags in 1 frame.
- Decoding 2 capture arrival offsets reuses 1 caller-provided scratch buffer.
- A recovery dump with 4 workers starts only 8 segments while the first append is blocked.
- A compact input log frame with 2 unchanged arrival timestamps uses 4 bytes for its arrival column.
- The input log writes version 1 by default and version 2 only when compact arrivals are enabled.
- Input log staging retains 24 bytes per point for a presized array of 128 points and reuses both columns after reset.
- A replacement writeout scan can start while at least 126 names from a 128-name plan remain unconsumed.
- Recycling a 10,000-point staging burst after a 1-point window retains less than 25% of peak capacity and at most 4,096 bytes.
- A warmed 64-point input log batch stages 24 bytes per point in 2 columns with 0 heap allocations.
- Growing each 1,024-entry input log column by 1 point reserves at most 1,200 entries.

## Native v2 replay

- Replay refuses segment 129 or row 262145 without increasing its committed residency counters.
- Sealed replay maintenance with a 1-byte output quota publishes 0 replacement parts and keeps the old inventory.
- Pending restore keeps at most 64 KiB of encoder scratch per cache shard after claiming a large metric.
- Replaying 3 points for a preclassified saved name makes 0 discovery lookups.
- A closed recovery writer retains 0 checkpoint builders.
- Opening a saved arrival file for 4096 names allocates less than 256 KiB beyond the mapping.
- Ordered capture replay prepares 1 frame ahead without preparing a third frame while the first append is blocked.
- A recovery sink starts exactly 2 writes while the first write at offset 0 is blocked.
- A recovery sink covering 2 checksum chunks emits 0 redundant whole-file digests.
- Checkpoint verification covers a 16 MiB file plus 1 byte with 2 independent checksum chunks.
- Checkpoint construction starts 2 independent lookup readers before either finishes and classifies 8192 names once.
- Checkpoint finalization classifies only the 1 newly registered metric after preparing a snapshot of 8 names.
- Checkpoint registration distributes distinct metric IDs across 256 ordinal shards.
- Pending-name preparation with 4 execution threads inspects at most 2048 names before publishing its first result.
- Reading 1 metric for write leaves space for 17 live points without a second data allocation.

## Store synchronization

- Sync verification halves physical reads for 4 named windows that resolve to 2 distinct ranges.
- Full-history verification with 500 names and 3 sparse mismatches makes 3 point-fetch calls instead of 7.
- Full-history verification with 4 names and omitted donor digests reads only 2 target digests and 2 target point sets.
- A sync copy of 17 missing names overlaps at least 2 and at most 4 waves.
- Standalone READY reads 4 single-name policy batches concurrently while applying the results in catalog order.
- Scoped sync discovery overlaps at least 2 and at most 4 bounded metadata batches.
- Window verification reads target points for only 1 of 2 names when just that name has a mismatch.
- Full-history verification makes 0 point reads when compatible digests agree across versions.
- Full-history verification makes 0 additional point fetches for equal history on digest-capable peers.
- Full-history verification requests the legacy target digest only 1 time after negotiation.
- A fully covered native resume stream reads 0 plan rows.
- Native window replay reports exhaustion at its configured limit of 3 failures and does not report it twice.
- A sync window selection opens 2 independent donor pins concurrently.
- Sync windows with matching legacy digests make 0 target point reads.
- Sync expiration evidence for 34 batches uses at most 24 requests concurrently and at most 128 names per request.
- Sparse downsizing reconciliation transfers 100 changed names in at most 3 pulls after a lost retirement response.
- A 64 MiB full-history verification budget admits 145 names for 4 stores and 3600 one-second slots.
- A clean redo batch records its receipt without taking the history mutex even with 1 older scope present.
- A copy producer reports 2 oversized names locally and queues 0 of them for transfer.
- A donor advertising 24 export slots gets at most 15 concurrent window selections, leaving 1 usable slot for pulls.
- A running sync adopts a 200-byte-per-second ceiling on its first 5-second rate poll without restarting.
- A single fixed-catalog restart recovery uses 1 inode for both the original and recovery union catalogs.
- A sync copy with no transfer overrides has a 30-minute stall timeout and a 16 MiB batch budget.
- A sync with no flags requests 64 streams, publishes progress every 60 seconds and runs 0 READY passes.
- A truncated 10000-name catalog page retries at the same cursor with a 5000-name cap and reuses that cap.
- A window-only sync copies 0 points at the exclusive end of the window and creates 0 metrics with only out-of-window points.
- After 1 observed restart, a bound READY recovery verifies only the observed gap and runs 0 full-history passes.
- After 2 legacy request-body timeout responses for 3 metadata names, the retry completes in 5 requests.
- An export cut after 3 of 4 records revalidates the complete prefix together, using 3 requests in all.
- An operation gets one 10-minute verification read budget while the parent can still admit another read.
- An oversized single metric waits for its adaptive byte budget to grow from 1 to 2 to 4 MiB.
- Both the sync copy probe and fill inherit a 16 MiB byte budget and an 80-second idle timeout.
- Copy response headers have a 90-second deadline floor and at least 30 seconds of slack over the idle timeout.
- Failed 7-name metadata requests halve to 3 then 1 and keep the learned limit on the affected store only.
- Four native window range workers start 4 ranges before any range finishes and do not take a fifth.
- Full-history sum negotiation makes 0 digest-only comparisons when the donor and target bounds differ by 1 archive step.
- Full-history verification of 1 name with matching legacy donor and target digests makes 0 point reads.
- Full-history verification of 500 names requests exactly 4 digest batches for 4 stores despite a smaller point-read budget.
- Legacy verification replay starts 3 reads with 3 copy streams, or 2 reads with a 2-stream verification budget, before releasing the first read.
- Membership of resumed legacy waves uses 1 bit per candidate, rounded to a 64-bit word.
- Overlapping copy windows share 1 union interval without joining disjoint ranges.
- Redo history indexes ordinals in 4096-name blocks and keeps ranges spanning more than 1024 blocks in 1 wide entry.
- Refreshing 1200 pending names makes 3 requests, each bounded by 500 names and 64 KiB of export data.
- Reopening 64 represented wave journals with 512 extra source rows needs at most 16 extra allocations.
- Replay of 262144 duplicate redo ranges allocates less than 8 MiB of merge scratch.
- Restart recovery issues 0 point or digest reads outside its 480-second gap.
- Resuming with an implicit 2-stream verification budget still gives a donor 8 copy streams when it advertises 8 slots and the target advertises 16.
- Resuming verification after live writes to 2 completed names repeats 0 completed backend comparisons.
- Retention precheck starts 2 workers and makes 2 metadata reads for the 2 unchecked names after resume.
- Sync journal replay uses a worker budget of 4 at 4 execution threads and caps it at 32.
- Target ingest admits 0 waiting sync batches at 75% and releases all 16 below 60% fill.
- Terminal union verification rereads 0 of the 7 completed current-round names.
- The cache governor halves an 8 MiB/s copy ceiling at 75% fill and blocks admission at 95% fill.
- The second finish-first verification pass checks just the 1 name selected for repair.
- Two reruns of a finished READY attestation make 0 backend data calls.
- Two window batches borrow the same validated donor session until its 15-minute pin expires.
- A sync CLI shares its 8-stream budget across phases, while the verifier honors an internal 3-stream override.
- When 1 of 2 legacy copy names already has a receipt, a window resume imports only 1 name and a second resume imports 0.
- Window verification starts 3 digest reads together for 2 donors and 1 target.
- Window verification without digest support starts 3 point reads together for 2 donors and 1 target.
- With 1 donor export slot, 0 queued window selections reach the donor.
- With 4 streams and 2 donors, native window copy overlaps 2 disjoint groups while their imports are blocked.
- Within a verification batch an absence-probe digest is requested at most 1 time per store, name and range.

## Prometheus owner

- Closing the Prometheus owner releases its root lock while 1 duplicate descriptor is still open.
- Managed compact expiry discovery reads 0 archive body bytes from the primary and mirror for an already verified generation.
- Retiring 1000 compact journal objects uses 1 bulk delete and 3 listings without individual object probes.
- A warm compact writer restoring a retained base makes 0 remote body reads for that base.
- The journal collector buffers a second group of 2 requests while the first group is held by the consumer.
- A verified compact replacement retires all 4 objects of an unheld child while preserving its held sibling.
- Restart after losing both compact closure receipts reads 0 retained mirror sample or index bodies when checksums match.
- A checksummed compact mirror commit reads 0 sample bodies while checking retained sample identities.
- An empty managed compact expiry tick needs 3 listings and 0 archive HEADs or body reads across both endpoints.
- An unfinished two-seal compact archive makes 0 changes to the mirror inventory before its replacement is finalized.
- One ready proof sweep deletes all 8 eligible journal and checkpoint objects after hold release and grace.
- An opt-in compact mirror copy puts sample objects in Glacier Instant Retrieval and writes 0 metadata objects into that tier.
- A repeated compact checkpoint verifies all 4 retained archive objects by checksum with 0 archive body GETs.
- Managed compaction leaves 0 superseded roots and 0 covered seal-cache bytes even with generation expiry disabled.
- Managed compact expiry replaces the compact root without absorbing 1 live checkpoint and 1 journal group.
- Retiring 2 compact-covered loose seals reissues only 1 unconfirmed slot delete and does not delete the loose suffix.
- A 1-byte writer seal cache retains 0 bytes of an oversized remotely durable seal and only the latest checkpoint.
- Overlapped journal compression recycles 2 raw buffers across admitted requests.
- A group prepares 1 immutable head while its journal write is blocked and publishes 0 heads before the receipt.
- A 400 ms journal collection window groups 21 requests that arrive in order before it expires.
- Recovery dispatches the first 4 jobs together with 4 execution threads even when all 4 jobs block.
- An unchanged wide scalar request reuses 1 speculative compressed payload during admission.
- Compaction of a retired owner checkpoint retains its digest and leaves 0 derived query index files.
- A late sample above its series high water probes 0 writable sources and still checks the archived prefix.
- The fifth unordered timestamp lookup over 9 pending points builds 1 index and indexes only the appended suffix thereafter.
- Recovery after 3 sealed writes and 1 unsealed write reuses the valid sealed checkpoint without rewriting its prefix.

## Store maintenance

- Archive anchor preparation uses exactly 8 workers when configured for 8 and returns rows in request order.
- Transfer admission defaults to a 0-byte compaction-debt threshold, which disables debt-only pauses.
- The authenticated sidecar maintenance endpoint rejects a batch of 10001 metrics before starting maintenance.
- One staged reconciliation verification checks all 3 copied metrics in a single request.

## Persister

- A late write reserves 1 metric name and leaves the same stripe available to another name.
- Downsize pauses on the third consecutive write-latency breach and keeps a 2 ms floor on quiet devices.
- Downsize guards hold at 98% of either the disk-write or directional NIC capacity.
- A continuation block that fits in 1 point group opens 0 group iterators.
- Repeated read-only access to a classic group uses 1 point lookup and reuses the decoded block.
- In-place rollup and sidecar corrections use at most 50% of the key writes of full rewrites in the continuation fixtures.
- Import-time sidecar folding writes at most 100% of the bytes written by deferring the fold to the first update in the sidecar fixture.
- Classic re-anchoring defaults to 50 repairs per second with a maximum deferral of 30 minutes.
- A re-anchor pacer set to 20 repairs per second grants at most 100 repairs plus its burst allowance in 5 seconds.
- Continuation updates of 34 or 54 regular points use at most 8 store writes in the small-batch fixture.
- The sealed-point decoder retains at most 8 idle scratch buffers.
- Fetching a dense 1,024-slot classic archive uses 1 group range scan.
- A warm continuation scratch arena for up to 64 decoded blocks and 2 manifests makes 0 heap allocations per attempt.
- A classic rollup update saves at least 1 fresh lookup by reusing group probes.
- Reading the same missing continuation group twice makes 1 store lookup.
- Appending to a partial continuation group saves 1 store read compared with the legacy path.
- Each of 5 classic snapshot fetch windows uses at least 1 shared point-group probe.
- Resolving a classic reference without an override routes 2 key checks through the shared snapshot probe.
- A sample of 256 metric names in one cache shard uses at least 128 persister locks.
- By default, shared-store expiration checks every hour, scans up to 100,000 names per second and deletes up to 100 names per second with 8 workers.
- Legacy out-of-order compaction defaults to 5 compactions per second at a 64 KiB sidecar size threshold, with point-based batching off.
- Classic shared-store fetches enable reuse of 1 iterator for the read view by default.
- Under sustained backlog growth after handoff, automatic writeout raises its target within 10 minutes despite a 30-minute fill window.
- A persister with a fixed 13,700-update limit takes 0 ordinary throttle permits while backlogged.
- Automatic writeout funds at least 1,440 updates per second for the replay-only fixture unless capped lower.
- A restart budget of 2 CPUs and a steady rate of 100 updates per second allows 300 updates per second independently of the normal cap.
- Sampling the writeout state for an automatic settings reload holds 0 locks shared with rate readers.
- Lowering the live conversion I/O limit from 2 slots to 1 grants no additional slot until both existing holders release.
- Automatic restart CPU admission reserves 3 times the larger of the sampled and saved writeout rates without a second token limiter.
- Warm-first recovery with 2 writers starts 2 independent writeout queue readers.
- A read latency spike without a confirmed writeout probe causes 0 reductions to the automatic writeout limit.
- After restart, a live demand floor of 4,000 updates per second still applies to the automatic rate.
- A write-lag observation publishes 0 counts if interrupted before the last of 256 points and all 256 on completion.
- Recording persister batch stages with worker-owned scratch makes 0 heap allocations per batch.
- Merging 1 compatible classic transfer into an existing classic metric uses the in-place path without a full restore.
- Summing a sparse compressed archive with 100,000 slots allocates less than 512 KiB on the Go heap.
- A point-read scan of 4 immutable classic groups reuses 1 decoded group buffer.
- Warm writeout reservations use 256 independent lock shards and reject a second claim for an already reserved metric.
- A sealed-group read for 1 timestamp decodes 1 of the fixture's 3 groups when time pruning is enabled.
- An opt-in cold-pack sweep seals 1 stopped 64-point native tail and rewrites 0 blocks on the next sweep.

## Replica backfill

- Replica backfill confirmation halves the shared write rate on throttling down to a floor of 1 point per second.

## Shared store configuration

- The shared store defaults to 64 MiB between table syncs, 10 Bloom filter bits per key, packed metadata, and restart CPU headroom of 1.5.
- Canonical validation of a dense 128-slot point run makes 0 heap allocations.
- Deduplicating 32 transferred points for a 1,048,576-slot archive makes 0 heap allocations with warm scratch.
- An archive-anchor repair racing a foreground write on every attempt tries at most 4 plans.

## Prometheus parts

- A retained compact generation with verified content tags uses 1 LIST without per-object HEADs or body GETs.
- A retirement proof for 7 checksummed objects uses 7 HEADs and 0 body GETs.
- An unchanged compact closure receipt checks 16 object identities with 0 body GETs.
- Recovery warms 19 recent checkpoint indexes and opens 0 indexes outside the two-hour window in a fixture with 20 seals.
- Sealing a published scalar head reuses 1 immutable row payload without rebuilding it from the journal batch.
- A sealed late timestamp sequence of 64 evenly spaced samples uses fewer than 128 bytes of metadata.
- Probing 4 timestamps in one series seeks its row once, with 2 label accesses for a one-row source.
- A writable index of 4 series with two label layouts stores 2 shared layouts and one value ID per label.

## Buckyd

- A transfer digest of a bounded window uses 1 range fetch and 0 full snapshot reads per metric.
- Buckyd defaults to a 160 MiB transfer body limit.
- Buckyd limits HTTP header reads to 10 seconds.

## Restart CPU

- A checkpoint using 1 core drops to 0.25 cores under CPU pressure when writeout falls below its floor.
- The restart process gauge reports 10.7 CPU seconds over the 1-second busy-then-quiet fixture.

## Prometheus ingestion

- The Prometheus receiver admits 32 concurrent write requests by default across remote write and OTLP.
- The Prometheus receiver admits at most 6 concurrent 16-byte reservations with a 96-byte write budget.
- Wide Prometheus remote writes use 128 KiB per decode shard with at most 4 shards.
- Prometheus S3 journal batching defaults to 32 MiB and allows a window of at most 5 seconds and a budget of at most 256 MiB.
- One pinned Prometheus Select does not block publication of the next writable head or see its new sample.
- The direct OTLP gauge decoder groups 420 points with reordered attributes into 140 series without falling back to the generic converter.
- The direct OTLP gauge decoder handles 2 points with 4 configured resource promotions without falling back to the generic converter.
- Checking 8 duplicate late samples in one writable Prometheus series takes 0 warmed heap allocations.
- A tenant write bucket with a 3-item burst rejects 4 items and admits 3 without waiting.
- With an S3 journal PUT stalled, the owner collects 2 requests for the next group before acknowledging the first.
- S3 intake writes 1 journal object per acknowledgment and updates the owner only on the first of 2 acknowledgments.
- A scalar remote write reuses the 2 validated label-name slots at the same sorted positions.
- After 16 scalar series, copying the next sample into a request-owned point span takes 0 heap allocations.

## Prometheus ruler

- The Prometheus ruler sends 2,001 small recording-rule samples in 1 request with its default batch limits.
- The Prometheus ruler keeps each write batch within a configured 180-byte limit.

## Prometheus Select

- Prometheus history Select spills staged rows at 128 rows or 64 KiB.
- A stalled Prometheus history Select retains 64 KiB of its shared memory budget until the response write finishes.
- Eight concurrent Prometheus history Selects reach response writes without exclusive admission under a 2 MiB shared memory budget.
- A flat grouped increase Select returns its 80 evaluation points in 1 XOR chunk instead of a dense sample slice.
- A flat grouped extrema Select returns each compact group in 1 XOR chunk with no dense sample slice.
- An encoded Prometheus history Select across 3 overlapping blocks returns 0 eagerly materialized sample slices.
- A streamed Prometheus history merge borrows at most 1 row per overlapping block.
- A grouped Prometheus range stream stops reading after 1 row when the consumer rejects it.
- Decoding a Prometheus Select request with 8 matchers takes at most 12 heap allocations.
- Evaluating 32 Prometheus sum ranges in one group takes at most 32 heap allocations.
- A primed Prometheus history cache accepts 1 immutable read before cutover and accepts 0 reads crossing cutover.
- The first Select response write starts a 100-millisecond write budget even after 1 second of query work.
- Streaming Select renews its 100-millisecond deadline on each of 3 writes, without extending the request deadline.
- Prepared Select advertises the exact decoded wire byte count for all 3 encodings: identity, gzip and zstd.
- An in-process grouped range response carries 0 signatures while its wire counterpart is signed.
- A warm live cardinality lookup for 3 of 12,003 series makes at most 32 cancellation checks instead of visiting the whole head.
- Reusing a 256-cell dense aggregate grid takes 0 backing-array allocations after warmup.
- Two overlapping zero-increase runs covering 100 evaluation cells keep 0 dense group cells before encoding.
- A constant 256-point in-process extrema group retains at most 128 encoded bytes and no typed sample backing array.
- The select wire accepts frames no larger than 256 MiB.
- Prometheus Select reads at most 1 MiB plus 1 byte to reject an oversized request body.
- Range pushdown falls back when rate annotation names would exceed 8 KiB of response headers.
- The sealed select fixture accepts limits of 3 series, 4 chunks and 9 samples but rejects reducing any one by 1.
- The sealed read cache retains at most its configured byte budget, charging 320 bytes per resident entry in addition to payload.
- A sealed read cache that shrinks from 257 entries to 1 also reduces its map high-water mark to 1.
- The sparse frame cache has a 32 MiB per-reader budget.
- Restarting a compact catalog with a writer seal cache retires 0 of its 1 recovered cached inputs outside the cache's own policy.

## Prometheus sealed reads

- Prometheus S3 seal lookahead keeps prefetch within 128 ranges and 8 MiB.
- Concurrent Prometheus queries for the same verified S3 range share 1 GET.
- The Prometheus sealed-frame reader fetches frames 0, 1, 4 and 9 through 43 in 3 S3 range GETs.
- With 8 logical processors and a 4-lane worker limit, a second local sealed Select gets 1 lane while the first holds 4.
- The Prometheus sealed matcher cache serves at least 6 hits from 3 cached entries in the repeated-matcher workload.
- A wide mapped Prometheus part reserves up to 2,048 decoded-label slots, or 256 with limited shared headroom.
- A mapped Prometheus part retains 1 decoded label entry when readers repeatedly select the same row.
- Concurrent readers of the same verified Prometheus frame share 1 cache fill.
- A Prometheus Select with room for 1 new decoded frame caches only 1 new frame across both shards.
- A 4-frame Prometheus decoded cache keeps 3 reused frames after a scan of 16 one-time frames.
- A Prometheus S3 mount with 2 GET slots opens its second seal without waiting for the first seal pin.
- A Prometheus Select over 2 cached intake seals makes 0 range GETs.
- Opening a Prometheus S3 publication with a verified frame table makes 0 whole-object GETs for its index and data.
- A sealed Prometheus Select makes 0 index range GETs for predicates excluded by the publication directory.
- Decoding a compact Prometheus float run into reusable point storage makes 0 heap allocations.
- Exact label-pair postings narrow a 5-row Prometheus mapped-index fixture to 3 candidates.
- A verified Prometheus S3 inventory retained across a restart requires 0 GETs for the fixture Select.
- A Prometheus reader requesting 7 cache shards with a 6 MiB frame budget uses 7 postings shards and 3 decoded-frame shards.
- The grouped Prometheus sealed index represents a shared 68-row label tuple without per-row columns.
- Appending 1 writable Prometheus seal reuses the preceding seal's cached selector postings.
- A pushed Prometheus sample range spanning 6 hours uses 0 background decode lanes.
- A single local Prometheus Select batch delivers its 1 pushed row with at most 14 heap allocations.
- A pushed Prometheus Select lane buffers at most 8,192 points across ordinary rows in a 512-row batch.
- A warmed verified Prometheus frame decoder borrows its output with 0 heap allocations.
- Reading a verified local Prometheus frame uses 1 positional read for its header and payload.
- A packed Prometheus scalar source run feeds 64 points through the float visitor without materializing a typed sample row.
- A verified legacy Prometheus packed chunk returns 64 samples without retaining a reconstructed XOR chunk.
- A single-chunk Prometheus packed index row reads 0 literal or duplicate metadata words when it uses run bounds.
- A 32-row Prometheus packed index group uses at most 384 bytes for runs and chunk bounds with one chunk per row.
- A 1,023-row Prometheus regex shortlist makes 0 label-value posting seeks.
- A 1,024-row Prometheus regex shortlist resolves 1 prefix posting despite 1,024 unrelated label values.
- A compact Prometheus packed chunk record omits the 32-byte legacy per-chunk digest.
- An ungrouped compact Prometheus mapped index stores symbol IDs in 3 bytes each.
- A Prometheus sparse lookahead batches 2 matching spans separated by more than the ordinary S3 range gap.
- Scanning a fully buffered Prometheus sparse row key copies 0 label bytes and takes 0 warmed heap allocations.
- A Prometheus mapped row with a known label position performs 0 label-name searches when the position still matches.

## Prometheus sealing

- Building and compacting an 8,192-row Prometheus seal index takes at most 1,024 heap allocations.
- Merging 3 Prometheus float seal inputs opens 0 of their deferred query indexes.
- Prometheus sealing combines 3 published batches of the same scalar series through the archive head merge path.
- A resumed 3-part Prometheus import reuses its 1 verified part without rebuilding the index image.
- A new Prometheus block import uses compact source format v2 by default.
- Opening 1 checkpointed Prometheus float seal reads no sealed rows into memory before the first query.
- A Prometheus float seal stores late samples in format 2 instead of the legacy format 1.
- Encoding a singleton Prometheus scalar sample into reserved storage takes 0 heap allocations.
- Merging repeated Prometheus float seal labels uses 1 label materialization per input row for heap comparisons.
- Adjacent Prometheus seal rows reuse 2 symbol IDs for an unchanged label pair without looking them up again.
- Prometheus intake indexes use the same compression level as Zstandard's fastest encoder across 2 frames.
- A warmed compressed Prometheus checkpoint reuses both buffers for a second index and takes at most 36 heap allocations.
- A batch Prometheus import holds 0 source chunk readers between batches when descriptors permit it.
- Compacting 2 closed Prometheus fragments for one block produces 1 replacement part.
- Sealing 1 published writable head reuses its label-key array instead of building a second array from the batch.
- Building 1 float head row from validated labels performs 0 canonical label decodes.
- A recovered owner answers its first Select from 1 recent seal without reopening that seal directory.
- A 1 MiB checkpoint image uses at most 128 KiB of heap allocation while encoding its already-owned payload.
- A retired local owner checkpoint stores a 64 KiB repetitive link in at most 1 KiB.

## Prometheus compact archives

- The Prometheus compact retirement verifier checks 28 dense journal keys with 2 S3 LIST calls and no HEAD calls.
- Prometheus compact publication reads back 0 object bodies when S3 acknowledges their checksums.
- Prometheus S3 publication reads back 0 bodies when a matching full-object checksum receipt is available.
- Prometheus compact proof retirement allows up to 1,000 keys in one delete page.
- A Prometheus compact proof sweep is bounded by 16,384 transitions and 1 minute.
- A Prometheus compact mirror projects only the first of 3 generations when generation 2 is not finalized.
- A full Prometheus compact proof registry packs 1 pair and stays at 64 entries after publication.
- Prometheus compact expiry keeps 1 live suffix generation when it omits 2 covered generations.
- Retained Prometheus catalog expiry removes the 1 generation below the retention bound and keeps the 1 newer generation.
- Prometheus catalog coverage retires all 5 payload objects of a covered seal after grace.
- Prometheus intake reclaim leaves 0 marked retired proof objects after grace.
- Compact sample tiering maps 1 opt-in storage class, GLACIER_IR, and otherwise leaves the storage class unset.
- A 41-second startup wait for the catalog fence expires exactly at its deadline.
- A catalog fence with a 5-second request timeout allows a startup retry delay of at most 41 seconds.

## Mimir history

- Mimir history downloads index sections in ranges of up to 128 MiB.
- The Mimir lookup cache holds the repeated visit fixture to 4 series reads and 2 postings reads.
- Concurrent first queries to the same uncached Mimir history block share 1 open.
- Mimir history overlaps block opens during Select without exceeding the fixture's 2 open slots.
- A repeated Mimir series batch served by retained disk pages makes 0 additional index GETs.
- Reopening the Mimir disk page cache serves a retained index page with 0 S3 index GETs.
- Reopening Mimir history with 1 verified index-section sidecar makes 0 additional index GETs to look up the metric name.
- The Mimir postings sidecar stores the mixed-entropy fixture in fewer bytes than 1 raw copy of its postings table.
- Concurrent Mimir disk-page writers fill a 2-page cache without retaining extra pages or reservations.
- Mimir discovery fetches metadata for 3 blocks at once when scanning 7 blocks with a 3-worker limit.
- Mimir uses the exact-postings intersection when 2 candidates fit the limit and falls back when the limit is 1.
- A Mimir S3 chunk segment opens with 1 eight-byte range GET and no HEAD.
- Mimir history waits 1 second after publication before background warming.
- The Mimir S3 sparse header cache accepts configured budgets up to 1 TiB.
- A history mount with a 1-second refresh interval publishes no changed inventory before the first tick and publishes it on that tick.
- Restoring 8,192 retained Mimir disk pages starts 2 metadata workers when 2 logical processors are available.
- A mounted index with 65 values retains 3 four-byte posting anchor offsets for the label and no copied anchor values.
- Cold mount with 1 advertised native Mimir sparse header makes 0 raw index scan requests.
- The default 32-sampling Mimir sparse header reads its gzip header exactly 1 time.
- Mimir streams a sparse header field larger than 64 MiB when it fits the index-derived bound.
- A finite same-label intersection of 3 values with 2 exclusions opens only 1 candidate postings list.
- A sparse regex postings scan stops at 4 MiB of measured postings instead of opening the remaining lists.
- An interrupted sparse history lookup caches 0 candidate postings, and a complete lookup retains only its 1 verified reference.
- A repeated Mimir sparse symbol lookup takes 0 heap allocations after the first decode.
- Mimir starts 1 background index-sections materialization without waiting for its first checksum read.

## Memory and runtime

- The default Go memory limit is 50% of detected available memory when neither an explicit budget nor `GOMEMLIMIT` is set.
- An explicit memory budget assigns 70% to Go and 13% each to the shared-store block and metadata caches.
- With a 512 GiB memory budget input and no point-size override, automatic write-cache sizing allows 27,487,790,694 points.
- Automatic compaction allows 1 worker per 6 CPUs, with a minimum of 4 and a maximum of 64 workers.
- Automatic compaction pacing defaults to 2 times the modeled rate and a 1-hour warm-up.
- The shared store defaults to a 1-second WAL sync interval.
- Time-bucket relayout defaults to reclaiming space after each 32 GiB of converted data.
- Time-bucket relayout uses 1 worker by default.
- Time-bucket relayout defaults to at least 200 GiB free and at most 32 GiB of compaction debt.
- Native combine defaults to 2 workers and 2 GiB of scratch memory when memory detection is unavailable.
- The shared store defaults to 1 concurrent native import.
- Automatic native export allows up to 16 streams, at 1 per 8 execution threads and 17 GiB of scratch headroom per stream.
- Buckyd defaults to 2 concurrent maintenance requests and 8 maintenance workers.
- Opt-in cold packing defaults to 1 worker, 1 MiB/s, 2% of a CPU, 1 GiB of minimum free space, and 1 hour between sweeps.
- The default mutex profile samples 1 in 10,000 contention events.
- Submitting a warm burst of 64 startup capture records makes 0 heap allocations per record.
- Incremental migration reuses 1 free-space probe for admissions within 100 milliseconds.
- Capture capacity conversion saturates at 9,223,372,036,854,775,807 bytes rather than wrapping to a negative budget.
- Reloading an unchanged 120-second phase CPU sampling interval keeps the existing sampler.

## Write cache

- The compact write cache encodes 100 equal points spaced 1 minute apart in at most 40 bytes.
- With an 8-point minimum batch, 100 new single-point series trigger no extra queue build before the writeout deadline.
- By default, scanning a writeout shard with 400 ready metrics yields between regions instead of scanning the shard in 1 pass.
- Planning writeout for 4,096 deferred metrics retains scratch for at most 1,024 entries.
- A warm point batch for resident long metric names makes 0 heap allocations.
- Looking up a resident long name from plaintext bytes makes 0 heap allocations.
- A write-cache item uses 216 bytes of bookkeeping on 64-bit platforms before optional state and points.
- Resolving a resident stream name takes 0 write-cache shard locks.
- Estimating recovery admission cost from borrowed metric bytes makes 0 heap allocations for resident and absent names.
- Resolving a resident recovery name from borrowed bytes makes 0 heap allocations.
- A write-cache insert that starts incremental rehashing scans 64 slots.
- A write-cache table with 1,024 slots does not grow until the 641st live item is admitted.
- A warm writeout scan skips all 4 regions in one lock visit when their deadlines are still in the future.
- A newly queued ordinary metric retains 0 recovery identity objects before one is needed.
- Draining a 200-metric write-cache burst leaves 0 item-map slots and at most 64 in-flight slots.
- Both cache dump formats allow 1 concurrent reader of the same shard while writing a record.
- The binary cache dump makes 1 write per metric record for 8 three-point series.
- Restart writeout reserves 1 attempt in 4 for batches of at least 384 points and averages at least 249 points per update in the mixed-load fixture.
- Draining a full 131,072-point journal staging shard admits its 7 blocked points with 0 journal drops.
- A rejected insert into a 4,096-slot table charges the extra prepared rehash storage before accepting any points.
- A two-name point batch admits its first point before acquiring any lock for the second name.
- A resident plaintext name accepts 64 single-point appends with 0 heap allocations in warmed point storage.
- The default cache has 1,024 shards and allocates 0 recent-name maps until cache scanning is enabled.
- The cache preserves a configured limit of 8,589,934,609 points without truncation.
- Read-mostly cache settings and the hot queue counters are separated by at least 128 bytes.
- Pending recovery tracks confirmations in 64 independently locked partitions.
- A second 1,024-metric writeout plan reuses 1 scratch array and retains 0 metric names in it.
- A warmed 1,024-name writeout plan allocates at most 8 heap objects rather than one per candidate.
- An empty writeout queue makes 0 additional builds in 99 milliseconds after its first build.
- Dispatching 4 ready names immediately after a writeout refresh makes 0 extra queue builds.
- Reading cache point, metric and in-flight counts takes 0 locks on a shard held by a writer.
- Appending 1 point through a resident stream identity needs no numeric slot hint when the direct item is bound.
- A warm point reference appends 1 point without probing the item map by name.
- A 256-second window of writeout deadlines uses 1 counter page and 0 tree nodes.
- With cache batching enabled, an empty-slot miss invalidates 4 deadline summaries without probing beyond that slot.
- After 1 successful realtime notification, a popped and reinserted name generates 0 duplicate notifications in the filtered channel.
- A realtime Bloom filter sized for 10,000 names admits at most 10 false positives across 10,000 distinct nonmembers in the filter fixture.
- Eight known names preseeded in the realtime filter make 0 catalogue lookups and 0 index notifications on admission.
- Popping 1 queued metric removes all its point-buffer bytes from published queued storage before confirmation.
- An accepted point diverted to the text recovery log makes 1 sink write without acquiring its cache shard lock.
- A full 1-slot realtime channel never blocks point admission and retries the notification once space returns.
- Capture reservation exhaustion leaves a 1-point batch deferred until the cache occupancy ceiling blocks recovery.
- During startup capture, the first 3 of 4 dispatches choose available batches of at least 384 points over a thin batch.
- With a 6-point cache limit and available recovery memory, pending recovery admits 5 saved points without a half-cache stall.
- With a full 1-point cache, pending recovery does not wait for capacity for either of 2 already claimed metrics.
- Two recovered points from the same stream reuse 1 queued source hint for the earliest record until writeout.
- Dropping the last of 2 restored metrics leaves 0 outstanding batches to pin the checkpoint.
- Splitting a 2-name pending checkpoint into up to 7 segments writes the unclaimed name exactly once and the claimed name 0 times.
- Restarting from any of the 3 checkpoint formats shifts the next phased writeout deadline by 0 seconds.
- Restoring a point with an arrival 1 hour older than its resident batch makes that metric ready in the next queue build.
- A restored 1-point batch with known arrival and no durable journal is ready immediately even with paced batching enabled.
- A restart plan with 2 warm and 2 cold names schedules both warm names first and keeps age order within each group.
- With a warm name replenished on every refresh, writeout drains 8 cold names in at most 40 attempts.
- With a warm name replenished on every recovery refresh, writeout drains 8 saved names in at most 40 attempts.
- Two overlapping writeout plans spend 0 admissions on a name already consumed.
- The default Carbonlink read timeout is 30 seconds.
- Reading a queued 64-point batch allocates at most 1 heap object for the decoded points and does not copy the encoded prefix.
- Between scrapes, live input receipts publish once every 64 single-point appends on a shard.
- The write cache admits a 4,096-byte metric name and retains 0 points for a 4,097-byte name.
- A replacement writeout queue blocked on admission leaves 1 eligible cold metric writable from the old queue.
- After collecting 2 newly cached names, a second collection returns 0 unchanged names.
- A read of 1 saved point succeeds before the pending recovery item has been claimed for writeout.
- Sorted writeout serves the earlier of 2 nonempty metrics before the longer series.
- A recovery drain visits 2 metrics in key order instead of timestamp order without reordering each metric's points.
- Capture replay reserves 0 extra name bytes for an active metric and 1,024 bytes plus the name length for a missing metric.
- With 1 captured point for a name refused by creation quota, shutdown writes 0 records for that name to the WAL.
- Cache statistics report the size of 1 busy shard without waiting for its writer to release the lock.

## Carbonserver

- A render for 12 metrics makes 1 fetch per metric with at most 3 concurrent fetches when configured for 3 workers.
- Checking whether a metric exists in a mapped index snapshot makes 0 heap allocations.
- Building an FST for the long-path scan fixture makes at most 32 heap allocations per key.
- With canonical keys enabled, 2 equivalent render requests share 1 cache entry without changing the response bytes.
- The opt-in render range cache defaults to a 64 MiB budget and a 30-minute mutable window.
- Render range admission stays within 64 MiB and allocates nothing for an already covered prefix or a rejected oversized admission.
- The 600-second compressible render fixture occupies less than 50% of its original payload size in the gzip query cache.
- Repeated admissions for a stored metric use 1 immutable catalogue lookup across 8 points.
- A snapshot of 48 million records reserves 64 Mi memo slots and caps the name arena at 2.5 GiB, with both allocated lazily.
- An unchanged quota denial reuses the immutable path after 2 rejections without bypassing live quota checks.
- A compiled glob state uses at most 40 bytes for the character set covering 256 byte values and the epsilon transition.
- Publishing a rebuilt mapped catalog waits 1 full scan interval before the next scheduled scan.
- Publishing the initial saved index with 1 pending quota tick leaves 0 ticks for a duplicate traversal.
- The render response buffer allows 1 slot for a single metric and at most 1,000 slots for a wide glob.
- The example Graphite HTTP request timeout is 60 seconds.
- Three notifications for the same index name before acknowledgement yield 1 queued item.
- With a saved index, the parallel Whisper scan defaults to 1 worker per 4 execution threads, between 2 and 16 workers.
- In the unchanged-tree fixture, the 4-worker index scan lists at most 1 directory per work range.
- A namespace limited to 159 million points folds 1,024 points at a time into its shared throughput counter.
- Five admissions of one metric use the supplied hashes to reach 3 throughput stripes, including the stripe for hash zero.
- A newly imported metric queues 1 realtime discovery item without requiring a catalog scan.
- Validating a 4 MiB mapped snapshot file allocates less than 1 MiB on the Go heap.
- A snapshot retains row hashes for at most 4 namespace prefixes and reuses them on repeated requests.
- Namespace hashing splits at 1 million rows and allows 1 worker per 2 execution threads, between 1 and 8 workers.
- Namespace hash requests read at most 16 MiB plus 1 byte to reject an oversized namespace list.
- Privately building the 256-metric shared-directory trie takes at most 5 heap allocations per metric.
- The initial Whisper walk inserts 1 file into the private trie and stages 0 paths.
- The second private trie insertion under a shared 3-component directory resumes below that prefix.
- Counting 1 file in the private startup trie takes 0 post-build node walks.
- Two identical fresh native renders in one storage second use 1 cached result.
- Two native finds against an empty classic trie reuse 1 expanded glob result.
- A cache-resident admission or a throughput denial performs 0 directory lookups.
- A 10-minute cache-only window at a 60-second archive step materializes 10 slots.
- A saved index publishes 1 readable generation while the startup scan gate is still closed.
- Unlimited throughput allows admission with 0 reads from the usage recorder.
- Two distinct render aliases use 2 cache keys in both key modes.
- Enumerating 256 mapped metrics into a preallocated result makes at most 80 heap allocations.
- A filled query-cache item takes 0 pending-query locks to read.
- A query-cache budget of 1 MiB holds one 768 KiB entry but not two.
- With real-time indexing enabled, 2 notifications for one metric occupy 1 pending slot.
- A quota reloaded with throughput set to 0 removes its recorder and contributes 0 to throughput lookup depth.
- Points rejected by an enforced child quota add 0 points to its parent counter.
- Starting with the trie disabled publishes 0 saved trie generations.
- Two identical streaming renders use 1 fetch per metric with the query cache enabled.
- A cached gRPC render of 101 series uses at most 100 response slots.
- A stored series fetch calls the point cache 1 time.
- Rotating throughput usage publishes 1 new recorder without resetting the retired recorder in place.
- Two negative HTTP finds reuse 1 encoded result and 1 expansion, in separate caches.
- Two negative gRPC finds populate 1 response cache entry and report 1 response cache hit.
- A 1-second discovery override expires a cached miss before the ordinary 300-second entry.
- Two identical sealed Prometheus Selects at the same generation return 1 reusable cache version.
- One sparse metadata request returns the 1 present series without splitting the request.
- The gRPC stream and connection initial flow-control windows are both 4 MiB.
- With no fetch-worker override and 2 execution threads, a render uses 4 fetch workers.
- Overlaying 2 cached points on a stored response makes 0 heap allocations for intermediate slots.
- A quota directory walk reserves space for 32 directory pointers before growing.
- A trigram scan retains 0 per-file detail records when internal statistics are disabled.
- A derivative glob state occupies at most 64 bytes on 64-bit platforms without a per-byte transition table.
- A compact trie node occupies at most 56 bytes on 64-bit platforms and shares its empty child header before insertion.
- Opening a saved Whisper-root generation under the shared store needs 0 filesystem scans.
- Adding a verified checkpoint-only name takes 0 mapped membership probes.
- Reading 1 warmed binary catalogue row can borrow the decoder's path buffer without a heap allocation.
- One mapped metric supplies 1 row hash shared by different namespace selections.
- A snapshot retains at most 2 assembled namespace lists per prefix.
- An overlay of 65,536 rows can use 2 independent gzip members, while 65,535 rows use 1.
- Bootstrapping mapped rows from an ordered version 2 catalogue leaves the source unchanged and needs 0 Whisper walks.
- Quota refresh for 64 unconfigured overlay namespaces retains 1 usage total and 1 read total.
- Checking 2 sibling overlay namespaces with a long shared parent makes at most 75% of the allocations of independent lookups.
- Mapped listings with at least 1,000,000 rows use at most 4 listing workers, capped by execution threads.
- Opening a mapped index validates its 2 required files concurrently, plus the directory file when present.
- A disabled request log performs 0 structured field encodes.
- Unlimited throughput records points in their own shard out of 1,024 stripes, leaving the shared usage counter unchanged.
- Looking up a mapped admission and its directory prefixes makes 0 heap allocations with caller-provided directory scratch.
- Checking scan cancellation uses 2 separate nonblocking single-channel polls.
- A render without a worker override allows 2 fetch workers per execution thread.
- Repeating the same discovery request for 1 metric gives 1 cache miss and 1 hit for both find results and render globs.
- With streaming query caching enabled, 2 equivalent renders invoke the fetch callback once.
- With 1 catalog reconciliation blocked, migration completion still releases the next native receipt.
- A quota trim pass with a 2-delete budget removes at most 2 of 3 excess metrics.
- A trie limited to 15 creations per second rejects 15 further new metrics in the first second but does not throttle existing metrics.

## Receiver and points

- A stream decoder's predictor and caller slot use at most 33 bytes of dictionary backing storage per name, excluding name storage.
- Writing a 64-point binary record to a warmed buffer makes at most 1 heap allocation.
- A delayed soft throttle with a burst of 40 permits banks at most 40 permits after a 10-second stall.
- A soft throttle with a 1-permit burst stays within 1 permit of its configured per-second rate.
- The stream decoder makes 0 heap allocations for known metric names in the warmed dictionary fixture.
- Reading 1 plaintext metric line that fits in the TCP receive buffer makes 0 heap allocations.
- A plaintext TCP connection reading 1 line per second for 32 seconds sets its 2-minute deadline 2 times.
- Replaying a binary record with 2 points into a destination with enough capacity uses the existing backing array.
- A plaintext line with space and CRLF boundaries uses 0 generic trim calls and 0 heap allocations.
- Parsing the value and timestamp of 1 plaintext line creates 0 heap copies of the number fields.
- The framed receiver defaults to a maximum message size of 64 MiB.
- The stream encoder defaults to a 64 MiB peer dictionary limit and accepts explicit limits from 1 MiB to 1 GiB.
- A hard throttle with 4 permits emits 0 extra permits between refills and blocks rather than polling while idle.
- Plaintext gluing emits 2 chunks for 4 equal lines when each chunk has room for 2 lines.
- A 130-row stream run for 1 name reaches the cache in 3 calls with at most 64 points per call.
- Two consecutive flushes of 1 capture partition reuse the same acknowledgement channel.
- On one open stream, the first 1 point after the capture fence uses the dictionary sink and makes 0 fallback calls.
- A stream receiver defaults to an 8 MiB frame, a 64 MiB per-connection dictionary and a 3 GiB aggregate dictionary budget.
- The HTTP receiver defaults to a 64 MiB request body limit.

## Tags

- With a tag update interval of 2, 2 ordinary tag updates queue only 1 refresh and an immediate update still queues its own refresh.
- The default tag update interval refreshes 1 in every 100 ordinary tagged updates.

## Whisper I/O

- A ranked overwrite of a full 128-slot copy group needs 0 per-slot winner tables.
- A conflicting copy group retains at most 2 KiB for its 128 slot winners.
- Merging one missing point into the dense classic target decodes at most 2 target point groups.
- A 2-point indexed native window reads at most 2 classic point groups and patches only 1 group for a single correction.
- A 60-second indexed native window reads fewer compressed groups than the full 19,000-point history.
- Replaying an already persisted late point skips at least 1 unchanged compressed block plan.
- A cached sum of the sparse fixture, including clipped buckets, uses 0 point-group reads.
- The buffered classic snapshot reader probes each physical point group 1 time across adjacent reads within that group.
- A dense classic snapshot of 1,024 slots allocates fewer objects than the byte reader across its 8 point groups.
- The classic state cache uses 2 distinct point-group slots per archive, one for the base and one for the current group.
- A released snapshot lease retains at most 16 MiB of point buffers across its archives.
- A native union of 2 overlapping classic inputs copies at least 1 encoded block and materializes 0 point groups.
- Native copy validation keeps a 5-point classic tail as 1 encoded run with 0 reconstructed points.
- The 512-slot sparse copy fixture splits into 4 timestamp runs without retaining any decoded points.
- A 256-slot classic fetch allocates fewer objects than reconstructing 3,072 bytes of slot data.
- The 50,400-slot classic re-anchor fixture with 30,000 live points writes at most 4 point groups.
- A classic mutation proof for a single correction in a dense 1,024-slot archive reads fewer than 8 point groups.

## Buckyd and store copy

- Buckyd defaults to at least 128 concurrent transfers and grows to 1 transfer per CPU above that minimum.
- Store-copy defaults to the smaller advertised transfer limit, or 64 streams when neither endpoint advertises a limit.
- An archive-anchor maintenance request accepts at most 32 metric names.
- An archive-anchor maintenance request reads at most 128 KiB of JSON.

## Carbon

- Store maintenance waits for restart warm-up and pacing, with a 35-minute maximum wait.
- Without an automatic budget, the shared store defaults to a 256 MiB block cache and a 64 MiB memtable.
- The metric-store index refresh interval defaults to 30 seconds.
- Prometheus reader cache budgets warn above 85% of the Go memory limit.
- The daemon defaults to 0 for Buckyd's transfer concurrency, selecting its automatic cap.

## Lock sets

- A batch waiting on 1 of 2 mutation stripes leaves the other stripe available to independent writers.

## Downsize

- In the two-archive absence fixture, finding a recent metric needs only 1 digest probe on that source.
- Looking up metadata for 1 present and 3 absent series takes 1 replica request.

## Carbon configuration

- Reloading canonical render keys makes 2 equivalent target orders share 1 cache entry without restarting the listener.
- The default saved file list format is version 1; opting into version 2 retains per-file sizes and timestamps.
- The default glob and render limits are 10,000,000 and 1,000,000 metrics, respectively.
- By default, a periodic index refresh collects newly cached names from 0 write-cache shards.
- Cache dump shutdown launches 1 background sync before preparing the pending-read index and joins it before stopping input.
- The default write cache admits 1,000,000 points, uses the max writeout strategy and allocates 0 Bloom filter bits unless configured.
- A throughput quota of 12 points per minute allows 24 points in a 2-minute reporting interval.
- Carbonserver defaults its HTTP read, write and idle timeouts to 60 seconds each.
- Carbonserver defaults to a 300-second catalog scan interval and a max-globs setting of 100.
- Carbonserver enables find, glob and render caches by default, with a size setting of 0 MiB for each and streaming render caching off.
- Native sealed-group range pruning is off by default and can be enabled with 1 setting.
- Cold packing pauses at 64 MiB of compaction debt by default and does not repack native tails unless requested.

## Recovery

- Recovery record validation uses 262,144 records per range and at most 32 workers, capped by execution threads and range count.

## Capacity

- Series fetch latency quantizes a 66-millisecond sample with no more than 12.5% rounding error.

## Carbon startup and recovery

- Checking the 3 replay cancellation channels never enters a select that locks multiple channels.
- With 1 unfinished input tail, background checkpoint recovery stays gated until intake opens and the tail is ready.
- With 1 orphaned capture epoch, startup opens its capture receiver before opening storage, even without a handoff claim.
- Startup capture uses at most 64 shards, 4 MiB per reader and 2 MiB per appender, and budgets one quarter each of available memory and free disk.
- A nonpositive capture convergence margin imposes 0 time limits on continued intake.
- The direct capture fence waits at most 251 milliseconds for an unapplied reader frontier.
- An eligible capture must remain caught up for at least 5 seconds before switching to direct journalled input.
- With history replay still incomplete, a confirmed 1-record prefix is reclaimable without waiting for later history.
- Resuming a 120-point journal after a partial replay delivers each point to the apply callback only once across both passes.
- A 33-frame capture fixture with one repeated metric uses 2 admission checks, 2 cache calls and 2 cursor advances.
- With batch recovery disabled, 3 capture frames advance 3 physical cursors even for one repeated metric.
- Preparing 8 capture records for one ordinary metric resolves its recovery identity once and performs 0 separate name-price lookups.
- Capture append combines 8 records for one ordinary metric into 1 journal frame and 1 replay group.
- With 2 journal points and a cache limit of 1, startup performs 0 synchronous journal replays during capture.
- Replaying 2 tail metrics on 2 partitions allows either partition to progress while the other is blocked.
- The saved read index warmup is queued before the 1 ordered dump restore call.
- Pending recovery queues saved catalog warmup before the 1 wait for checkpoint verification.
- After 1 saved metric loads into cache, native copy need not wait for that metric to persist.
- The restart CPU allowance never drops below a configured 4-core floor, even when fresh history implies a smaller allowance.
- Mandatory restart writeout under CPU debt can use its measured floor; optional warming gets 0 grants while debt remains.
- Metadata checkpoint loading has a 10-minute deadline independent of catalog warming.
- Automatic catalog metadata warming uses 1 worker per 12 execution threads, with a minimum of 2 and a maximum of 16.
- Warming a batch of 8 stored catalog names and their revisions makes 0 SST Bloom filter probes.
- A 1-metric saved metadata checkpoint loads while writeout, prefetch or the measured writeout floor is under pressure.
- A diverted shutdown WAL writes a 64-point record in 1 write with 0 heap allocations after warmup.
- The shutdown WAL keeps intake open until the 1 cache dump sync completes.
- A predecessor keeps plaintext TCP handoff available for up to 20 seconds by default.
- With a 100-point cache limit, restart CPU sampling accepts 2 ordinary buffered points after restore but rejects a 77-point backlog.
