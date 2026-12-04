package carbon

import (
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/go-graphite/go-carbon/cache"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/stagetime"
	"github.com/go-graphite/go-carbon/internal/whisperio"
	"github.com/go-graphite/go-carbon/persister"
	whisper "github.com/go-graphite/go-whisper"
	"github.com/prometheus/client_golang/prometheus"
)

// migrationCollector exports file conversion progress and shared-store health,
// read from the live migration, store and persister at scrape time. Migration
// counters restart with each migration run; rate() and increase() handle that.
type migrationCollector struct {
	app     *App
	skipped atomic.Uint64
}

var migrationSkippedDesc = prometheus.NewDesc("migration_metrics_skipped_total", "Scrapes skipped because application lifecycle or migration state was busy; other collectors remain available.", nil, nil)

type metricSpec struct {
	desc           *prometheus.Desc
	kind           prometheus.ValueType
	store          bool // reported only when a shared store is open
	persister      bool // reported only when a persister runs
	backendWrites  bool // independent atomic backend counters, emitted before optional snapshots
	migrationState bool // requires the migration phase/failure mutex
	migration      bool // reported only while a migration run exists, including after it finished
	cache          bool // reported only when the write cache exists
	value          func(*migrationSnapshot) float64
}

type migrationSnapshot struct {
	orphanReclaim                         store.OnlineReclaimStatus
	sidecars                              store.SidecarInventory
	migration, running                    bool
	migrationStateBusy                    bool
	converted, points, reclaimed, resumed uint64
	skipped                               uint64
	inFlight, workers, maxWorkers         int
	failed, waitingForSpace               bool
	ioUsed, ioSlots                       int
	reclaimQueued                         int64
	reclaim                               persister.DeferredReclaimStats
	persister                             bool
	pebble, whisper                       persister.BackendWrites
	transferRequeued                      map[string]uint64
	batchFallbacks                        map[string]uint64
	nameTooLongDropped, nativeRejected    uint64
	committedPoints, writeDroppedPoints   uint64
	store                                 bool
	stats                                 storeStatsView
	workingReserved                       int64
	cache                                 bool
	cachePoints                           int64
	pendingRecovery                       cache.PendingRecoveryStats
	pendingRecoveryFailures               uint64
	cacheMetrics                          int32
	cacheBytes                            int64
	cachePointBytes                       int64
	realtimeIndexPending                  int
	recoveryWindow, recoveryRemaining     int64
	recoveryCeiling                       int64
	recoveryRejections                    uint64
	nameTooLongRejected                   uint64
	admission                             cache.AdmissionStats
	recoveryBlocked                       bool
	storeSnapshotAge                      float64
}

type storeStatsView struct {
	proof                                                                   store.ProofStats
	blockLoadCapacity, blockLoadsInProgress, blockLoadWaits                 int64
	readCapacity, readsInProgress, readsQueued                              int64
	coldPack                                                                store.ColdPackStats
	thaws                                                                   whisperio.ThawStats
	classicReanchors                                                        whisperio.ClassicReanchorStats
	classicReanchorPace                                                     whisperio.ClassicReanchorPaceStats
	ingestTables, ingestEntries, ingestBytes, ingestL0Bytes, ingestOverlaps uint64
	transferBatchCommits, transferBatchEntries, transferBatchBytes          uint64
	transferMergeAppended                                                   uint64
	transferMergeAppendedClassic                                            uint64
	transferMergeFallbacks                                                  map[string]uint64
	flushBytes, compactionWriteBytes, compactionReadBytes                   uint64
	diskBytes, compactionDebt, memTableBytes, walBytes                      uint64
	writeStalls                                                             uint64
	compactionRate, compactionPacerWaitNanos                                int64
	compactionPacerBytes                                                    uint64
	compactionPacerTargetRate                                               int64
	compactionPacerAuto, compactionPacerBypass                              bool
	compactionPacerBypasses                                                 map[string]uint64
	flushRate, flushPacerTargetRate, flushPacerWaitNanos                    int64
	flushPacerBytes                                                         uint64
	flushPacerAuto, flushPacerBypass                                        bool
	flushPacerBypasses                                                      map[string]uint64
	writeStallSeconds                                                       float64
	l0Files, l0Sublevels, compactionsInProgress                             int64
	cacheHits, cacheMisses                                                  uint64
	levelCompacted, levelRead                                               [7]uint64
	levelBytes                                                              [7]int64
	levelTargets                                                            [7]int64
	levelScores                                                             [7]float64
	relayout                                                                store.RelayoutStats
	rangeDeletes                                                            uint64
	invalidPoints                                                           uint64
	skippedBlockDeletes                                                     uint64
	unallocatedGroupSkips                                                   uint64
	compactOnceRunning                                                      bool
	purgeFound, purgeRemoved                                                uint64
	purgeRunning                                                            bool
	blockCacheBytes                                                         uint64
	tableCacheEntries                                                       int64
	stateCache                                                              store.StateCacheStats
	compactionKinds                                                         store.CompactionKinds
	fs                                                                      store.FSStats
	importFolds                                                             []importFoldCount
	fetch                                                                   store.FetchTimings
}

// importFoldCount is one result of whisperio's import sidecar folds.
type importFoldCount struct {
	result string
	count  uint64
}

// importSidecarFoldCounts snapshots the conversions' sidecar folds by result.
func importSidecarFoldCounts() []importFoldCount {
	counts := make([]importFoldCount, 0, len(whisper.InPlaceResults())+1)
	for _, result := range whisper.InPlaceResults() {
		counts = append(counts, importFoldCount{result.String(), whisperio.ImportSidecarFolds(result)})
	}
	return append(counts, importFoldCount{"error", whisperio.ImportSidecarFoldErrors()})
}

var migrationMetricSpecs = func() []metricSpec {
	spec := func(kind prometheus.ValueType, name, help string, v func(*migrationSnapshot) float64) metricSpec {
		return metricSpec{desc: prometheus.NewDesc(name, help, nil, nil), kind: kind, migrationState: name == "store_migration_running" || name == "store_migration_failed", store: strings.HasPrefix(name, "pebble_") || strings.HasPrefix(name, "store_") && !strings.HasPrefix(name, "store_migration_"), value: v}
	}
	counter := func(name, help string, v func(*migrationSnapshot) float64) metricSpec {
		return spec(prometheus.CounterValue, name, help, v)
	}
	gauge := func(name, help string, v func(*migrationSnapshot) float64) metricSpec {
		return spec(prometheus.GaugeValue, name, help, v)
	}
	b := func(v bool) float64 {
		if v {
			return 1
		}
		return 0
	}
	specs := []metricSpec{
		counter("pending_checkpoint_failures_total", "Pending checkpoint load, sync or retirement failures; recovery sources remain retained.", func(s *migrationSnapshot) float64 { return float64(s.pendingRecoveryFailures) }),

		gauge("store_orphan_reclaim_ids_swept", "ID/key-space pairs swept in the current durable job.", func(s *migrationSnapshot) float64 { return float64(s.orphanReclaim.SweptIDs) }),
		gauge("store_orphan_reclaim_ranges_deleted", "Range tombstones committed by the current durable job.", func(s *migrationSnapshot) float64 { return float64(s.orphanReclaim.RangesDeleted) }),
		gauge("store_orphan_reclaim_estimated_bytes", "Estimated orphan bytes visited by the current durable job.", func(s *migrationSnapshot) float64 { return float64(s.orphanReclaim.EstimatedBytes) }),
		gauge("store_orphan_reclaim_reclaimed_bytes", "Positive net store disk reduction observed during the current job; concurrent writes affect this value.", func(s *migrationSnapshot) float64 { return float64(s.orphanReclaim.ReclaimedBytes) }),
		gauge("store_orphan_reclaim_paused", "One when orphan reclamation yields to storage pressure.", func(s *migrationSnapshot) float64 {
			if s.orphanReclaim.State == "paused" {
				return 1
			}
			return 0
		}),
		gauge("store_orphan_reclaim_state", "Orphan job state: idle=0, running=1, paused=2, canceled=3, done=4.", func(s *migrationSnapshot) float64 {
			return float64(map[string]int{"running": 1, "paused": 2, "canceled": 3, "done": 4}[s.orphanReclaim.State])
		}),
		gauge("store_metrics_snapshot_age_seconds", "Age of the background Pebble/cache observation; grows if storage I/O stalls the sampler. Application counters remain live.", func(s *migrationSnapshot) float64 { return s.storeSnapshotAge }),
		gauge("store_ooo_sidecars", "Sidecars currently present; complete when store_ooo_inventory_ready is 1.", func(s *migrationSnapshot) float64 { return float64(s.sidecars.Count) }),
		gauge("store_ooo_sidecar_points", "Physical sidecar records, including expired slots.", func(s *migrationSnapshot) float64 { return float64(s.sidecars.Points) }),
		gauge("store_ooo_sidecar_oldest_timestamp_seconds", "Oldest physical sidecar sample timestamp, or 0 when empty.", func(s *migrationSnapshot) float64 { return float64(s.sidecars.Oldest) }),
		gauge("store_ooo_inventory_ready", "1 after the existing sidecar catalog has been fully indexed.", func(s *migrationSnapshot) float64 { return b(s.sidecars.Ready) }),
		counter("store_migration_converted_total", "Metrics converted or resumed by this migration run.", func(s *migrationSnapshot) float64 { return float64(s.converted) }),
		counter("store_migration_points_total", "Points read from converted originals.", func(s *migrationSnapshot) float64 { return float64(s.points) }),
		counter("store_migration_reclaimed_bytes_total", "Bytes of originals unlinked or archived.", func(s *migrationSnapshot) float64 { return float64(s.reclaimed) }),
		counter("store_migration_skipped_total", "Conversions skipped with the original kept, such as sources the shared format rejects.", func(s *migrationSnapshot) float64 { return float64(s.skipped) }),
		counter("store_migration_resumed_total", "Conversions resumed from a pending cleanup.", func(s *migrationSnapshot) float64 { return float64(s.resumed) }),
		gauge("store_migration_running", "1 while an incremental migration run is active.", func(s *migrationSnapshot) float64 { return b(s.running) }),
		gauge("store_migration_in_flight", "Conversions admitted and not finished.", func(s *migrationSnapshot) float64 { return float64(s.inFlight) }),
		gauge("store_migration_workers", "Current conversion worker limit from the control file.", func(s *migrationSnapshot) float64 { return float64(s.workers) }),
		gauge("store_migration_workers_max", "Configured conversion worker maximum.", func(s *migrationSnapshot) float64 { return float64(s.maxWorkers) }),
		gauge("store_migration_failed", "1 when the migration run stopped with an error.", func(s *migrationSnapshot) float64 { return b(s.failed) }),
		gauge("store_migration_waiting_for_disk_space", "1 while conversions wait for free-space headroom.", func(s *migrationSnapshot) float64 { return b(s.waitingForSpace) }),
		gauge("store_migration_io_slots_used", "Conversions inside file I/O.", func(s *migrationSnapshot) float64 { return float64(s.ioUsed) }),
		gauge("store_migration_io_slots", "Conversion file I/O slots.", func(s *migrationSnapshot) float64 { return float64(s.ioSlots) }),
		gauge("store_migration_reclaim_queued", "Converted originals queued or undergoing deferred cleanup.", func(s *migrationSnapshot) float64 { return float64(s.reclaimQueued) }),
		gauge("store_migration_reclaim_workers", "Deferred reclaim directory workers.", func(s *migrationSnapshot) float64 { return float64(s.reclaim.Workers) }),
		counter("store_migration_reclaim_completed_total", "Deferred cleanups completed after directory sync; rate gives metrics reclaimed per second.", func(s *migrationSnapshot) float64 { return float64(s.reclaim.Completed) }),
		counter("store_migration_reclaim_inline_fallback_total", "Conversions reclaiming inline because the deferred queue was full.", func(s *migrationSnapshot) float64 { return float64(s.reclaim.InlineFallback) }),
		counter("store_migration_reclaim_batches_total", "Directory batches processed by deferred reclaim.", func(s *migrationSnapshot) float64 { return float64(s.reclaim.Batches) }),
		counter("store_migration_reclaim_batch_jobs_total", "Jobs processed across directory batches; divide its rate by the batch rate for mean size.", func(s *migrationSnapshot) float64 { return float64(s.reclaim.Jobs) }),
		counter("store_migration_reclaim_batch_seconds_total", "Seconds spent in directory batches, summed across workers; divide its rate by the batch rate for mean latency.", func(s *migrationSnapshot) float64 { return float64(s.reclaim.BatchNanos) / 1e9 }),
		counter("store_migration_reclaim_unlink_seconds_total", "Seconds spent unlinking originals, summed across workers.", func(s *migrationSnapshot) float64 { return float64(s.reclaim.UnlinkNanos) / 1e9 }),
		counter("store_migration_reclaim_sync_seconds_total", "Seconds spent syncing reclaimed directories, summed across workers.", func(s *migrationSnapshot) float64 { return float64(s.reclaim.SyncNanos) / 1e9 }),
		counter("store_migration_reclaim_cleanup_seconds_total", "Seconds spent recording cleanup completion, summed across workers.", func(s *migrationSnapshot) float64 { return float64(s.reclaim.CleanupNanos) / 1e9 }),
		counter("pebble_ingest_tables_total", "Tables ingested for converted files.", func(s *migrationSnapshot) float64 { return float64(s.stats.ingestTables) }),
		counter("pebble_ingest_entries_total", "Converted metrics ingested as tables.", func(s *migrationSnapshot) float64 { return float64(s.stats.ingestEntries) }),
		counter("pebble_ingest_bytes_total", "Bytes of ingested conversion tables.", func(s *migrationSnapshot) float64 { return float64(s.stats.ingestBytes) }),
		counter("pebble_ingest_l0_bytes_total", "Ingested bytes placed in L0.", func(s *migrationSnapshot) float64 { return float64(s.stats.ingestL0Bytes) }),
		counter("pebble_ingest_memtable_overlaps_total", "Ingested tables overlapping a memtable.", func(s *migrationSnapshot) float64 { return float64(s.stats.ingestOverlaps) }),
		counter("pebble_transfer_batch_commits_total", "Imported transfers committed as one batch instead of ingested tables.", func(s *migrationSnapshot) float64 { return float64(s.stats.transferBatchCommits) }),
		counter("pebble_transfer_batch_entries_total", "Metrics imported through batch-committed transfers.", func(s *migrationSnapshot) float64 { return float64(s.stats.transferBatchEntries) }),
		counter("pebble_transfer_batch_bytes_total", "Bytes of batch-committed transfers.", func(s *migrationSnapshot) float64 { return float64(s.stats.transferBatchBytes) }),
		counter("pebble_mutation_proof_tracked_writes_total", "Mutation proof tracked writes, since process start.", func(s *migrationSnapshot) float64 { return float64(s.stats.proof.TrackedWrites) }),
		counter("pebble_mutation_proof_untracked_writes_total", "Mutation proof untracked writes, since process start.", func(s *migrationSnapshot) float64 { return float64(s.stats.proof.UntrackedWrites) }),
		counter("pebble_mutation_proof_scopes_registered_total", "Mutation proof scopes registered, since process start.", func(s *migrationSnapshot) float64 { return float64(s.stats.proof.Registered) }),
		counter("pebble_mutation_proof_scopes_released_total", "Mutation proof scopes released, since process start.", func(s *migrationSnapshot) float64 { return float64(s.stats.proof.Released) }),
		counter("pebble_mutation_proof_scopes_expired_total", "Mutation proof scopes expired for idleness, since process start.", func(s *migrationSnapshot) float64 { return float64(s.stats.proof.ExpiredScopes) }),
		counter("pebble_mutation_proof_histories_expired_total", "Mutation proof history keys deleted for idle expiry, since process start.", func(s *migrationSnapshot) float64 { return float64(s.stats.proof.ExpiredHistories) }),
		counter("pebble_mutation_proof_resets_total", "Mutation proof resets, since process start.", func(s *migrationSnapshot) float64 { return float64(s.stats.proof.Resets) }),
		counter("pebble_mutation_proof_release_errors_total", "Mutation proof release errors, since process start.", func(s *migrationSnapshot) float64 { return float64(s.stats.proof.Errors) }),
		counter("pebble_transfer_merge_appended_total", "Imported names already on this store merged by appending its newer points to the copy, without re-encoding the copy's history.", func(s *migrationSnapshot) float64 { return float64(s.stats.transferMergeAppended) }),
		counter("pebble_transfer_merge_appended_classic_total", "Of pebble_transfer_merge_appended_total, names merged into a classic (uncompressed) source or target by writing only the ring slots that differ.", func(s *migrationSnapshot) float64 { return float64(s.stats.transferMergeAppendedClassic) }),
		counter("pebble_flush_bytes_total", "Bytes written by memtable flushes.", func(s *migrationSnapshot) float64 { return float64(s.stats.flushBytes) }),
		counter("pebble_compaction_write_bytes_total", "Bytes written by compactions.", func(s *migrationSnapshot) float64 { return float64(s.stats.compactionWriteBytes) }),
		gauge("pebble_compaction_rate_bytes", "Compaction output budget in bytes per second; 0 disables pacing.", func(s *migrationSnapshot) float64 { return float64(s.stats.compactionRate) }),
		gauge("pebble_compaction_pacer_target_rate_bytes", "Compaction output target in bytes per second, including while bypassed.", func(s *migrationSnapshot) float64 { return float64(s.stats.compactionPacerTargetRate) }),
		gauge("pebble_compaction_pacer_auto", "1 when automatic compaction pacing is configured.", func(s *migrationSnapshot) float64 { return b(s.stats.compactionPacerAuto) }),
		gauge("pebble_compaction_pacer_bypass", "1 while compaction pacing is bypassed.", func(s *migrationSnapshot) float64 { return b(s.stats.compactionPacerBypass) }),
		counter("pebble_compaction_pacer_bytes_total", "Compaction output bytes written while pacing was enabled.", func(s *migrationSnapshot) float64 { return float64(s.stats.compactionPacerBytes) }),
		counter("pebble_compaction_pacer_wait_seconds_total", "Seconds compaction writers waited for tokens, summed across workers.", func(s *migrationSnapshot) float64 { return float64(s.stats.compactionPacerWaitNanos) / 1e9 }),
		gauge("pebble_flush_rate_bytes", "Memtable flush output budget in bytes per second; 0 while flushes are unpaced.", func(s *migrationSnapshot) float64 { return float64(s.stats.flushRate) }),
		gauge("pebble_flush_pacer_target_rate_bytes", "Memtable flush output target in bytes per second, including while bypassed.", func(s *migrationSnapshot) float64 { return float64(s.stats.flushPacerTargetRate) }),
		gauge("pebble_flush_pacer_auto", "1 when automatic flush pacing is configured.", func(s *migrationSnapshot) float64 { return b(s.stats.flushPacerAuto) }),
		gauge("pebble_flush_pacer_bypass", "1 while flush pacing is bypassed.", func(s *migrationSnapshot) float64 { return b(s.stats.flushPacerBypass) }),
		counter("pebble_flush_pacer_bytes_total", "Memtable flush output bytes written while pacing was enabled.", func(s *migrationSnapshot) float64 { return float64(s.stats.flushPacerBytes) }),
		counter("pebble_flush_pacer_wait_seconds_total", "Seconds memtable flushes waited for tokens.", func(s *migrationSnapshot) float64 { return float64(s.stats.flushPacerWaitNanos) / 1e9 }),
		counter("pebble_compaction_read_bytes_total", "Bytes read by compactions.", func(s *migrationSnapshot) float64 { return float64(s.stats.compactionReadBytes) }),
		counter("pebble_write_stalls_total", "Write stalls.", func(s *migrationSnapshot) float64 { return float64(s.stats.writeStalls) }),
		counter("pebble_write_stall_seconds_total", "Seconds writes were stalled.", func(s *migrationSnapshot) float64 { return s.stats.writeStallSeconds }),
		counter("pebble_block_cache_hits_total", "Block cache hits.", func(s *migrationSnapshot) float64 { return float64(s.stats.cacheHits) }),
		counter("pebble_block_cache_misses_total", "Block cache misses.", func(s *migrationSnapshot) float64 { return float64(s.stats.cacheMisses) }),
		gauge("pebble_wal_bytes", "Live WAL bytes, replayed on restart.", func(s *migrationSnapshot) float64 { return float64(s.stats.walBytes) }),
		gauge("pebble_disk_bytes", "Shared store disk usage.", func(s *migrationSnapshot) float64 { return float64(s.stats.diskBytes) }),
		gauge("pebble_compaction_debt_bytes", "Estimated compaction debt.", func(s *migrationSnapshot) float64 { return float64(s.stats.compactionDebt) }),
		gauge("pebble_memtable_bytes", "Memtable bytes, including queued memtables.", func(s *migrationSnapshot) float64 { return float64(s.stats.memTableBytes) }),
		gauge("pebble_l0_files", "L0 tables.", func(s *migrationSnapshot) float64 { return float64(s.stats.l0Files) }),
		gauge("pebble_l0_sublevels", "L0 sublevels.", func(s *migrationSnapshot) float64 { return float64(s.stats.l0Sublevels) }),
		gauge("store_read_capacity", "Concurrent foreground store read budget.", func(s *migrationSnapshot) float64 { return float64(s.stats.readCapacity) }),
		gauge("store_reads_in_progress", "Foreground store reads holding admission slots.", func(s *migrationSnapshot) float64 { return float64(s.stats.readsInProgress) }),
		gauge("store_reads_queued", "Foreground store reads waiting for admission.", func(s *migrationSnapshot) float64 { return float64(s.stats.readsQueued) }),
		gauge("pebble_block_load_capacity", "Concurrent uncached SST block load budget.", func(s *migrationSnapshot) float64 { return float64(s.stats.blockLoadCapacity) }),
		gauge("pebble_block_loads_in_progress", "Uncached SST block loads holding admission slots.", func(s *migrationSnapshot) float64 { return float64(s.stats.blockLoadsInProgress) }),
		counter("pebble_block_load_waits_total", "Uncached SST block loads that queued for admission.", func(s *migrationSnapshot) float64 { return float64(s.stats.blockLoadWaits) }),
		gauge("pebble_compactions_in_progress", "Running compactions.", func(s *migrationSnapshot) float64 { return float64(s.stats.compactionsInProgress) }),
		counter("pebble_continuation_range_deletes_total", "Continuation prefix deletes written as range tombstones; each one makes the next memtable reader re-fragment every range tombstone in it.", func(s *migrationSnapshot) float64 { return float64(s.stats.rangeDeletes) }),
		counter("pebble_continuation_skipped_block_deletes_total", "Block rewrites that overwrote their old groups in place instead of deleting them (store-reuse-block-keys).", func(s *migrationSnapshot) float64 { return float64(s.stats.skippedBlockDeletes) }),
		counter("pebble_continuation_unallocated_group_skips_total", "Classic (OOO sidecar) group reads answered from the page allocation without a storage read.", func(s *migrationSnapshot) float64 { return float64(s.stats.unallocatedGroupSkips) }),
		gauge("pebble_compact_once_running", "1 while a store-compact-once full compaction runs.", func(s *migrationSnapshot) float64 { return b(s.stats.compactOnceRunning) }),
		counter("pebble_continuation_invalid_points_total", "Input points dropped because their timestamps do not fit a 32-bit Whisper timestamp, such as milliseconds sent as seconds.", func(s *migrationSnapshot) float64 { return float64(s.stats.invalidPoints) }),
		counter("store_relayout_metrics_total", "Metrics whose pre-v7 blocks the relayout moved to the history bucket.", func(s *migrationSnapshot) float64 { return float64(s.stats.relayout.Metrics) }),
		counter("store_relayout_blocks_total", "Pre-v7 blocks the relayout moved.", func(s *migrationSnapshot) float64 { return float64(s.stats.relayout.Blocks) }),
		counter("store_relayout_skipped_total", "Changed blocks and failed metrics deferred to a later relayout pass.", func(s *migrationSnapshot) float64 { return float64(s.stats.relayout.Skipped) }),
		counter("store_relayout_bytes_total", "Bytes the relayout copied into the history bucket.", func(s *migrationSnapshot) float64 { return float64(s.stats.relayout.Bytes) }),
		gauge("store_relayout_reclaim_bytes", "Configured bytes per relayout reclaim batch; filesystem headroom can lower the effective limit.", func(s *migrationSnapshot) float64 { return float64(s.stats.relayout.ReclaimBytes) }),
		gauge("store_relayout_unreclaimed_bytes", "Copied bytes whose durable relayout reclamation obligations remain pending.", func(s *migrationSnapshot) float64 { return float64(s.stats.relayout.UnreclaimedBytes) }),
		counter("store_relayout_reclaims_total", "Completed merged relayout reclamation batches.", func(s *migrationSnapshot) float64 { return float64(s.stats.relayout.Reclaims) }),
		counter("store_relayout_reclaimed_bytes_total", "Copied bytes covered by completed relayout reclamation batches.", func(s *migrationSnapshot) float64 { return float64(s.stats.relayout.ReclaimedBytes) }),
		gauge("store_relayout_rate_bytes", "Current relayout pacing in bytes per second; 0 when no relayout runs.", func(s *migrationSnapshot) float64 { return float64(s.stats.relayout.Rate) }),
		gauge("store_relayout_progress_ratio", "Relayout progress through the ID-ordered catalog (0-1).", func(s *migrationSnapshot) float64 { return relayoutProgress(s.stats.relayout) }),
		gauge("store_relayout_paused", "1 while relayout waits for free space, compaction debt or a valid disk-usage sample.", func(s *migrationSnapshot) float64 { return b(s.stats.relayout.Paused) }),
		gauge("store_relayout_done", "1 once the relayout moved every pre-v7 block.", func(s *migrationSnapshot) float64 { return b(s.stats.relayout.Done) }),
		gauge("store_purge_invalid_names_found", "Catalog records under names too long for the store that the purge's scan found (store-purge-invalid-names).", func(s *migrationSnapshot) float64 { return float64(s.stats.purgeFound) }),
		counter("store_purge_invalid_names_removed_total", "Catalog records under names too long for the store that the purge removed.", func(s *migrationSnapshot) float64 { return float64(s.stats.purgeRemoved) }),
		gauge("store_purge_invalid_names_running", "1 while the purge of names too long for the store runs, including its final flush and compaction.", func(s *migrationSnapshot) float64 { return b(s.stats.purgeRunning) }),
		counter("store_relayout_errors_total", "Relayout metric failures; skipped until the next pass.", func(s *migrationSnapshot) float64 { return float64(s.stats.relayout.Errors) }),
		gauge("store_relayout_failed", "Latched after any relayout failure in this process; later metrics and passes continue.", func(s *migrationSnapshot) float64 { return b(s.stats.relayout.Error != "") }),
	}
	for _, backend := range []struct {
		name string
		get  func(*migrationSnapshot) *persister.BackendWrites
	}{
		{"pebble", func(s *migrationSnapshot) *persister.BackendWrites { return &s.pebble }},
		{"whisper", func(s *migrationSnapshot) *persister.BackendWrites { return &s.whisper }},
	} {
		get := backend.get
		specs = append(specs,
			backendWriteSpec("persister_"+backend.name+"_updates_total", "Committed persister updates to the "+backend.name+" backend (Pebble store or original whisper files).", func(s *migrationSnapshot) float64 { return float64(get(s).Updates) }),
			backendWriteSpec("persister_"+backend.name+"_points_total", "Points committed to the "+backend.name+" backend.", func(s *migrationSnapshot) float64 { return float64(get(s).Points) }),
			backendWriteSpec("persister_"+backend.name+"_write_failures_total", "Failed persister updates to the "+backend.name+" backend.", func(s *migrationSnapshot) float64 { return float64(get(s).Failures) }),
			backendWriteSpec("persister_"+backend.name+"_write_seconds_total", "Seconds spent in successful "+backend.name+" backend updates.", func(s *migrationSnapshot) float64 { return get(s).Seconds }),
		)
	}
	specs = append(specs,
		persisterSpec("persister_committed_points_total", "Input points in successful persister batches, counted once across storage backends.", func(s *migrationSnapshot) float64 { return float64(s.committedPoints) }),
		persisterSpec("persister_write_dropped_points_total", "Points permanently discarded after an unrecoverable file error.", func(s *migrationSnapshot) float64 { return float64(s.writeDroppedPoints) }),
		persisterSpec("persister_write_failed_points_total", "Points in failed backend attempts; retried points can appear more than once.", func(s *migrationSnapshot) float64 { return float64(s.pebble.FailedPoints + s.whisper.FailedPoints) }),
		persisterSpec("persister_name_too_long_dropped_points_total", "Points discarded because metric names exceed the store byte budget or Whisper filesystem limits.", func(s *migrationSnapshot) float64 { return float64(s.nameTooLongDropped) }),
		counter("store_native_rejected_requests_total", "Native requests rejected, including admission and decoding before import starts.", func(s *migrationSnapshot) float64 { return float64(s.nativeRejected) }),
	)
	for _, reason := range []string{"canceled", "deadline", "absent", "storage_error"} {
		item := persisterSpec("persister_transfer_flush_requeued_total", "Transfer flush groups requeued after an error, once per group; storage_error also increments backend write failures.", func(s *migrationSnapshot) float64 { return float64(s.transferRequeued[reason]) })
		item.desc = prometheus.NewDesc("persister_transfer_flush_requeued_total", "Transfer flush groups requeued after an error, once per group; storage_error also increments backend write failures.", nil, prometheus.Labels{"reason": reason})
		specs = append(specs, item)
	}

	for _, reason := range []string{"import_pending", "absent", "format", "reanchor_deferred"} {
		const name = "persister_shared_batch_fallbacks_total"
		const help = "Shared batches requeued and retried individually for expected routing or deferral outcomes; excludes storage write failures."
		item := persisterSpec(name, help, func(s *migrationSnapshot) float64 { return float64(s.batchFallbacks[reason]) })
		item.desc = prometheus.NewDesc(name, help, nil, prometheus.Labels{"reason": reason})
		specs = append(specs, item)
	}
	specs = append(specs,
		gauge("store_points_stored", "Points in native ranges of fully counted metrics in the last completed cold-pack pass; excludes live buffers and sidecars.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.StoredPoints) }),
		gauge("store_points_stored_metrics", "Metrics whose native descriptors were fully counted in the last completed cold-pack pass.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.StoredMetrics) }),
		gauge("store_points_stored_timestamp_seconds", "Completion time of the last stored-point count; zero before a completed pass.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.StoredAt) }),
		counter("store_cold_pack_blocks_total", "Native ranges sealed, including repacks; excludes administrative unpacking.", func(s *migrationSnapshot) float64 {
			return float64(s.stats.coldPack.Blocks - s.stats.coldPack.UnpackedBlocks)
		}),
		counter("store_cold_pack_points_total", "Points sealed, including repacks; excludes administrative unpacking.", func(s *migrationSnapshot) float64 {
			return float64(s.stats.coldPack.Points - s.stats.coldPack.UnpackedPoints)
		}),
		counter("store_cold_pack_input_bytes_total", "Logical source bytes replaced by sealing.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.InputBytes) }),
		counter("store_cold_pack_output_bytes_total", "Logical bytes after sealing.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.OutputBytes) }),
		counter("store_cold_pack_repacked_blocks_total", "Native ranges sealed after a previous thaw.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.RepackedBlocks) }),
		counter("store_cold_pack_repacked_points_total", "Points sealed after a previous thaw.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.RepackedPoints) }),
		counter("store_cold_pack_repacked_input_bytes_total", "Logical source bytes replaced by sealing previously thawed ranges.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.RepackedInputBytes) }),
		counter("store_cold_pack_repacked_output_bytes_total", "Logical bytes after sealing previously thawed ranges.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.RepackedOutputBytes) }),
		counter("store_cold_pack_thawed_points_total", "Points restored to ordinary groups by completed codec thaws in this process, including unpublished transactions.", func(s *migrationSnapshot) float64 { return float64(s.stats.thaws.Points) }),
		counter("store_cold_pack_thawed_bytes_total", "Logical group keys and values read plus rewritten by completed codec thaws in this process, including unpublished transactions.", func(s *migrationSnapshot) float64 { return float64(s.stats.thaws.Bytes) }),
		counter("store_classic_reanchored_archives_total", "Classic archives normalized by continuation updates, including unpublished transactions; investigate historical layout damage.", func(s *migrationSnapshot) float64 { return float64(s.stats.classicReanchors.ReanchoredArchives) }),
		counter("store_classic_reanchor_inline_total", "Metrics whose classic re-anchor the write path repaired within the budget (or after max-defer), including unpublished transactions.", func(s *migrationSnapshot) float64 { return float64(s.stats.classicReanchorPace.Inline) }),
		counter("store_classic_reanchor_deferred_total", "Writes refused because a classic re-anchor exceeded the per-second budget; their points stay cached for the sweep.", func(s *migrationSnapshot) float64 { return float64(s.stats.classicReanchorPace.Deferred) }),
		counter("store_classic_reanchor_swept_total", "Metrics repaired by the paced background re-anchor sweep, including unpublished transactions.", func(s *migrationSnapshot) float64 { return float64(s.stats.classicReanchorPace.Swept) }),
		counter("store_classic_reanchor_aged_total", "Deferred metrics repaired inline because they waited longer than store-classic-reanchor-max-defer; a high rate means the budget is too low for the backlog.", func(s *migrationSnapshot) float64 { return float64(s.stats.classicReanchorPace.Aged) }),
		gauge("store_classic_reanchor_backlog", "Metrics waiting for a paced classic re-anchor; their points stay cached until repaired. Should fall to 0 after a restart backlog drains.", func(s *migrationSnapshot) float64 { return float64(s.stats.classicReanchorPace.Backlog) }),
		counter("store_classic_alias_drops_total", "Older distinct timestamps discarded when normalizing aliased classic ring slots, including unpublished transactions.", func(s *migrationSnapshot) float64 { return float64(s.stats.classicReanchors.AliasDrops) }),
		counter("store_cold_pack_read_bytes_total", "Snapshot bytes read by cold maintenance.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.ReadBytes) }),
		counter("store_cold_pack_write_bytes_total", "WAL batch bytes published by cold maintenance.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.WriteBytes) }),
		counter("store_cold_pack_errors_total", "Cold maintenance errors; inspect server logs.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.Errors) }),
		counter("store_cold_pack_skipped_total", "Oversized ranges and failed metrics skipped until the next pass.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.Skipped) }),
		counter("store_cold_pack_conflicts_total", "Publication conflicts retried on later sweeps.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.Conflicts) }),
		counter("store_cold_pack_pages_total", "Bounded catalog pages examined.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.Pages) }),
		counter("store_cold_pack_passes_total", "Completed catalog sweeps.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.Passes) }),
		counter("store_cold_pack_resumed_total", "Saved cold maintenance positions restored in this process.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.Resumed) }),
		counter("store_cold_pack_checkpoints_total", "Cold maintenance checkpoints synced in this process.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.Checkpoints) }),
		gauge("store_cold_pack_metrics_visited", "Catalog entries completed in the current pass, including restored progress.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.MetricsVisited) }),
		gauge("store_cold_pack_persisted_metrics_visited", "Catalog entries completed in the latest durable checkpoint's pass.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.PersistedMetricsVisited) }),
		counter("store_cold_pack_pressure_pauses_total", "Steps paused for storage pressure.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.PressurePauses) }),
		counter("store_cold_pack_worker_seconds_total", "Conservative worker time charged to the CPU budget.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.WorkerNanos) / 1e9 }),
		gauge("store_cold_pack_max_lock_seconds", "Maximum stripe publication lock duration in this process.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.MaxLockNanos) / 1e9 }),
		gauge("store_cold_pack_failed", "Latched after any cold-pack failure in this process; later metrics and passes continue.", func(s *migrationSnapshot) float64 { return b(s.stats.coldPack.Error != "") }),
		gauge("store_cold_pack_pending_metrics", "Discovered catalog entries queued in the current bounded page; not a full-store backlog estimate.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.PendingMetrics) }),
		gauge("store_cold_pack_active_workers", "Workers currently executing bounded metric ranges.", func(s *migrationSnapshot) float64 { return float64(s.stats.coldPack.ActiveWorkers) }),
		gauge("store_cold_pack_active", "Worker group currently executing a bounded step.", func(s *migrationSnapshot) float64 { return b(s.stats.coldPack.Active) }),

		gauge("pebble_block_cache_bytes", "Bytes held by the Pebble block cache.", func(s *migrationSnapshot) float64 { return float64(s.stats.blockCacheBytes) }),
		gauge("pebble_table_cache_entries", "Open table readers in the Pebble table cache.", func(s *migrationSnapshot) float64 { return float64(s.stats.tableCacheEntries) }),
		gauge("store_metadata_cache_bytes", "Bytes of committed metric metadata held by the store's metadata cache, records and slots, which store-metadata-cache-size bounds.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.Bytes) }),
		gauge("store_metadata_cache_entries", "Metrics with an entry in the store's metadata cache, including ones pending a mutation.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.Entries) }),
		gauge("store_metadata_cache_arena_bytes", "Memory the store's metadata cache holds: record chunks, including dead records awaiting compaction and unwritten chunk space, plus slot arrays and indexes.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.ArenaBytes) }),
		counter("store_metadata_cache_compacted_bytes_total", "Record bytes the metadata cache's compaction moved to reclaim dead records.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.CompactedBytes) }),
		counter("store_metadata_cache_hits_total", "Metadata, update and fetch lookups that found cached metric metadata.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.Hits) }),
		counter("store_metadata_cache_misses_total", "Cache lookups without usable metric metadata, including missing metrics and reader races.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.Misses) }),
		counter("store_metadata_cache_reader_misses_total", "Fetch lookups without usable cached metadata.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.ReaderMisses) }),
		counter("store_metadata_cache_locked_misses_total", "Update and Metadata lookups without cached metadata under the metric lock.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.LockedMisses) }),
		counter("store_metadata_cache_pending_misses_total", "Reader misses while the metric has a pending mutation.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.PendingMisses) }),
		counter("store_metadata_cache_stale_misses_total", "Reader misses because cached metadata is newer than the read view.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.StaleMisses) }),
		counter("store_metadata_cache_invalidations_total", "Existing states dropped by mutations without a write-through install.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.Invalidations) }),
		counter("store_metadata_cache_oversized_total", "Write-through states refused because one state exceeds its shard budget.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.Oversized) }),
		counter("store_metadata_cache_tail_refusals_total", "Updates and fills that dropped optional cached tails to preserve room for metric metadata.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.SlotRefusals) }),
		counter("store_metadata_cache_installs_total", "Metric states an update committed and wrote through to the metadata cache.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.Installs) }),
		counter("store_metadata_cache_fills_total", "Metric states a fetch read and added to the metadata cache.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.Fills) }),
		counter("store_metadata_cache_evictions_total", "Metric states the metadata cache evicted to stay within its size.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.Evictions) }),
		counter("store_metadata_cache_prewarmed_total", "Metric states the start's prewarm loaded into the metadata cache (store-metadata-cache-prewarm).", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.Prewarmed) }),
		counter("store_metadata_cache_prewarm_bytes_total", "Committed state bytes installed by metadata prewarms.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.PrewarmBytes) }),
		counter("store_metadata_cache_prewarm_read_bytes_total", "Logical key/value bytes read by metadata prewarms, including refused fills.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.PrewarmReadBytes) }),
		counter("store_metadata_cache_prewarm_duration_seconds_total", "Wall time of metadata prewarms including pacing.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.PrewarmNanos) / 1e9 }),
		counter("store_metadata_cache_prewarm_skipped_total", "Metrics the start's prewarm passed over: cached or pending already, not in the catalog, changed while read, or no room left.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.PrewarmSkipped) }),
		counter("store_metadata_cache_prewarm_failed_total", "Metrics the start's prewarm could not read.", func(s *migrationSnapshot) float64 { return float64(s.stats.stateCache.PrewarmFailed) }),
		metricSpec{desc: prometheus.NewDesc("store_migration_working_bytes_reserved", "Conversion working bytes currently reserved.", nil, nil), kind: prometheus.GaugeValue, migration: true,
			value: func(s *migrationSnapshot) float64 { return float64(s.workingReserved) }},
		metricSpec{desc: prometheus.NewDesc("cache_pending_checkpoint_unclaimed_metrics", "Saved metric names not yet loaded into cache.", nil, nil), kind: prometheus.GaugeValue, cache: true, value: func(s *migrationSnapshot) float64 { return float64(s.pendingRecovery.Unclaimed) }},
		metricSpec{desc: prometheus.NewDesc("cache_pending_checkpoint_confirmations", "Claimed checkpoint batches awaiting persistence confirmation before source retirement.", nil, nil), kind: prometheus.GaugeValue, cache: true, value: func(s *migrationSnapshot) float64 { return float64(s.pendingRecovery.Confirmations) }},
		metricSpec{desc: prometheus.NewDesc("cache_pending_checkpoint_urgent_confirmations", "Claimed checkpoint batches awaiting persistence confirmation without a startup spread deadline.", nil, nil), kind: prometheus.GaugeValue, cache: true, value: func(s *migrationSnapshot) float64 { return float64(s.pendingRecovery.Urgent) }},
		metricSpec{desc: prometheus.NewDesc("cache_points", "Points held in the write cache.", nil, nil), kind: prometheus.GaugeValue, cache: true,
			value: func(s *migrationSnapshot) float64 { return float64(s.cachePoints) }},
		metricSpec{desc: prometheus.NewDesc("cache_realtime_index_pending", "Distinct names waiting for realtime index insertion, including the current batch.", nil, nil), kind: prometheus.GaugeValue, cache: true,
			value: func(s *migrationSnapshot) float64 { return float64(s.realtimeIndexPending) }},
		metricSpec{desc: prometheus.NewDesc("cache_metrics", "Metrics with points in the write cache.", nil, nil), kind: prometheus.GaugeValue, cache: true,
			value: func(s *migrationSnapshot) float64 { return float64(s.cacheMetrics) }},
		metricSpec{desc: prometheus.NewDesc("cache_estimated_bytes", "Estimated owned write-cache memory: names, items, buffer capacities, indexes, in-flight points, input-log tracking and queue scratch. Excludes mapped recovery files and the input-log encoder.", nil, nil), kind: prometheus.GaugeValue, cache: true,
			value: func(s *migrationSnapshot) float64 { return float64(s.cacheBytes) }},
		metricSpec{desc: prometheus.NewDesc("cache_point_bytes", "Allocated capacity of queued compact point buffers in bytes, including spare capacity. Excludes inline codec state, names, item headers and in-flight batches.", nil, nil), kind: prometheus.GaugeValue, cache: true,
			value: func(s *migrationSnapshot) float64 { return float64(s.cachePointBytes) }},
		metricSpec{desc: prometheus.NewDesc("cache_recovery_admission_window_bytes", "Bytes reserved from measured memory headroom for the current five-second recovery window.", nil, nil), kind: prometheus.GaugeValue, cache: true, value: func(s *migrationSnapshot) float64 { return float64(s.recoveryWindow) }},
		metricSpec{desc: prometheus.NewDesc("cache_recovery_admission_ceiling_bytes", "Cache-owned byte ceiling derived from existing allocations and reserved memory headroom; configured max-bytes also applies.", nil, nil), kind: prometheus.GaugeValue, cache: true, value: func(s *migrationSnapshot) float64 { return float64(s.recoveryCeiling) }},
		metricSpec{desc: prometheus.NewDesc("cache_recovery_admission_remaining_bytes", "Unspent recovery memory reservation; abandoned checks expire at the next memory sample.", nil, nil), kind: prometheus.GaugeValue, cache: true, value: func(s *migrationSnapshot) float64 { return float64(s.recoveryRemaining) }},
		metricSpec{desc: prometheus.NewDesc("cache_recovery_admission_blocked", "One while recovery admission was denied in the last ten seconds; feeds automatic writeout pressure immediately.", nil, nil), kind: prometheus.GaugeValue, cache: true, value: func(s *migrationSnapshot) float64 { return b(s.recoveryBlocked) }},
		metricSpec{desc: prometheus.NewDesc("cache_received_points_total", "Points submitted to live cache intake, including local metrics and all receiver protocols; excludes recovery and write retries.", nil, nil), kind: prometheus.CounterValue, cache: true, value: func(s *migrationSnapshot) float64 { return float64(s.admission.Received) }},
		metricSpec{desc: prometheus.NewDesc("cache_recovered_points_total", "Previously accepted points submitted from dumps, journals, startup capture or pending recovery; excludes write retries.", nil, nil), kind: prometheus.CounterValue, cache: true, value: func(s *migrationSnapshot) float64 { return float64(s.admission.Recovered) }},
		metricSpec{desc: prometheus.NewDesc("cache_in_flight_points", "Points popped for persistence but not yet confirmed or requeued.", nil, nil), kind: prometheus.GaugeValue, cache: true, value: func(s *migrationSnapshot) float64 { return float64(s.admission.InFlight) }},
		metricSpec{desc: prometheus.NewDesc("cache_xlog_diverted_points_total", "Points successfully handed to graceful input diversion instead of the cache.", nil, nil), kind: prometheus.CounterValue, cache: true, value: func(s *migrationSnapshot) float64 { return float64(s.admission.XlogDiverted) }},
		metricSpec{desc: prometheus.NewDesc("cache_throttled_points_total", "Points rejected by the cache throttle hook, including throughput, usage and creation limits.", nil, nil), kind: prometheus.CounterValue, cache: true, value: func(s *migrationSnapshot) float64 { return float64(s.admission.Throttled) }},
		metricSpec{desc: prometheus.NewDesc("cache_overflow_dropped_points_total", "Points rejected because the write cache exceeds its point or byte limit.", nil, nil), kind: prometheus.CounterValue, cache: true, value: func(s *migrationSnapshot) float64 { return float64(s.admission.Overflow) }},
		metricSpec{desc: prometheus.NewDesc("cache_invalid_tag_rejected_points_total", "Points rejected because metric tag normalization failed.", nil, nil), kind: prometheus.CounterValue, cache: true, value: func(s *migrationSnapshot) float64 { return float64(s.admission.InvalidTags) }},
		metricSpec{desc: prometheus.NewDesc("cache_xlog_write_failed_points_total", "Points in failed cache diversion writes; a prefix may have reached the diversion destination.", nil, nil), kind: prometheus.CounterValue, cache: true, value: func(s *migrationSnapshot) float64 { return float64(s.admission.XlogWriteFailed) }},
		metricSpec{desc: prometheus.NewDesc("receiver_name_too_long_rejected_points_total", "Points refused at cache intake because the metric name exceeds 4096 bytes.", nil, nil), kind: prometheus.CounterValue, cache: true, value: func(s *migrationSnapshot) float64 { return float64(s.nameTooLongRejected) }},
		metricSpec{desc: prometheus.NewDesc("cache_recovery_admission_rejections_total", "Recovery admission checks denied by memory reservation or configured cache ceilings.", nil, nil), kind: prometheus.CounterValue, cache: true, value: func(s *migrationSnapshot) float64 { return float64(s.recoveryRejections) }},
	)
	return specs
}()

// Pebble compactions by kind and filesystem operations by file kind.
var (
	relayoutPausesDesc               = prometheus.NewDesc("store_relayout_pauses_total", "Relayout pause entries by reason; shared across workers.", []string{"reason"}, nil)
	relayoutPauseReasonDesc          = prometheus.NewDesc("store_relayout_pause_reason", "1 for the current relayout pause reason, otherwise 0.", []string{"reason"}, nil)
	pebbleCompactionsDesc            = prometheus.NewDesc("pebble_compactions_total", "Completed Pebble compactions by kind; multi_level is a subset of default.", []string{"kind"}, nil)
	pebbleCompactionBypassesDesc     = prometheus.NewDesc("pebble_compaction_pacer_bypasses_total", "Compaction pacing bypass entries by reason, including changes between reasons.", []string{"reason"}, nil)
	pebbleTransferMergeFallbacksDesc = prometheus.NewDesc("pebble_transfer_merge_fallback_total", "Imported names already on this store merged by a full rewrite instead of appending, by reason (layout, classic, nan, overlap, order, verify, disabled, other).", []string{"reason"}, nil)
	pebbleFlushBypassesDesc          = prometheus.NewDesc("pebble_flush_pacer_bypasses_total", "Flush pacing bypass entries by reason, including changes between reasons.", []string{"reason"}, nil)
	pebbleFSOpsDesc                  = prometheus.NewDesc("pebble_fs_ops_total", "Store filesystem operations by operation and file kind. Table writes cover flushes and compactions; table reads cover compactions and point reads, which Pebble does not tell apart.", []string{"op", "kind"}, nil)
	pebbleFSBytesDesc                = prometheus.NewDesc("pebble_fs_bytes_total", "Store filesystem bytes read and written by file kind.", []string{"op", "kind"}, nil)
	pebbleFetchStageSecondsDesc      = prometheus.NewDesc("pebble_fetch_stage_seconds_total", "Storage fetch wall time by stage; iterator_close covers the final shared continuation iterator and is included in body. Fetches without a read view are excluded.", []string{"stage"}, nil)
	pebbleFetchStageCallsDesc        = prometheus.NewDesc("pebble_fetch_stage_calls_total", "Measured storage fetch stage calls; iterator_close counts only final shared continuation iterators.", []string{"stage"}, nil)
)

// storeMigrationSidecarFoldsDesc counts converted files with an out-of-order
// sidecar by how the import folded it.
var storeMigrationSidecarFoldsDesc = prometheus.NewDesc("store_migration_sidecar_folds_total",
	"Converted files whose sidecar was folded, by in-place decision or full-rewrite reason; error means conversion failed.",
	[]string{"result"}, nil)

var storeColdPackThawsDesc = prometheus.NewDesc("store_cold_pack_thaws_total", "Completed codec thaws in this process by writer path, including unpublished transactions.", []string{"reason"}, nil)

var storeRangeDeletesDesc = prometheus.NewDesc("store_range_deletes_total", "Pebble range tombstones added to store batches in this process, by code path. Each committed one makes the next reader of the memtable re-fragment every range tombstone in it while other readers wait; a sustained rate stalls reads.", []string{"site"}, nil)

// Persister stage timing: summed work per stage (stagetime), the update
// duration histogram and the slowest update per scrape.
var (
	persisterStageSecondsDesc = prometheus.NewDesc("persister_stage_seconds_total", "Seconds persister batches spent in each stage; total is their sum. Sampled and scaled across workers.", []string{"stage"}, nil)
	persisterStageCallsDesc   = prometheus.NewDesc("persister_stage_calls_total", "Batch attempts for total; sampled and scaled batches visiting each exclusive stage otherwise.", []string{"stage"}, nil)
	persisterUpdateDesc       = prometheus.NewDesc("persister_update_duration_seconds", "Wall time of persister batch attempts, including failures and no-work attempts.", nil, nil)
	persisterUpdateMaxDesc    = prometheus.NewDesc("persister_update_seconds_max", "Slowest persister batch attempt since the previous scrape.", nil, nil)
)

// Write amplification differs by LSM level; these locate it.
var (
	storeLevelCompactionDesc = prometheus.NewDesc("pebble_level_compaction_write_bytes_total", "Bytes compactions wrote into each LSM level.", []string{"level"}, nil)
	pebbleLevelReadDesc      = prometheus.NewDesc("pebble_level_compaction_read_bytes_total", "Bytes read by compactions into each LSM level: inputs from the level above plus the level's own overlapping tables.", []string{"level"}, nil)
	storeLevelBytesDesc      = prometheus.NewDesc("pebble_level_bytes", "Size of each LSM level.", []string{"level"}, nil)
	pebbleLevelTargetDesc    = prometheus.NewDesc("pebble_level_target_bytes", "Size target of each LSM level from Pebble's dynamic level sizing; 0 for L0 and levels above the base level.", []string{"level"}, nil)
	pebbleLevelScoreDesc     = prometheus.NewDesc("pebble_level_score", "Pebble compaction score of each LSM level: size over target, divided by the next level's score; compactions pick the highest score at or above 1.", []string{"level"}, nil)
)

func relayoutProgress(r store.RelayoutStats) float64 {
	switch {
	case r.Done:
		return 1
	case r.Ceiling == 0:
		return 0
	}
	return min(1, float64(r.Cursor)/float64(r.Ceiling))
}

func persisterSpec(name, help string, v func(*migrationSnapshot) float64) metricSpec {
	return metricSpec{desc: prometheus.NewDesc(name, help, nil, nil), kind: prometheus.CounterValue, persister: true, value: v}
}

func backendWriteSpec(name, help string, v func(*migrationSnapshot) float64) metricSpec {
	s := persisterSpec(name, help, v)
	s.backendWrites = true
	return s
}

var startupCaptureDescs = []*prometheus.Desc{
	prometheus.NewDesc("startup_capture_bytes", "Total physical source bytes opened or written in this startup epoch, including retired prefixes.", nil, nil),
	prometheus.NewDesc("startup_capture_points_total", "Points captured during startup.", nil, nil),
	prometheus.NewDesc("startup_capture_replayed_points_total", "Points replayed during startup.", nil, nil),
	prometheus.NewDesc("startup_capture_fallback", "1 after a genuine I/O or disk safety event; cache admission and elapsed time never seal intake.", nil, nil),
	prometheus.NewDesc("startup_capture_active", "Startup capture is draining sockets into spool files.", nil, nil),
	prometheus.NewDesc("startup_capture_paused", "1 if actual disk safety pressure has backpressured capture.", nil, nil),
	prometheus.NewDesc("startup_capture_spool_shards", "Independent startup spool appenders.", nil, nil),
	prometheus.NewDesc("startup_capture_replay_readers", "Independent startup replay readers.", nil, nil),
	prometheus.NewDesc("startup_capture_reader_buffer_bytes", "Initial decompression arena bytes per replay reader.", nil, nil),
	prometheus.NewDesc("startup_capture_appender_buffer_bytes", "Target coalescing bytes per appender.", nil, nil),
	prometheus.NewDesc("startup_capture_recovery_headroom_bytes", "Shared admission reservation window in bytes; initial host-derived estimate before replay.", nil, nil),
	prometheus.NewDesc("startup_capture_recovery_headroom_points", "Initial recovery point headroom estimate at 64 bytes per point; admission prices actual batches.", nil, nil),
	prometheus.NewDesc("startup_capture_write_bytes_per_second", "Most recent measured raw capture write rate.", nil, nil),
	prometheus.NewDesc("startup_capture_convergence_seconds", "Measured catch-up ETA; -1 when no positive convergence margin exists.", nil, nil),
	prometheus.NewDesc("startup_capture_size_limit_bytes", "Soft startup spool budget; exceeding it reports pressure without pausing intake.", nil, nil),
	prometheus.NewDesc("startup_capture_gomaxprocs", "Runnable CPU capacity used to size startup capture.", nil, nil),
	prometheus.NewDesc("startup_capture_replay_points_per_second", "Most recent measured replay rate in points per second.", nil, nil),
	prometheus.NewDesc("startup_capture_idle_cpus", "Most recent runtime idle CPU capacity.", nil, nil),
}

var captureStreamDescs = []*prometheus.Desc{
	prometheus.NewDesc("startup_capture_retained_bytes", "Physical durable queue bytes still retained.", nil, nil),
	prometheus.NewDesc("startup_capture_raw_bytes_total", "Uncompressed point record bytes captured.", nil, nil),
	prometheus.NewDesc("startup_capture_live_partitions", "Partitions whose replay reader has reached the current FIFO frontier.", nil, nil),
	prometheus.NewDesc("startup_capture_expected_pause_seconds", "Expected disk safety pause; -1 means no defensible drain estimate.", nil, nil),
	prometheus.NewDesc("startup_capture_continued", "1 when replay has no positive convergence margin and intake continues durably.", nil, nil),
	prometheus.NewDesc("startup_capture_pending_appends", "Capture requests queued, submitting, encoding or writing across partitions.", nil, nil),
	prometheus.NewDesc("startup_capture_replay_yields_total", "Replay waits for capture append pressure to clear.", nil, nil),
	prometheus.NewDesc("startup_capture_history_replayed_points_total", "Captured frame points replayed from older startup epochs.", nil, nil),
	prometheus.NewDesc("startup_capture_direct", "1 after startup capture permanently switches to ordinary cache admission and input logging; spool files may still await persistence.", nil, nil),
	prometheus.NewDesc("startup_capture_spool_over_budget", "1 when retained startup spool bytes exceed the soft budget; intake continues unless disk safety requires a pause.", nil, nil),
	prometheus.NewDesc("startup_capture_releasable_bytes", "Confirmed source prefix bytes awaiting the store durability fence or release.", nil, nil),
	prometheus.NewDesc("startup_capture_released_bytes_total", "Source bytes durably released during this startup epoch.", nil, nil),
	prometheus.NewDesc("startup_capture_release_failures_total", "Startup source durability fence or release failures.", nil, nil),
	prometheus.NewDesc("startup_capture_history_releasable_bytes", "Confirmed inherited history prefix bytes awaiting durability or release.", nil, nil),
	prometheus.NewDesc("startup_capture_live_releasable_bytes", "Confirmed live spool prefix bytes awaiting durability or release.", nil, nil),
}

var captureAdmissionDescs = []*prometheus.Desc{
	prometheus.NewDesc("startup_capture_admission_limit_bytes", "Active capture admission charge limit; excludes receiver dictionaries, input-log encoder state and allocator overhead.", nil, nil),
	prometheus.NewDesc("startup_capture_admission_used_bytes", "Current active capture admission charge.", nil, nil),
	prometheus.NewDesc("startup_capture_admission_peak_bytes", "Peak active capture admission charge.", nil, nil),
	prometheus.NewDesc("startup_capture_admission_waits_total", "Capture submissions blocked by the admission byte budget.", nil, nil),
	prometheus.NewDesc("startup_capture_admission_rejections_total", "Capture batches rejected for exceeding the admission byte budget.", nil, nil),
	prometheus.NewDesc("startup_capture_idle_buffer_bytes", "Idle capture buffer accounting charge, including columns and a conservative map allowance.", nil, nil),
	prometheus.NewDesc("startup_capture_admission_seconds_total", "Elapsed time of successful capture admission calls, including budget waits.", nil, nil),
	prometheus.NewDesc("startup_capture_admission_calls_total", "Successful capture admission calls.", nil, nil),
	prometheus.NewDesc("startup_capture_admission_max_seconds", "Longest successful capture admission call.", nil, nil),
}

var captureHistoryBytesDesc = prometheus.NewDesc("startup_capture_history_pending_bytes", "Encoded startup spool and journal bytes still waiting for history replay.", nil, nil)
var captureHistorySegmentsDesc = prometheus.NewDesc("startup_capture_history_pending_segments", "Nonempty startup spool files still waiting for history replay; excludes the input journal.", nil, nil)

var captureIODescs = []*prometheus.Desc{
	prometheus.NewDesc("startup_capture_operation_seconds_total", "Capture operation elapsed time, summed over independent owners.", []string{"operation"}, nil),
	prometheus.NewDesc("startup_capture_operation_calls_total", "Capture operation calls.", []string{"operation"}, nil),
	prometheus.NewDesc("startup_capture_operation_max_seconds", "Longest observed capture operation.", []string{"operation"}, nil),
	prometheus.NewDesc("startup_capture_operation_p99_seconds", "Power-of-two bucket upper bound for the lifetime 99th percentile capture operation latency.", []string{"operation"}, nil),
}

func (c *migrationCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, desc := range captureAdmissionDescs {
		ch <- desc
	}
	ch <- captureHistoryBytesDesc
	ch <- captureHistorySegmentsDesc
	for _, desc := range captureIODescs {
		ch <- desc
	}
	for _, desc := range captureStreamDescs {
		ch <- desc
	}
	for _, desc := range startupCaptureDescs {
		ch <- desc
	}
	ch <- migrationSkippedDesc
	for _, spec := range migrationMetricSpecs {
		ch <- spec.desc
	}
	ch <- storeLevelCompactionDesc
	ch <- pebbleLevelReadDesc
	ch <- storeLevelBytesDesc
	ch <- pebbleLevelTargetDesc
	ch <- pebbleLevelScoreDesc
	ch <- relayoutPausesDesc
	ch <- relayoutPauseReasonDesc
	ch <- pebbleCompactionsDesc
	ch <- pebbleCompactionBypassesDesc
	ch <- pebbleTransferMergeFallbacksDesc
	ch <- pebbleFlushBypassesDesc
	ch <- pebbleFSOpsDesc
	ch <- pebbleFSBytesDesc
	ch <- pebbleFetchStageSecondsDesc
	ch <- pebbleFetchStageCallsDesc
	ch <- storeMigrationSidecarFoldsDesc
	ch <- storeColdPackThawsDesc
	ch <- storeRangeDeletesDesc
	ch <- persisterStageSecondsDesc
	ch <- persisterStageCallsDesc
	ch <- persisterUpdateDesc
	ch <- persisterUpdateMaxDesc
}

func (c *migrationCollector) Collect(ch chan<- prometheus.Metric) {
	var pendingHistory, pendingSegments int64
	if capture := c.app.startupCaptureState.Load(); capture != nil {
		pendingHistory = max(int64(0), capture.historyPendingBytes.Load())
		pendingSegments = max(int64(0), capture.historyPendingSegments.Load())
	}
	if log := c.app.inputLog.Load(); log != nil {
		pendingHistory += max(int64(0), log.ReplayPendingBytes())
	}
	ch <- prometheus.MustNewConstMetric(captureHistoryBytesDesc, prometheus.GaugeValue, float64(pendingHistory))
	ch <- prometheus.MustNewConstMetric(captureHistorySegmentsDesc, prometheus.GaugeValue, float64(pendingSegments))
	if capture := c.app.startupCaptureState.Load(); capture != nil {
		if j := capture.journal; j != nil {
			b := &j.budget
			b.mu.Lock()
			used := b.used
			b.mu.Unlock()
			values := []float64{float64(b.limit), float64(used), float64(b.peak.Load()), float64(b.waits.Load()), float64(b.rejected.Load()), float64(j.pooledBytes.Load()), float64(j.admissionTiming.total.Load()) / 1e9, float64(j.admissionTiming.calls.Load()), float64(j.admissionTiming.maximum.Load()) / 1e9}
			for i, value := range values {
				kind := prometheus.GaugeValue
				if i == 3 || i == 4 || i == 6 || i == 7 {
					kind = prometheus.CounterValue
				}
				ch <- prometheus.MustNewConstMetric(captureAdmissionDescs[i], kind, float64(value))
			}
		}
		for i, timing := range capture.ioTimings() {
			ch <- prometheus.MustNewConstMetric(captureIODescs[0], prometheus.CounterValue, float64(timing.total)/1e9, captureOperations[i])
			ch <- prometheus.MustNewConstMetric(captureIODescs[1], prometheus.CounterValue, float64(timing.calls), captureOperations[i])
			ch <- prometheus.MustNewConstMetric(captureIODescs[2], prometheus.GaugeValue, float64(timing.maximum)/1e9, captureOperations[i])
			ch <- prometheus.MustNewConstMetric(captureIODescs[3], prometheus.GaugeValue, float64(timing.p99)/1e9, captureOperations[i])
		}
		live := 0
		var pending int64
		for _, sh := range capture.shards {
			pending += sh.pending.Load()
			if sh.live.Load() {
				live++
			}
		}
		continuing := float64(0)
		if capture.continued.Load() {
			continuing = 1
		}
		direct := float64(0)
		if capture.direct.Load() {
			direct = 1
		}
		overBudget := float64(0)
		if capture.overBudget.Load() {
			overBudget = 1
		}
		extra := []float64{float64(capture.size.Load() - capture.retiredBytes.Load()), float64(capture.rawBytes.Load()), float64(live), float64(capture.pauseExpected.Load()), continuing, float64(pending), float64(capture.replayYields.Load()), float64(capture.historyPoints.Load()), direct, overBudget, float64(capture.releasableBytes.Load()), float64(capture.retiredBytes.Load()), float64(capture.releaseFailures.Load()), float64(capture.historyReleasableBytes.Load()), float64(capture.liveReleasableBytes.Load())}
		for i, v := range extra {
			kind := prometheus.GaugeValue
			if i == 1 || i == 6 || i == 7 || i == 11 || i == 12 {
				kind = prometheus.CounterValue
			}
			ch <- prometheus.MustNewConstMetric(captureStreamDescs[i], kind, v)
		}
		values := []float64{float64(capture.size.Load()), float64(capture.points.Load()), float64(capture.replayedPoints.Load()), 0, 1}
		if capture.direct.Load() {
			values[4] = 0
		}
		if capture.fallback.Load() {
			values[3] = 1
		}
		select {
		case <-capture.sealed:
			values[4] = 0
		case <-capture.stop:
			values[4] = 0
		default:
		}
		paused := float64(0)
		if capture.paused.Load() {
			paused = 1
		}
		ch <- prometheus.MustNewConstMetric(startupCaptureDescs[5], prometheus.GaugeValue, paused)
		policy := capture.policy
		if sink := capture.sink.Load(); sink != nil {
			if admission, ok := sink.admission.(interface{ RecoveryCapacity() (int64, int64, uint64) }); ok {
				window, _, _ := admission.RecoveryCapacity()
				policy.recoveryBytes = window
			}
		}
		chosen := []float64{float64(policy.shards), float64(policy.shards), float64(policy.readBuffer), float64(policy.writeBuffer), float64(policy.recoveryBytes), float64(policy.recoveryPoints), float64(capture.writeRate.Load()), float64(capture.effectiveLimit.Load()) / 1e9, float64(capture.effectiveBytes.Load()), float64(policy.cpus), float64(capture.replayRate.Load()), float64(capture.idleCPUs.Load()) / 1000}
		for i, value := range chosen {
			ch <- prometheus.MustNewConstMetric(startupCaptureDescs[6+i], prometheus.GaugeValue, value)
		}
		for i, value := range values {
			kind := prometheus.GaugeValue
			if i == 1 || i == 2 {
				kind = prometheus.CounterValue
			}
			ch <- prometheus.MustNewConstMetric(startupCaptureDescs[i], kind, value)
		}
	}
	defer func() {
		ch <- prometheus.MustNewConstMetric(migrationSkippedDesc, prometheus.CounterValue, float64(c.skipped.Load()))
	}()
	var s migrationSnapshot
	var backendMetrics []prometheus.Metric
	defer func() {
		for _, metric := range backendMetrics {
			ch <- metric
		}
	}()
	// Start/reload/Stop can hold this lock for minutes. Never queue scrapes
	// behind them: this used to accumulate hundreds of blocked HTTP handlers.
	if !c.app.TryRLock() {
		c.skipped.Add(1)
		return
	}
	db, p, cache := c.app.MetricStore, c.app.Persister, c.app.Cache
	if c.app.Buckyd != nil {
		s.nativeRejected = c.app.Buckyd.NativeRejectedRequests()
	}
	// Pin the components until the snapshot is complete; Stop must not close
	// Pebble while a scrape reads it. Release before sending metrics downstream.
	locked := true
	defer func() {
		if locked {
			c.app.RUnlock()
		}
	}()
	// Backend write health is atomic and independent of advisory snapshots.
	// Snapshot it while lifecycle-pinned, before any optional TryLock can skip
	// the rest of this observation; emit after releasing the lifecycle lock.
	if p != nil {
		s.pebble, s.whisper = p.WriteStats()
		for _, spec := range migrationMetricSpecs {
			if spec.backendWrites {
				backendMetrics = append(backendMetrics, prometheus.MustNewConstMetric(spec.desc, spec.kind, spec.value(&s)))
			}
		}
	}
	if m := c.app.incrementalMigration.Load(); m != nil {
		s.migration = true
		s.converted, s.points, s.resumed = m.metrics.Load(), m.points.Load(), m.resumed.Load()
		s.skipped = m.skipped.Load()
		s.reclaimed = m.unlinked.Load() + m.archived.Load()
		s.maxWorkers, s.workers, s.inFlight = m.maximum, m.maximum, int(m.active.Load())
		if m.budget != nil {
			s.workers, s.inFlight, _ = m.budget.status()
		}
		if m.mu.TryLock() {
			s.failed = m.failure != ""
			// Keep completed counters while reporting no active conversions.
			s.running = m.phase != "shared" && m.phase != "cancelled" && m.phase != "failed"
			m.mu.Unlock()
		} else {
			// Only phase/failure are unavailable. Preserve independent atomic
			// counters and store health, especially backend write failures.
			s.migrationStateBusy = true
			c.skipped.Add(1)
		}
		s.waitingForSpace = m.spaceWaiting.Load() > 0
		s.workingReserved = m.working.Load()
	}
	if p != nil {
		pm, ok := p.MigrationMetrics()
		if !ok {
			c.skipped.Add(1)
			return
		}
		s.persister = true
		s.ioUsed, s.ioSlots = pm.IOUsed, pm.IOSlots
		s.reclaimQueued, s.reclaim = pm.ReclaimQueued, pm.Reclaim
		s.pebble, s.whisper = p.WriteStats()
		s.transferRequeued = p.TransferFlushRequeues()
		s.batchFallbacks = p.SharedBatchFallbacks()
		s.nameTooLongDropped = p.NameTooLongDroppedPoints()
		s.committedPoints = p.CommittedPoints()
		s.writeDroppedPoints = p.WriteDroppedPoints()
	}
	s.pendingRecoveryFailures = c.app.pendingRecoveryFailures.Load()
	if cache != nil {
		var ok bool
		if s.pendingRecovery, ok = cache.PendingRecoveryStats(); !ok {
			c.skipped.Add(1)
			return
		}
		s.cache, s.cachePoints, s.cacheMetrics = true, cache.Size(), cache.Len()
		s.realtimeIndexPending = cache.RealtimeIndexPending()
		s.cacheBytes = cache.EstimatedBytes()
		s.cachePointBytes = cache.PointBytes()
		s.recoveryWindow, s.recoveryRemaining, s.recoveryRejections = cache.RecoveryCapacity()
		s.recoveryCeiling = cache.RecoveryByteCeiling()
		s.recoveryBlocked = cache.RecoveryBlocked()
		s.nameTooLongRejected = cache.NameTooLongRejectedPoints()
		s.admission = cache.AdmissionStats()
	}
	if db != nil {
		s.orphanReclaim = db.OnlineReclaimTelemetry()
		st, sidecars, ok := db.TelemetryStats()
		if !ok {
			c.skipped.Add(1)
			return
		}
		s.store = true
		s.storeSnapshotAge = db.TelemetryAge().Seconds()
		s.sidecars = sidecars
		s.stats = storeStatsView{proof: st.Proof, coldPack: st.ColdPack, thaws: whisperio.ColdPackThaws(), classicReanchors: whisperio.ClassicReanchors(), classicReanchorPace: c.app.reanchorPacer.Stats(),
			ingestTables: st.IngestTables, ingestEntries: st.IngestEntries, ingestBytes: st.IngestBytes,
			ingestL0Bytes: st.IngestL0Bytes, ingestOverlaps: st.IngestMemtableOverlaps,
			transferBatchCommits: st.TransferBatchCommits, transferBatchEntries: st.TransferBatchEntries, transferBatchBytes: st.TransferBatchBytes,
			transferMergeAppended: st.TransferMergeAppended, transferMergeAppendedClassic: st.TransferMergeAppendedClassic, transferMergeFallbacks: st.TransferMergeFallbacks,
			flushBytes: st.FlushWriteBytes, compactionWriteBytes: st.CompactionWriteBytes, compactionReadBytes: st.CompactionReadBytes,
			readCapacity: st.ReadCapacity, readsInProgress: st.ReadsInProgress, readsQueued: st.ReadsQueued,
			blockLoadCapacity: st.BlockLoadCapacity, blockLoadsInProgress: st.BlockLoadsInProgress, blockLoadWaits: st.BlockLoadWaits,
			diskBytes: st.DiskBytes, compactionDebt: st.CompactionDebt, memTableBytes: st.MemTableBytes, walBytes: st.WALBytes,
			compactionRate: st.CompactionRate, compactionPacerBytes: st.CompactionPacerBytes, compactionPacerWaitNanos: st.CompactionPacerWaitNanos,
			compactionPacerTargetRate: st.CompactionPacerTargetRate, compactionPacerAuto: st.CompactionPacerAuto, compactionPacerBypass: st.CompactionPacerBypass != "", compactionPacerBypasses: st.CompactionPacerBypasses,
			flushRate: st.FlushRate, flushPacerTargetRate: st.FlushPacerTargetRate, flushPacerWaitNanos: st.FlushPacerWaitNanos, flushPacerBytes: st.FlushPacerBytes,
			flushPacerAuto: st.FlushPacerAuto, flushPacerBypass: st.FlushPacerBypass != "", flushPacerBypasses: st.FlushPacerBypasses,
			writeStalls: st.WriteStalls, writeStallSeconds: float64(st.WriteStallNanos) / 1e9,
			l0Files: st.L0Files, l0Sublevels: st.L0Sublevels, compactionsInProgress: st.CompactionsInProgress,
			cacheHits: st.CacheHits, cacheMisses: st.CacheMisses,
			levelCompacted: st.LevelCompactedBytes, levelRead: st.LevelReadBytes, levelBytes: st.LevelBytes, levelTargets: st.LevelTargetBytes, levelScores: st.LevelScores,
			relayout: st.Relayout, rangeDeletes: st.ContinuationRangeDeletes, invalidPoints: whisperio.InvalidContinuationPoints(), skippedBlockDeletes: whisperio.SkippedBlockDeletes(), unallocatedGroupSkips: whisperio.UnallocatedGroupSkips(), compactOnceRunning: st.CompactOnceRunning,
			purgeFound: st.PurgeFound, purgeRemoved: st.PurgeRemoved, purgeRunning: st.PurgeRunning,
			blockCacheBytes: st.CacheBytes, tableCacheEntries: st.TableCacheEntries, stateCache: st.StateCache,
			compactionKinds: st.CompactionKinds, fs: st.FS, importFolds: importSidecarFoldCounts(), fetch: db.FetchTimings(),
		}
	}
	c.app.RUnlock()
	locked = false
	for _, spec := range migrationMetricSpecs {
		if spec.backendWrites || spec.migrationState && s.migrationStateBusy || spec.store && !s.store || spec.persister && !s.persister || spec.migration && !s.migration || spec.cache && !s.cache {
			continue
		}
		ch <- prometheus.MustNewConstMetric(spec.desc, spec.kind, spec.value(&s))
	}
	if s.persister {
		for _, stage := range stagetime.Snapshot() {
			name := stage.Stage.String()
			ch <- prometheus.MustNewConstMetric(persisterStageSecondsDesc, prometheus.CounterValue, stage.Seconds, name)
			ch <- prometheus.MustNewConstMetric(persisterStageCallsDesc, prometheus.CounterValue, float64(stage.Calls), name)
		}
		buckets, count, sum := stagetime.UpdateHistogram()
		ch <- prometheus.MustNewConstHistogram(persisterUpdateDesc, count, sum, buckets)
		ch <- prometheus.MustNewConstMetric(persisterUpdateMaxDesc, prometheus.GaugeValue, stagetime.TakeUpdateMax().Seconds())
	}
	if s.store {
		for _, site := range store.RangeDeleteCounts() {
			ch <- prometheus.MustNewConstMetric(storeRangeDeletesDesc, prometheus.CounterValue, float64(site.Count), site.Site)
		}
		for _, thaw := range []struct {
			reason string
			count  uint64
		}{{"append", s.stats.thaws.Appends}, {"patch", s.stats.thaws.Patches}, {"rewrite", s.stats.thaws.Rewrites}, {"unpack", s.stats.thaws.Unpacks}} {
			ch <- prometheus.MustNewConstMetric(storeColdPackThawsDesc, prometheus.CounterValue, float64(thaw.count), thaw.reason)
		}
		for _, reason := range []string{"low_free_space", "compaction_debt", "disk_usage_error"} {
			ch <- prometheus.MustNewConstMetric(relayoutPausesDesc, prometheus.CounterValue, float64(s.stats.relayout.Pauses[reason]), reason)
			active := 0.0
			if s.stats.relayout.Paused && s.stats.relayout.PauseReason == reason {
				active = 1
			}
			ch <- prometheus.MustNewConstMetric(relayoutPauseReasonDesc, prometheus.GaugeValue, active, reason)
		}
		for _, stage := range []struct {
			name   string
			timing store.FetchTiming
		}{{"body", s.stats.fetch.Body}, {"read_view_close", s.stats.fetch.ReadViewClose}, {"iterator_close", s.stats.fetch.IteratorClose}} {
			ch <- prometheus.MustNewConstMetric(pebbleFetchStageSecondsDesc, prometheus.CounterValue, float64(stage.timing.Nanoseconds)/1e9, stage.name)
			ch <- prometheus.MustNewConstMetric(pebbleFetchStageCallsDesc, prometheus.CounterValue, float64(stage.timing.Calls), stage.name)
		}
		for reason, count := range s.stats.compactionPacerBypasses {
			ch <- prometheus.MustNewConstMetric(pebbleCompactionBypassesDesc, prometheus.CounterValue, float64(count), reason)
		}
		for reason, count := range s.stats.transferMergeFallbacks {
			ch <- prometheus.MustNewConstMetric(pebbleTransferMergeFallbacksDesc, prometheus.CounterValue, float64(count), reason)
		}
		for reason, count := range s.stats.flushPacerBypasses {
			ch <- prometheus.MustNewConstMetric(pebbleFlushBypassesDesc, prometheus.CounterValue, float64(count), reason)
		}
		k := s.stats.compactionKinds
		for _, kind := range []struct {
			name  string
			count uint64
		}{{"default", k.Default}, {"delete_only", k.DeleteOnly}, {"elision_only", k.ElisionOnly}, {"move", k.Move}, {"read", k.Read}, {"rewrite", k.Rewrite}, {"multi_level", k.MultiLevel}} {
			ch <- prometheus.MustNewConstMetric(pebbleCompactionsDesc, prometheus.CounterValue, float64(kind.count), kind.name)
		}
		for _, fold := range s.stats.importFolds {
			ch <- prometheus.MustNewConstMetric(storeMigrationSidecarFoldsDesc, prometheus.CounterValue, float64(fold.count), fold.result)
		}
		for op, opName := range store.FSOpNames {
			for kind, kindName := range store.FSKindNames {
				ch <- prometheus.MustNewConstMetric(pebbleFSOpsDesc, prometheus.CounterValue, float64(s.stats.fs.Ops[op][kind]), opName, kindName)
				if op == store.FSRead || op == store.FSWrite {
					ch <- prometheus.MustNewConstMetric(pebbleFSBytesDesc, prometheus.CounterValue, float64(s.stats.fs.Bytes[op][kind]), opName, kindName)
				}
			}
		}
		for level := range s.stats.levelCompacted {
			l := strconv.Itoa(level)
			ch <- prometheus.MustNewConstMetric(storeLevelCompactionDesc, prometheus.CounterValue, float64(s.stats.levelCompacted[level]), l)
			ch <- prometheus.MustNewConstMetric(pebbleLevelReadDesc, prometheus.CounterValue, float64(s.stats.levelRead[level]), l)
			ch <- prometheus.MustNewConstMetric(storeLevelBytesDesc, prometheus.GaugeValue, float64(s.stats.levelBytes[level]), l)
			ch <- prometheus.MustNewConstMetric(pebbleLevelTargetDesc, prometheus.GaugeValue, float64(s.stats.levelTargets[level]), l)
			ch <- prometheus.MustNewConstMetric(pebbleLevelScoreDesc, prometheus.GaugeValue, s.stats.levelScores[level], l)
		}
	}
}
