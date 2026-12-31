package v2core

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"slices"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// RollupOptions activates classic closed-window evaluation for the packed
// owner's application policies. Through is an exclusive Unix-second fence.
// MaxBatches bounds new policy batches per invocation (zero runs to completion).
type RollupOptions struct {
	Through    int64
	Workers    int
	MaxBatches int
}

// RollupStats describes the work of one invocation. Cursor is the last
// committed packed ID. Readers see the new fence once Complete is true.
type RollupStats struct {
	Through  int64
	Cursor   uint64
	Batches  int
	Chunks   int
	Windows  int
	Bytes    uint64
	Complete bool

	WorkerLimit int
	PeakWorkers int
	WorkerJobs  uint64
	// Scratch counts logical input bytes at rollupScratchCellBytes per
	// admitted cell, including previous-generation cells.
	ScratchLimitBytes uint64
	ScratchPeakBytes  uint64
	ScratchRetries    int
	// StagePeakBytes counts encoded temporary SST bytes in the largest batch.
	StagePeakBytes uint64
}

func (e *Engine) validateRollups(opts MaintenanceOptions) error {
	if opts.Rollup == nil {
		return nil
	}
	o := opts.Rollup
	if opts.Scope != nil || o.Through <= 0 || o.Through > math.MaxUint32 ||
		o.Workers < 1 || o.Workers > maxRollupWorkers || o.MaxBatches < 0 {
		return errors.New("native rollups require the whole owner, a valid Unix fence, 1–8 workers and a nonnegative batch limit")
	}
	if state := e.meta.Rollups; state != nil {
		if state.Current != nil && o.Through < state.Current.Through ||
			state.Building != nil && o.Through < state.Building.Through {
			return errors.New("native rollup fence cannot move backwards")
		}
	}
	return nil
}

func (e *Engine) rollupInputDigest() v2part.Digest {
	h := sha256.New()
	_, _ = h.Write([]byte(e.packed.header.DictionarySHA256))
	// Open and compaction expose the part descriptors in SST digest order.
	for _, p := range e.parts {
		_, _ = h.Write(p.info.Descriptor[:])
	}
	var digest v2part.Digest
	h.Sum(digest[:0])
	return digest
}

func (e *Engine) sealRollups(ctx context.Context, db *pebble.DB, opts maintenanceOptions, stats *RollupStats) error {
	request := rollupCheckpoint{Through: opts.Rollup.Through, Input: e.rollupInputDigest()}
	stats.Through = request.Through
	stats.WorkerLimit = opts.Rollup.Workers
	stats.ScratchLimitBytes = maxRollupScratchCells * rollupScratchCellBytes
	var workers rollupWorkerStats
	defer func() {
		stats.PeakWorkers = int(workers.peak.Load())
		stats.WorkerJobs = workers.completed.Load()
	}()
	if err := e.prepareRollupDirectory(); err != nil {
		return err
	}
	if err := e.clearRollupStage(ctx); err != nil {
		return err
	}
	checkpoint := request
	var building, discard []rollupChunk
	if state := e.meta.Rollups; state != nil {
		if state.Current != nil && request.sameInput(*state.Current) {
			stats.Cursor, stats.Complete = state.Current.Cursor, true
			return nil
		}
		if state.Building != nil {
			if request.sameInput(*state.Building) {
				checkpoint = *state.Building
				building = slices.Clone(e.rollups.building)
			} else {
				discard = e.rollups.building
			}
		}
	}
	files := maps.Clone(e.files)
	ids := slices.Sorted(maps.Keys(e.packed.byID))
	sources := indexRollupSources(e.parts)
	first, _ := slices.BinarySearch(ids, checkpoint.Cursor)
	if checkpoint.Cursor != 0 {
		first++
	}
	inputs := make([]rollupInput, rollupBatchNames)
	workspaces := make([]sealrollup.Workspace, opts.Rollup.Workers)
	for first < len(ids) {
		if err := ctx.Err(); err != nil {
			return err
		}
		n := min(rollupBatchNames, len(ids)-first)
		for {
			cells, err := e.readRollupInputs(ctx, sources, ids[first:first+n], inputs[:n])
			stats.ScratchPeakBytes = max(stats.ScratchPeakBytes, uint64(cells)*rollupScratchCellBytes)
			if err == nil {
				break
			}
			if !errors.Is(err, errRollupScratch) || n == 1 {
				return err
			}
			// Retry a shorter prefix. A failed read can leave partial scratch.
			inputs = make([]rollupInput, rollupBatchNames)
			stats.ScratchRetries++
			n /= 2
		}
		first += n
		planned, err := planClosedRollups(ctx, checkpoint.Through, inputs[:n], workspaces, &workers)
		if err != nil {
			return err
		}
		checkpoint.Cursor = ids[first-1]
		jobs := partitionRollups(planned)
		chunks, err := e.stageRollupChunks(ctx, opts, checkpoint, jobs, &workers)
		if err != nil {
			return err
		}
		var stageBytes uint64
		for i := range chunks {
			stageBytes += chunks[i].desc.Bytes
		}
		stats.StagePeakBytes = max(stats.StagePeakBytes, stageBytes)
		checkpoint.Chunks += len(chunks)
		building = append(building, chunks...)
		complete := first == len(ids)
		if err := e.commitRollupBatch(ctx, db, opts, checkpoint, complete, building, chunks, discard, files); err != nil {
			return err
		}
		if len(chunks) != 0 {
			if err := e.removeRollupStage(); err != nil {
				return err
			}
		}
		discard = nil
		stats.Cursor, stats.Complete = checkpoint.Cursor, complete
		stats.Batches++
		stats.Chunks += len(chunks)
		for i := range chunks {
			stats.Windows += len(jobs[i].cells)
		}
		stats.Bytes += stageBytes
		if opts.Rollup.MaxBatches != 0 && stats.Batches == opts.Rollup.MaxBatches {
			break
		}
	}
	return nil
}

func (e *Engine) commitRollupBatch(ctx context.Context, db *pebble.DB, opts maintenanceOptions, checkpoint rollupCheckpoint, complete bool,
	building, chunks, discard []rollupChunk, files map[string]struct{}) (err error) {
	next := *e.ownerView
	next.files = files
	next.meta.Version = rollupCatalogVersion
	state := rollupState{Building: &checkpoint}
	if old := e.meta.Rollups; old != nil {
		state.Current = old.Current
	}
	next.rollups.building = building
	batch := db.NewBatch()
	defer func() { err = errors.Join(err, batch.Close()) }()
	if len(discard) != 0 {
		if err := dropRollupBindings(batch, *e.meta.Rollups.Building); err != nil {
			return err
		}
	}
	retire := [][]rollupChunk{discard}
	if complete {
		if state.Current != nil {
			if err := dropRollupBindings(batch, *state.Current); err != nil {
				return err
			}
			retire = append(retire, e.rollups.current)
		}
		state.Current, state.Building = &checkpoint, nil
		next.rollups.current, next.rollups.building = building, nil
	}
	next.meta.Rollups = &state
	for _, chunk := range chunks {
		if err := chunk.write(batch, checkpoint); err != nil {
			return err
		}
	}
	meta, err := json.Marshal(next.meta)
	if err != nil {
		return err
	}
	if err := batch.Set(catalogKey, meta, nil); err != nil {
		return err
	}
	deadline, err := retirementDeadline(opts.now(), opts.RetainFor)
	if err != nil {
		return err
	}
	for _, list := range retire {
		for _, chunk := range list {
			if err := chunk.file().record(batch, deadline); err != nil {
				return err
			}
		}
	}
	if err := opts.reach(rollupCatalogPrepared); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		e.reopenRequired = true
		return err
	}
	// Maintain holds the owner lock across batches. Older readers own the
	// previous file map. Publish the new in-memory cursor only after Sync.
	for _, chunk := range chunks {
		files[chunk.file().path()] = struct{}{}
	}
	for _, list := range retire {
		for _, chunk := range list {
			file := chunk.file()
			delete(files, file.path())
			e.retired[file] = deadline
		}
	}
	e.ownerView = &next
	return opts.reach(rollupCheckpointCommitted)
}

func dropRollupBindings(batch *pebble.Batch, checkpoint rollupCheckpoint) error {
	first := checkpoint.prefix()
	// Use the exclusive successor of the generation prefix.
	last := slices.Clone(first)
	for i := len(last) - 1; i >= 0; i-- {
		if last[i] != 255 {
			last[i]++
			return batch.DeleteRange(first, last[:i+1], nil)
		}
	}
	panic("rollup namespace has a finite upper bound")
}
