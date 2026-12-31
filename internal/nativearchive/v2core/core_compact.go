package v2core

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

var errReopenMaintenance = errors.New("reopen the native owner after an uncertain maintenance commit")

// MaintenanceOptions controls explicit offline compaction. A nil Scope
// processes every scope with pending rows in a separate catalog transaction.
// RetainFor is a minimum interval before a replaced file can be removed.
// MaxPartBytes bounds each staged output, including its SST overhead.
type MaintenanceOptions struct {
	Scope        *v2part.Scope
	RetainFor    time.Duration
	MaxPartBytes uint64
	Rollup       *RollupOptions
}

// MaintenanceStats is the work completed by this invocation. DeferredFiles
// remain in the retirement catalog because of their deadline or a live pin.
type MaintenanceStats struct {
	ScopesCompacted int
	PartsReplaced   int
	SegmentsRetired int
	WrittenBytes    uint64
	RemovedFiles    int
	RemovedBytes    uint64
	DeferredFiles   int
	Rollup          *RollupStats `json:",omitempty"`
}

type maintenanceStep uint8

const (
	partWritten maintenanceStep = iota + 1
	partSynced
	partLinked
	retirementPrepared
	inventoryCommitted
	beforeRetiredUnlink
	afterRetiredUnlink
	beforeRetirementClear
	rollupChunksWritten
	rollupChunksSynced
	rollupDirectorySynced
	rollupCatalogPrepared
	rollupCheckpointCommitted
)

type maintenanceOptions struct {
	MaintenanceOptions
	now     func() time.Time
	observe func(maintenanceStep) error
}

func (o maintenanceOptions) reach(step maintenanceStep) error {
	if o.observe == nil {
		return nil
	}
	return o.observe(step)
}

// OpenMaintenance opens a bootstrapped packed owner under its existing
// exclusive root lock. Snapshots can remain open across Maintain calls.
func OpenMaintenance(ctx context.Context, path string) (*Engine, error) {
	e, err := openOwner(ctx, path, false)
	if err != nil {
		return nil, err
	}
	if err := e.checkOfflineWriter(); err != nil {
		return nil, errors.Join(err, e.Close())
	}
	e.maintenance = true
	e.snapshots = make(map[*ownerView]int)
	e.obsolete = make(map[*v2part.PinnedPart]string)
	if e.retired == nil {
		e.retired = make(map[retiredFile]int64)
	}
	return e, nil
}

// Maintain folds the pending view into the selected sealed parts and sweeps
// eligible retirements. After an error, reopen to resolve any uncertain
// commit and retry. A scope with no pending rows needs no replacement.
func (e *Engine) Maintain(ctx context.Context, opts MaintenanceOptions) (MaintenanceStats, error) {
	return e.maintain(ctx, maintenanceOptions{MaintenanceOptions: opts, now: time.Now})
}

func (e *Engine) maintain(ctx context.Context, opts maintenanceOptions) (stats MaintenanceStats, err error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.closing {
		return stats, os.ErrClosed
	}
	if !e.maintenance {
		return stats, errors.New("native owner was opened without maintenance access")
	}
	if e.reopenRequired {
		return stats, errReopenMaintenance
	}
	if opts.RetainFor < 0 || opts.MaxPartBytes == 0 {
		return stats, errors.New("native maintenance requires nonnegative retention and a positive part byte limit")
	}
	if err := e.validateRollups(opts.MaintenanceOptions); err != nil {
		return stats, err
	}
	if err := ctx.Err(); err != nil {
		return stats, err
	}
	var scopes []v2part.Scope
	if opts.Scope != nil {
		if _, ok := e.byScope[*opts.Scope]; !ok {
			return stats, os.ErrNotExist
		}
		scopes = append(scopes, *opts.Scope)
	} else {
		for _, p := range e.parts {
			if len(e.pending[p.info.Scope]) != 0 {
				scopes = append(scopes, p.info.Scope)
			}
		}
	}
	if err := e.clearPartStage(ctx); err != nil {
		return stats, err
	}
	if len(e.pending) == 0 && len(e.retired) == 0 && opts.Rollup == nil {
		return stats, nil
	}
	db, err := pebble.Open(filepath.Join(e.path, e.catalogOwner), &pebble.Options{ErrorIfNotExists: true})
	if err != nil {
		return stats, err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	for _, scope := range scopes {
		if len(e.pending[scope]) != 0 {
			if err := e.compactScope(ctx, db, scope, opts, &stats); err != nil {
				return stats, err
			}
		}
	}
	if opts.Rollup != nil {
		stats.Rollup = &RollupStats{}
		if err := e.sealRollups(ctx, db, opts, stats.Rollup); err != nil {
			return stats, err
		}
	}
	return stats, e.collectRetired(ctx, db, opts, &stats)
}

func (e *Engine) compactScope(ctx context.Context, db *pebble.DB, scope v2part.Scope, opts maintenanceOptions, stats *MaintenanceStats) (err error) {
	index := e.byScope[scope]
	old := e.parts[index]
	next := *e.ownerView
	next.meta.Version = max(next.meta.Version, maintenanceCatalogVersion)
	next.files = maps.Clone(e.files)
	next.meta.Pending = make([]l0Segment, 0, len(e.meta.Pending))
	var retired []retiredFile
	for _, s := range e.meta.Pending {
		if ordinal := slices.Index(s.scopes, scope); ordinal >= 0 {
			at, folded := slices.BinarySearch(s.Folded, ordinal)
			if !folded {
				s.Folded = slices.Insert(slices.Clone(s.Folded), at, ordinal)
			}
		}
		if len(s.Folded) == len(s.scopes) {
			file := retiredFile{retiredSegment, s.Digest}
			retired = append(retired, file)
			delete(next.files, file.path())
			next.l0Stats.Segments--
			next.l0Stats.Rows -= s.Rows
			next.l0Stats.Bytes -= s.Bytes
		} else {
			next.meta.Pending = append(next.meta.Pending, s)
		}
	}
	segments := len(retired)
	if segments > 0 {
		next.applied = maps.Clone(e.applied)
		if next.applied == nil {
			next.applied = make(map[string]struct{})
		}
		for _, file := range retired {
			next.applied[file.digest] = struct{}{}
		}
	}

	replacement, err := e.stageCompactedPart(ctx, old, opts)
	if err != nil {
		return err
	}
	stats.WrittenBytes += replacement.info.Bytes
	replaced := replacement.pin != nil
	adopted := false
	if replaced {
		defer func() {
			if !adopted {
				err = errors.Join(err, replacement.pin.Close())
			}
		}()
		retired = append(retired, retiredFile{retiredPart, partDigest(old.info.SHA256)})
		delete(next.files, old.info.Name)
		next.files[replacement.info.Name] = struct{}{}
		next.parts = slices.Clone(e.parts)
		next.parts[index] = replacement
		next.byScope = make(map[v2part.Scope]int, len(next.parts))
		slices.SortFunc(next.parts, comparePartDigest)
		for i, p := range next.parts {
			next.byScope[p.info.Scope] = i
		}
	}
	next.pending = maps.Clone(e.pending)
	delete(next.pending, scope)

	batch := db.NewBatch()
	defer func() { err = errors.Join(err, batch.Close()) }()
	meta, err := json.Marshal(next.meta)
	if err != nil {
		return err
	}
	if err := batch.Set(catalogKey, meta, nil); err != nil {
		return err
	}
	if replaced {
		if err := batch.Delete(partBinding(old.info.SHA256), nil); err != nil {
			return err
		}
		if err := batch.Set(partBinding(replacement.info.SHA256), replacement.raw, nil); err != nil {
			return err
		}
	}
	deadline, err := retirementDeadline(opts.now(), opts.RetainFor)
	if err != nil {
		return err
	}
	for _, file := range retired {
		if err := file.record(batch, deadline); err != nil {
			return err
		}
	}
	if err := opts.reach(retirementPrepared); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := batch.Commit(pebble.Sync); err != nil {
		e.reopenRequired = true
		return err
	}
	e.ownerView = &next
	adopted = true
	if replaced {
		e.obsolete[old.pin] = old.info.Name
		stats.PartsReplaced++
	}
	for _, file := range retired {
		e.retired[file] = deadline
	}
	stats.ScopesCompacted++
	stats.SegmentsRetired += segments
	if err := opts.reach(inventoryCommitted); err != nil {
		return err
	}
	return e.clearPartStage(ctx)
}
