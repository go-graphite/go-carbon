package v2core

import (
	"context"
	"encoding/json"
	"errors"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// Replay atomically commits one bounded batch of logical sample rows to an
// offline packed owner. Replay uses existing part scopes and application
// policies. It accepts archive rows whose rollups have already been resolved.
// An identical batch already referenced by the catalog is a no-op.
//
// If an error occurs at commit, reopen the owner and retry the same input.
// Recovery uses the catalog as the sole authority for visibility.
func Replay(ctx context.Context, path string, rows iter.Seq2[v2part.Row, error]) (L0Stats, error) {
	return replay(ctx, path, rows, nil, nil)
}

func replay(ctx context.Context, path string, rows iter.Seq2[v2part.Row, error], wrap func(l0FS) l0FS, observe func(l0Step)) (_ L0Stats, err error) {
	if rows == nil {
		return L0Stats{}, errors.New("native replay requires an input stream")
	}
	e, err := OpenReadOnly(ctx, path)
	if err != nil {
		return L0Stats{}, err
	}
	defer func() { err = errors.Join(err, e.Close()) }()
	if err := e.checkOfflineWriter(); err != nil {
		return L0Stats{}, err
	}
	state := replayState{meta: e.meta, stats: e.l0Stats}
	return state.apply(ctx, e, rows, wrap, observe)
}

// The exclusive writer's catalog cursor is separate from the immutable
// view hydrated at open. Archive bindings cannot change while it owns the root.
type replayState struct {
	meta        catalog
	stats       L0Stats
	publish     func([]pendingRun, catalog, L0Stats)
	diagnostics *WriterObservation
}

var errReplayReopen = errors.New("reopen the native owner after an uncertain replay commit")

func (s *replayState) apply(ctx context.Context, e *Engine, rows iter.Seq2[v2part.Row, error], wrap func(l0FS) l0FS, observe func(l0Step)) (_ L0Stats, err error) {
	runs, count, err := e.replayRuns(ctx, rows)
	if err != nil {
		return L0Stats{}, err
	}
	if count == 0 {
		return s.stats, nil
	}
	image, err := e.encodeL0(ctx, runs)
	if err != nil {
		return L0Stats{}, err
	}
	segment := l0Segment{Digest: l0Digest(image), Bytes: int64(len(image)), Rows: count, image: image}
	if _, seen := e.applied[segment.Digest]; seen {
		return s.stats, nil
	}
	for _, pending := range s.meta.Pending {
		if pending.Digest == segment.Digest {
			return s.stats, nil
		}
	}
	stats := s.stats
	if err := stats.add(segment, e.l0RowLimit()); err != nil {
		return L0Stats{}, err
	}
	if err := ctx.Err(); err != nil {
		return L0Stats{}, err
	}
	o := s.diagnostics
	if o != nil {
		finish := o.startSeal()
		defer func() { finish(err) }()
	}
	dir, err := makeL0Directory(e.root, e.catalogOwner)
	if err != nil {
		return L0Stats{}, err
	}
	if err := cleanL0(e.root, dir, s.meta.Pending, e.retired); err != nil {
		return L0Stats{}, err
	}
	var fs l0FS = ownerL0FS{e.root}
	if wrap != nil {
		fs = wrap(fs)
	}
	var flushStarted time.Time
	if o != nil {
		flushStarted = o.now()
	}
	err = writeL0(fs, dir, segment, observe)
	if o != nil {
		o.flush(flushStarted, segment, err)
	}
	if err != nil {
		return L0Stats{}, err
	}
	if err := ctx.Err(); err != nil {
		return L0Stats{}, errors.Join(err, fs.Remove(filepath.Join(dir, segment.Digest+".run")), syncL0Dir(fs, dir))
	}
	meta := s.meta
	meta.Version = max(meta.Version, pendingCatalogVersion)
	segment.image = nil
	meta.Pending = append(slices.Clip(meta.Pending), segment)
	if err := commitL0(filepath.Join(e.path, e.catalogOwner), meta, observe); err != nil {
		return L0Stats{}, errors.Join(errReplayReopen, err)
	}
	s.meta, s.stats = meta, stats
	if s.publish != nil {
		s.publish(runs, meta, stats)
	}
	if o != nil {
		o.pending.Store(&stats)
		o.seals.Add(1)
	}
	return stats, nil
}

func (e *Engine) checkOfflineWriter() error {
	if e.catalogOwner != firstOwner {
		return errors.New("native writes require a bootstrapped packed owner")
	}
	if info, err := e.root.Lstat("restart.lock"); err != nil || !info.Mode().IsRegular() {
		return errors.Join(errors.New("native writes require a committed owner lock"), err)
	}
	if _, err := e.root.Lstat("restart.json"); !errors.Is(err, os.ErrNotExist) {
		return errors.Join(errors.New("native writes require an offline owner root"), err)
	}
	return nil
}

func commitL0(path string, meta catalog, observe func(l0Step)) (err error) {
	raw, err := json.Marshal(meta)
	if err != nil {
		return err
	}
	db, err := pebble.Open(path, &pebble.Options{ErrorIfNotExists: true})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, db.Close()) }()
	l0Reached(observe, l0CatalogPrepared)
	if err := db.Set(catalogKey, raw, pebble.Sync); err != nil {
		return err
	}
	l0Reached(observe, l0Committed)
	return nil
}
