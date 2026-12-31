package v2core

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"os"
	"path/filepath"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// Writer owns a bootstrapped packed root and commits bounded applications.
// Its caller must serialize Apply and Close.
type Writer struct {
	diagnostics *WriterObservation
	owner       *Engine
	state       replayState
	failed      error
	closeErr    error
}

type writerStartStep uint8

const (
	writerLocked writerStartStep = iota + 1
	writerHydrated
	writerRecovering
)

// OpenWriter acquires the existing root lock, validates the catalog and its
// referenced data, and discards unpublished L0 files before admitting writes.
func OpenWriter(ctx context.Context, root string) (*Writer, error) {
	return openWriter(ctx, root, false, nil)
}

func openWriter(ctx context.Context, root string, reads bool, observe func(writerStartStep) error) (_ *Writer, err error) {
	e, err := lockOwner(ctx, root, false)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			err = errors.Join(err, e.Close())
		}
	}()
	reach := func(step writerStartStep) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if observe != nil {
			return observe(step)
		}
		return nil
	}
	if err := reach(writerLocked); err != nil {
		return nil, err
	}
	if _, err := e.root.Lstat("prometheus/imported"); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			err = errors.New("imported inventory requires a sealed-only root")
		}
		return nil, err
	}
	if reads {
		e.rollupPins = make(map[string]*v2part.PinnedPart)
	}
	if err := e.load(ctx, e.root); err != nil {
		return nil, err
	}
	if err := e.checkOfflineWriter(); err != nil {
		return nil, err
	}
	if err := reach(writerHydrated); err != nil {
		return nil, err
	}
	dir := filepath.Join(e.catalogOwner, l0Directory)
	info, err := e.root.Lstat(dir)
	switch {
	case errors.Is(err, os.ErrNotExist):
	case err != nil:
		return nil, err
	case !info.IsDir():
		return nil, fmt.Errorf("%s must be a directory", dir)
	default:
		if err := reach(writerRecovering); err != nil {
			return nil, err
		}
		if err := cleanL0(e.root, dir, e.meta.Pending, e.retired); err != nil {
			return nil, err
		}
		if err := syncL0Dir(ownerL0FS{e.root}, dir); err != nil {
			return nil, err
		}
	}
	diagnostics := newWriterObservation(e.ownerView, time.Now)
	w := &Writer{owner: e, diagnostics: diagnostics, state: replayState{meta: e.meta, stats: e.l0Stats, diagnostics: diagnostics}}
	if reads {
		if err := e.indexRecoveredPending(ctx); err != nil {
			return nil, err
		}
		w.state.publish = e.publishPending
	}
	return w, nil
}

// Apply commits archive rows using the catalog's admitted scopes and
// application policies. It acknowledges an identical committed batch as a
// no-op, including after a restart.
func (w *Writer) Apply(ctx context.Context, rows iter.Seq2[v2part.Row, error]) (L0Stats, error) {
	if w.owner == nil {
		return L0Stats{}, os.ErrClosed
	}
	if w.failed != nil {
		return L0Stats{}, w.failed
	}
	if rows == nil {
		return L0Stats{}, errors.New("native application requires an input stream")
	}
	return w.apply(ctx, rows, nil)
}

func (w *Writer) apply(ctx context.Context, rows iter.Seq2[v2part.Row, error], observe func(l0Step)) (L0Stats, error) {
	if err := ctx.Err(); err != nil {
		return L0Stats{}, err
	}
	stats, err := w.state.apply(ctx, w.owner, rows, nil, observe)
	if errors.Is(err, errReplayReopen) {
		w.failed = err
	}
	return stats, err
}

// Close releases every pin before relinquishing the root lock.
func (w *Writer) Close() error {
	if w.owner != nil {
		w.closeErr = errors.Join(w.failed, w.owner.Close())
		w.owner = nil
		w.state = replayState{}
	}
	return w.closeErr
}

// Observation returns the process-local counters for this writer.
func (w *Writer) Observation() *WriterObservation { return w.diagnostics }
