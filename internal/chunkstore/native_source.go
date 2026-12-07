package chunkstore

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/cockroachdb/pebble"
)

// NativeSource pins only committed native history. Expiration and ordinary
// writes may continue; no application configuration or input fence is needed.
type NativeSource struct {
	mu           sync.RWMutex
	store        *Store
	view         *pebble.Snapshot
	closed       bool
	pending      map[string]struct{}
	checkCurrent bool
	windowOnly   bool
	// SnapshotStartedAt precedes the MVCC pin. Backfill must also cover queued
	// and late event timestamps; this is a commit boundary, not an event watermark.
	SnapshotStartedAt time.Time
	SnapshotPinnedAt  time.Time
	MergeSession      string
}

// SetNativeReady fences incomplete conversion/recovery without imposing
// expiration/config/pressure admission on a native snapshot.
func (s *Store) SetNativeReady(ready func() error) { s.nativeReady = ready }
func (s *Store) checkNativeReady() error {
	if s.nativeReady != nil {
		return s.nativeReady()
	}
	return nil
}

func (s *Store) PinNativeSource() (*NativeSource, error) {
	return s.pinNativeSource("", false)
}

// PinNativeMergeSource exports committed history even for queued or revised
// names. The caller owns post-cutover delta backfill and absent-only import.
func (s *Store) PinNativeMergeSource(session string) (*NativeSource, error) {
	if session == "" || len(session) > 128 || strings.ContainsAny(session, "\r\n") {
		return nil, ErrFormat
	}
	return s.pinNativeSource(session, false)
}

// PinNativeWindowSource pins committed history for non-destructive repair of
// closed windows. Queued writes and later revisions cannot invalidate the pinned
// history: imports preserve target values and callers must verify every donor
// again before declaring the window complete. Full-history export is forbidden.
func (s *Store) PinNativeWindowSource() (*NativeSource, error) {
	return s.pinNativeSource("", true)
}

func (s *Store) pinNativeSource(session string, windowOnly bool) (*NativeSource, error) {
	if err := errors.Join(s.checkNativeReady(), s.fileOwnershipError(), s.nativeDiskCheck()); err != nil {
		return nil, err
	}
	started := time.Now().UTC()
	source := &NativeSource{store: s, view: s.db.NewSnapshot(), windowOnly: windowOnly, checkCurrent: !windowOnly && session == "" && (s.nativePendingSnapshot != nil || s.nativePendingCheck != nil), MergeSession: session, SnapshotStartedAt: started, SnapshotPinnedAt: time.Now().UTC()}
	if source.checkCurrent && s.nativePendingCheck == nil {
		pending, err := s.nativePendingSnapshot()
		if err != nil {
			source.view.Close()
			return nil, err
		}
		source.pending = pending
	}
	return source, nil
}

// The callback is installed before listeners start. It captures queued source
// names once per pin; the export hot path never takes cache/metric locks.
func (s *Store) SetNativePendingSnapshot(snapshot func() (map[string]struct{}, error)) {
	s.nativePendingSnapshot = snapshot
}

// SetNativePendingCheck avoids copying the complete live cache at pin time.
// Exports check only requested names, before taking the current revision view:
// a pending name is omitted, or a concurrent flush changes its revision and is
// omitted by that view. Names queued after the pin may also be deferred.
// The callback is installed before listeners start and must include in-flight
// writes and recovery names until their committed revisions are visible.
func (s *Store) SetNativePendingCheck(check func(string) bool) {
	s.nativePendingCheck = check
}
func (s *NativeSource) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.view.Close()
}

// NativeFreshSource selects a flush-and-snapshot export instead of a pinned
// session. Pin identifiers are 32 hexadecimal characters.
const NativeFreshSource = "fresh"

func (s *Store) WriteFreshNativeSource(ctx context.Context, names []string, out io.Writer, flush func(context.Context, []string) error) (err error) {
	if err := ValidateNativeNames(names); err != nil {
		return err
	}
	seen := make(map[string]struct{}, len(names))
	for _, name := range names {
		if err := validateName(name); err != nil {
			return err
		}
		if _, ok := seen[name]; ok {
			return errors.New("duplicate native name")
		}
		seen[name] = struct{}{}
	}
	ctx, cancel := s.NativeTransferContext(ctx)
	defer cancel()
	release, err := s.admitNativeExport(ctx)
	if err != nil {
		return err
	}
	defer release()
	if err := s.checkNativeReady(); err != nil {
		return err
	}
	if len(names) != 0 {
		if err := flush(ctx, names); err != nil {
			return err
		}
	}
	source, err := s.PinNativeSource()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, source.Close()) }()
	return source.writeWindow(ctx, names, out, nil)
}

func (s *NativeSource) Write(ctx context.Context, names []string, out io.Writer) error {
	return s.WriteWindow(ctx, names, out, nil)
}

func (s *NativeSource) WriteWindow(ctx context.Context, names []string, out io.Writer, window *NativeWindow) error {
	if err := window.Validate(); err != nil {
		return err
	}
	if s.windowOnly && (window == nil || window.Until > s.SnapshotStartedAt.Unix()) {
		return fmt.Errorf("committed window source requires a closed historical window: %w", ErrFormat)
	}
	ctx, cancel := s.store.NativeTransferContext(ctx)
	defer cancel()
	release, err := s.store.admitNativeExport(ctx)
	if err != nil {
		return err
	}
	defer release()
	if err := ValidateNativeNames(names); err != nil {
		return err
	}
	return s.writeWindow(ctx, names, out, window)
}

func (s *NativeSource) writeWindow(ctx context.Context, names []string, out io.Writer, window *NativeWindow) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.closed {
		return errors.New("native source session is closed")
	}
	walk := &transferReader{reader: s.view, ordered: true, native: true, export: &s.store.transferExport}
	defer walk.close()
	measure := &transferReader{reader: s.view, native: true, ordered: true}
	defer measure.close()
	order := make([]string, len(names))
	copy(order, names)
	slices.Sort(order)
	metas := make([]Metadata, len(names))
	metadataBytes := int64(0)
	for i, name := range order {
		if err := ctx.Err(); err != nil {
			return err
		}
		if i > 0 && name == order[i-1] {
			return errors.New("duplicate native name")
		}
		value, err := walk.lookup(&walk.catalog, catalogLower, catalogUpper, catalogKey(name))
		if errors.Is(err, ErrNotFound) {
			metas[i] = Metadata{MetricConfig: MetricConfig{Name: name}}
			continue
		}
		if err != nil {
			return err
		}
		m, err := decodeCatalog(name, value)
		if err != nil {
			return err
		}
		metadataBytes += nativeMetadataSize(m.MetricConfig)
		if metadataBytes > nativeRangeMetadataBytes {
			return ErrTransferLimit
		}
		metas[i] = m
	}
	slices.SortFunc(metas, func(a, b Metadata) int { return cmp.Compare(a.ID, b.ID) })
	var current *transferReader
	if s.checkCurrent {
		// Observe cache membership before the revision snapshot. Confirmation
		// cannot hide a queued write from both checks: its commit precedes the
		// cache removal and therefore appears in this newer revision view.
		if s.store.nativePendingCheck != nil {
			for i, m := range metas {
				if err := ctx.Err(); err != nil {
					return err
				}
				if m.ID != 0 && s.store.nativePendingCheck(m.Name) {
					metas[i] = Metadata{MetricConfig: MetricConfig{Name: m.Name}}
				}
			}
		}
		view := s.store.db.NewSnapshot()
		defer view.Close()
		current = &transferReader{reader: view, ordered: true, native: true}
		defer current.close()
	}
	for i, m := range metas {
		if m.ID == 0 {
			continue
		}
		m, err := walk.revision(m)
		if err != nil {
			return err
		}
		if err := s.store.checkFileOwnership(m); err != nil {
			return err
		}
		if m.FileMigration == FileCleanupPending {
			return ErrConflict
		}
		metas[i] = m
		if _, pending := s.pending[m.Name]; pending {
			metas[i] = Metadata{MetricConfig: MetricConfig{Name: m.Name}}
			continue
		}
		if current != nil {
			latest, err := current.revision(m)
			if errors.Is(err, ErrNotFound) || err == nil && transferVersion(latest) != transferVersion(m) {
				metas[i] = Metadata{MetricConfig: MetricConfig{Name: m.Name}}
				continue
			}
			if err != nil {
				return err
			}
		}
	}
	s.store.transferExport.requests.Add(1)
	s.store.transferExport.metrics.Add(uint64(len(names)))
	return writeTransferStreamWindow(out, len(metas), window, func(i int) (TransferMetric, error) {
		if metas[i].ID == 0 {
			return TransferMetric{Config: metas[i].MetricConfig, Version: TransferVersion{Name: metas[i].Name}}, nil
		}
		m := metas[i]
		size := nativeSize(m.MetricConfig)
		if window != nil && !size.exceedsLimit() {
			return s.store.nativeWindowTransfer(ctx, s.view, m, *window)
		}
		if err := s.store.visitTransferKeys(ctx, s.view, m, size.add, measure); err != nil {
			return TransferMetric{}, err
		}
		if size.exceedsLimit() {
			size.Reason = "name limit"
			return TransferMetric{Config: m.MetricConfig, Version: transferVersion(m), Continuation: m.Continuation, NativeSkip: &size}, nil
		}
		walk.arena.free = walk.arena.slab
		return s.store.transferFromLimit(ctx, s.view, m, nativeMetricBytes, walk)
	})
}
