package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"math"
	"runtime"
	"slices"
	"sync"

	"github.com/cockroachdb/pebble"
)

type nativePreparedRecord struct {
	index    int
	prepared nativeCombinePrepared
	keys     []RelayoutKV
	err      error
	release  chan struct{}
}

// Prepare independent names concurrently against the same immutable view.
// Each worker owns its cursors and arena, and keeps at most one completed name
// until the ordered SST writer consumes it. No work or sync runs under a name
// stripe; publication still performs the original revision check afterward.
func (s *Store) prepareNativeCombineRecords(ctx context.Context, view *pebble.Snapshot, intent *nativeCombineIntent, first uint64, pending []int, consume func(nativeCombinePrepared, []RelayoutKV) error) error {
	workers := min(len(pending), runtime.GOMAXPROCS(0), s.nativeCombineWorkers)
	if workers == 0 {
		return nil
	}
	workctx, cancel := context.WithCancel(ctx)
	var running sync.WaitGroup
	defer func() { cancel(); running.Wait() }()
	type job struct{ index, input int }
	jobs := make(chan job)
	results := make(chan nativePreparedRecord, workers)
	running.Add(1)
	go func() {
		defer running.Done()
		defer close(jobs)
		for j, i := range pending {
			select {
			case jobs <- job{j, i}:
			case <-workctx.Done():
				return
			}
		}
	}()
	for range workers {
		running.Add(1)
		go func() {
			defer running.Done()
			sourceWalk := &transferReader{reader: view, native: true, ordered: true}
			targetWalk := &transferReader{reader: view, native: true}
			defer sourceWalk.close()
			defer targetWalk.close()
			release := make(chan struct{})
			for {
				var task job
				select {
				case <-workctx.Done():
					return
				case next, ok := <-jobs:
					if !ok {
						return
					}
					task = next
				}
				sourceWalk.arena.free = sourceWalk.arena.slab
				targetWalk.arena.free = targetWalk.arena.slab
				p, keys, err := s.prepareNativeCombineRecord(workctx, view, Metadata(intent.Raw[task.input]), intent.Positions[task.input], first+uint64(task.index), sourceWalk, targetWalk, intent.Request.Window)
				// A window conflict belongs to this name, not the transport range.
				// Sparse compressed survivors can retain several timestamps for a
				// circular slot. Rebuilding them would discard outside history;
				// retain the name unchanged and durably defer it for exact checking.
				if intent.Request.Window != nil && errors.Is(err, ErrConflict) {
					err = &NativeSkip{Name: p.Meta.Name, Reason: "window combine conflict: " + err.Error()}
				}
				var skip *NativeSkip
				if errors.As(err, &skip) {
					skip.Ordinal = p.Position
					p.Deferred, p.Skipped, p.Old = true, skip, nativeCombineMetadata{}
					keys, err = nil, nil
				}
				result := nativePreparedRecord{task.index, p, keys, err, release}
				select {
				case results <- result:
				case <-workctx.Done():
					return
				}
				// The result may borrow this worker's arenas. Reuse them only after the
				// SST writer has consumed the values; cancellation exits without reuse.
				select {
				case <-release:
				case <-workctx.Done():
					return
				}
			}
		}()
	}
	waiting := make(map[int]nativePreparedRecord, workers)
	for next := 0; next < len(pending); {
		var result nativePreparedRecord
		select {
		case <-workctx.Done():
			return workctx.Err()
		case result = <-results:
		}
		if result.err != nil {
			return result.err
		}
		waiting[result.index] = result
		for {
			ready, ok := waiting[next]
			if !ok {
				break
			}
			if err := consume(ready.prepared, ready.keys); err != nil {
				return err
			}
			delete(waiting, next)
			next++
			select {
			case ready.release <- struct{}{}:
			case <-workctx.Done():
				return workctx.Err()
			}
		}
	}
	return nil
}

func (s *Store) prepareNativeCombineRecord(ctx context.Context, view *pebble.Snapshot, raw Metadata, position int, destination uint64, sourceWalk, targetWalk *transferReader, window *NativeWindow) (nativeCombinePrepared, []RelayoutKV, error) {
	p := nativeCombinePrepared{nativeCombinePiece: nativeCombinePiece{Position: position, Meta: nativeCombineMetadata(raw)}}
	old, targetErr := targetWalk.metadata(raw.Name)
	if targetErr != nil && !errors.Is(targetErr, ErrNotFound) {
		return p, nil, targetErr
	}
	if window != nil && errors.Is(targetErr, ErrNotFound) {
		// The ready intent owns the already validated, staged donor image.
		// Publication checks absence again under the name's writer stripe.
		if !raw.Continuation {
			return p, nil, nil
		}
		if _, ok := s.continuation.(ContinuationSidecarReader); ok {
			kv := s.newContinuationIO(ctx, view, nil, raw)
			summary, err := s.nativeSidecarSummaryIO(raw.Name, kv)
			p.Summary = summary
			return p, nil, errors.Join(err, kv.Close())
		}
	}
	source, err := s.nativeTransferRecord(ctx, view, raw, sourceWalk)
	if err != nil {
		return p, nil, err
	}
	var keys []RelayoutKV
	if targetErr == nil {
		if err := nativeCompatibleTarget(s, old, source); err != nil {
			return p, nil, err
		}
		var sourceSnapshot *Snapshot
		var leases transferSnapshotLeases
		defer leases.close()
		if window != nil && source.Continuation {
			if codec, ok := s.continuation.(ContinuationWindowPatcher); ok {
				if err := s.admitNativeWindowPatch(source, old.MetricConfig, *window); err != nil {
					return p, nil, err
				}
				loadSource := func() (Snapshot, error) {
					snap, err := s.nativeRecordSnapshotLeased(ctx, source, &leases)
					if err == nil {
						sourceSnapshot = &snap
					}
					return snap, err
				}
				kv := s.newContinuationIO(ctx, view, nil, old).withIterator()
				writes, class, handled, err := codec.PlanNativeWindowPatch(ctx, kv, old, loadSource, s.now, *window)
				err = errors.Join(err, kv.Close())
				if err != nil {
					return p, nil, err
				}
				if handled {
					if old.Revision == math.MaxUint64 {
						return p, nil, ErrConflict
					}
					if err := validateNativeMemory(TransferMetric{Config: old.MetricConfig, Continuation: true, Keys: writes}); err != nil {
						return p, nil, err
					}
					p.Old, p.Meta = nativeCombineMetadata(old), nativeCombineMetadata(old)
					p.Meta.Revision++
					p.Meta.LastUpdate = s.nextActivity(old.LastUpdate)
					p.InPlace, p.Patch = true, writes
					p.Class = class
					return p, nil, nil
				}
			}
		}
		target, err := s.nativeTransferRecord(ctx, view, old, targetWalk)
		if err != nil {
			return p, nil, err
		}
		var result TransferMetric
		var class NativeCombineClass
		if window == nil {
			result, class, err = s.nativeCombineRecord(ctx, source, target)
		} else {
			result, class, err = s.nativeCombineWindowRecord(ctx, source, target, *window, sourceSnapshot)
		}
		if err != nil {
			return p, nil, err
		}
		if err := validateNativeMemory(result); err != nil {
			return p, nil, err
		}
		p.Old, p.Class = nativeCombineMetadata(old), class
		p.Meta.ID = destination
		p.Meta.LastUpdate = s.nextActivity(old.LastUpdate)
		keys, source = result.Keys, result
	}
	if source.Continuation {
		p.Summary, err = s.nativeSidecarSummary(source)
		if err != nil {
			return p, nil, err
		}
	}
	return p, keys, nil
}

// Measure and collect history in the same cursor walk. Once the name exceeds
// admission, stop retaining bytes and finish counting for the deferred receipt.
func (s *Store) nativeTransferRecord(ctx context.Context, view *pebble.Snapshot, m Metadata, walk *transferReader) (TransferMetric, error) {
	n := nativeSize(m.MetricConfig)
	record := TransferMetric{Config: m.MetricConfig, Version: transferVersion(m), Continuation: m.Continuation}
	if err := s.visitTransferKeys(ctx, view, m, func(k, v []byte) error {
		if err := n.add(k, v); err != nil {
			return err
		}
		if !n.exceedsLimit() {
			data := walk.arena.alloc(len(k) + len(v))
			copy(data, k)
			copy(data[len(k):], v)
			record.Keys = append(record.Keys, RelayoutKV{data[:len(k):len(k)], data[len(k):]})
		}
		return nil
	}, walk); err != nil {
		return TransferMetric{}, err
	}
	if n.exceedsLimit() {
		n.Reason = "name limit"
		return TransferMetric{}, &n
	}
	slices.SortFunc(record.Keys, func(a, b RelayoutKV) int { return bytes.Compare(a.Key, b.Key) })
	return record, nil
}
