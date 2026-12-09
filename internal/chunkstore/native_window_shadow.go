package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"reflect"

	"github.com/cockroachdb/pebble"
)

var errNativeWindowShadowDifference = errors.New("native window shadow differs from staged combine")

// NativeWindowShadow validates a direct plan against the staged planner on the
// same survivor view. The service gives stock its own reader on the donor pin.
func (s *Store) NativeWindowShadow(ctx context.Context, request NativeRange, input io.Reader) error {
	_, err := s.nativeWindowDirectImport(ctx, request, input, nil, true)
	if err != nil {
		s.nativeWindowStats.shadowErrors.Add(1)
	}
	return err
}

func (s *Store) compareNativeWindowName(ctx context.Context, view pebble.Reader, walk *transferReader, window *NativeWindow, record TransferMetric, old Metadata, piece, direct nativeCombinePrepared, keys []RelayoutKV, memory int64) error {
	// Model the record read from the hidden donor ID. The staged writer binds
	// optional indexes to revision one. Its planner decodes that record itself.
	staged := record
	staged.Version.Revision = 1
	staged.Keys = make([]RelayoutKV, 0, len(record.Keys))
	for _, kv := range record.Keys {
		staged.Keys = append(staged.Keys, RelayoutKV{kv.Key, s.bindContinuationIndex(kv.Key, kv.Value, 1)})
	}
	walk.arena.free = nil // keep the earlier plan's borrowed target values alive
	stock, wantKeys, err := s.prepareNativeCombineSource(ctx, view, piece, staged, old, 0, walk, window, &nativeWindowDecoded{memory: memory})
	if err = nativeCombineSkip(&stock, window, err); err != nil {
		return err
	}
	if old.ID == 0 && !stock.Deferred {
		wantKeys = staged.Keys
	}
	match := direct.Deferred == stock.Deferred && reflect.DeepEqual(direct.Skipped, stock.Skipped) &&
		direct.Summary == stock.Summary && direct.InPlace == stock.InPlace
	if match && !direct.Deferred {
		got, err := s.snapshotNativeWindowResult(ctx, view, walk, record, old, direct, keys, memory)
		if err != nil {
			return err
		}
		want, err := s.snapshotNativeWindowResult(ctx, view, walk, staged, old, stock, wantKeys, memory)
		if err != nil {
			return err
		}
		match = equalNativeWindowArchives(got, want)
	}
	if !match {
		s.nativeWindowStats.shadowDifferences.Add(1)
		return fmt.Errorf("%w: %q", errNativeWindowShadowDifference, record.Config.Name)
	}
	return nil
}

func (s *Store) snapshotNativeWindowResult(ctx context.Context, view pebble.Reader, walk *transferReader, record TransferMetric, old Metadata, p nativeCombinePrepared, keys []RelayoutKV, memory int64) (Snapshot, error) {
	record.Keys = keys
	if p.InPlace {
		target, err := s.nativeTransferRecord(ctx, view, old, walk)
		if err != nil {
			return Snapshot{}, err
		}
		memory := &nativeRecordMemory{values: make(map[string][]byte, len(target.Keys))}
		for _, kv := range target.Keys {
			memory.values[string(kv.Key)] = kv.Value
		}
		for _, kv := range p.Patch {
			if kv.Value == nil {
				delete(memory.values, string(kv.Key))
			} else {
				memory.values[string(kv.Key)] = s.bindContinuationIndex(kv.Key, kv.Value, p.Meta.Revision)
			}
		}
		if err := memory.Visit(nil, func(k, v []byte) error {
			record.Keys = append(record.Keys, RelayoutKV{bytes.Clone(k), v})
			return nil
		}); err != nil {
			return Snapshot{}, err
		}
	}
	if err := s.admitNativeCombineRecordsWithin(record, TransferMetric{}, true, memory); err != nil {
		return Snapshot{}, err
	}
	return s.nativeRecordSnapshot(ctx, record)
}

func equalNativeWindowArchives(a, b Snapshot) bool {
	if len(a.Archives) != len(b.Archives) {
		return false
	}
	for i, archive := range a.Archives {
		other := b.Archives[i]
		if archive.Retention != other.Retention || len(archive.Points) != len(other.Points) {
			return false
		}
		for j, p := range archive.Points {
			q := other.Points[j]
			if p.Timestamp != q.Timestamp || math.Float64bits(p.Value) != math.Float64bits(q.Value) {
				return false
			}
		}
	}
	return true
}
