package chunkstore

import (
	"context"
	"errors"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/sstable"
)

// Keep each native history commit short enough to interleave with live
// writes. Individual values are indivisible and may exceed the target.
const nativeStageBatchBytes = 16 << 10

// The caller has persisted the cleanup spans for these unpublished IDs.
// Stream the same point keys through bounded WAL batches so Pebble never
// scans the LSM for SST placement under its DB mutex. The existing sync at
// publication (or at the combine-ready intent) fences all staged writes.
func (t *nativeTables) stage(ctx context.Context) error {
	s := t.store
	b := s.db.NewBatch()
	defer b.Close()
	var bytesSinceCheck int
	commit := func() error {
		if err := ctx.Err(); err != nil || b.Empty() {
			return err
		}
		size := len(b.Repr())
		if err := s.commitTransferBatch(ctx, b); err != nil {
			if !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				s.nativeWriteFailed(err)
			}
			return err
		}
		s.pendingSync.Store(true)
		s.nativeCounters.stageBatches.Add(1)
		s.nativeCounters.stageBytes.Add(uint64(size))
		b.Reset()
		bytesSinceCheck += size
		if bytesSinceCheck >= 64<<20 {
			if err := s.nativeDiskCheck(); err != nil {
				return err
			}
			bytesSinceCheck = 0
		}
		return s.nativeStep("native-stage-batch")
	}
	write := func(key, value []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if !b.Empty() && len(b.Repr())+len(key)+len(value)+16 > nativeStageBatchBytes {
			if err := commit(); err != nil {
				return err
			}
		}
		return b.Set(key, value, nil)
	}
	for _, path := range t.paths {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := t.readStageTable(path, write); err != nil {
			return err
		}
	}
	if err := commit(); err != nil {
		return err
	}
	for _, table := range t.completed {
		s.nativeCounters.sst.Add(table.Bytes)
	}
	return ctx.Err()
}

func (t *nativeTables) readStageTable(path string, write func(key, value []byte) error) (err error) {
	file, err := t.store.fs.Open(path)
	if err != nil {
		return err
	}
	readable, err := sstable.NewSimpleReadable(file)
	if err != nil {
		return errors.Join(err, file.Close())
	}
	opts := t.store.pebbleOptions
	reader, err := sstable.NewReader(readable, sstable.ReaderOptions{Comparer: opts.Comparer, MergerName: opts.Merger.Name})
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, reader.Close()) }()
	iter, err := reader.NewIter(nil, nil)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, iter.Close()) }()
	for key, value := iter.First(); key != nil; key, value = iter.Next() {
		if key.Kind() != pebble.InternalKeyKindSet {
			return ErrFormat
		}
		data, _, err := value.Value(nil)
		if err != nil {
			return err
		}
		if err := write(key.UserKey, data); err != nil {
			return err
		}
	}
	return iter.Error()
}
