package chunkstore

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"testing"

	"github.com/cockroachdb/pebble/vfs"
)

func TestTransferOrphanTablesRemovedOnOpen(t *testing.T) {
	fs := vfs.NewMem()
	s, _ := openTestStore(t, "/store", Options{fs: fs})
	closeTestStore(t, s)
	staged := "transfer-00000000000000000042-0.sst"
	unknown := "transfer-not-an-engine-table.sst"
	for _, name := range []string{staged, unknown} {
		f, err := fs.Create(fs.PathJoin("/store", name))
		if err != nil {
			t.Fatal(err)
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
	}
	s, _ = openTestStore(t, "/store", Options{fs: fs})
	defer closeTestStore(t, s)
	if _, err := fs.Stat(fs.PathJoin("/store", staged)); err == nil {
		t.Fatal("unpublished staged table survived recovery")
	}
	if _, err := fs.Stat(fs.PathJoin("/store", unknown)); err != nil {
		t.Fatal("recovery removed an unrelated file", err)
	}
}

// Compare the old single-ingest operation and bounded ingestion on precisely
// the same immutable keys, including raw IEEE-754 payloads and table splits.
func TestBoundedTransferIngestDifferential(t *testing.T) {
	ctx := context.Background()
	var keys []RelayoutKV
	bits := []uint64{0, 1 << 63, 0x7ff8000000000042, math.Float64bits(math.Inf(1)), math.Float64bits(math.Inf(-1)), 1}
	const buckets, valueBytes = 4, 64 << 10
	for bucket := range buckets {
		count := 1
		if bucket == 0 {
			count = transferTableBytes/valueBytes + 1
		}
		for i := range count {
			key := make([]byte, 13)
			key[0] = continuationBucketKeyPrefix
			binary.BigEndian.PutUint32(key[1:5], uint32(bucket))
			binary.BigEndian.PutUint64(key[5:], uint64(i))
			value := make([]byte, valueBytes)
			for j := 0; j < len(value); j += 8 {
				binary.BigEndian.PutUint64(value[j:], bits[(i+j/8+bucket)%len(bits)])
			}
			keys = append(keys, RelayoutKV{key, value})
		}
	}
	open := func() *Store {
		s, _ := openTestStore(t, "/store", Options{fs: vfs.NewMem(), ExactBlocks: true, CacheSize: 1 << 20})
		t.Cleanup(func() { closeTestStore(t, s) })
		return s
	}
	old, bounded, wal := open(), open(), open()
	// Reference retains the old namespace grouping with an oversized first table.
	var oldPaths []string
	for start := 0; start < len(keys); {
		end := start + 1
		for end < len(keys) && bytes.Equal(keys[start].Key[:5], keys[end].Key[:5]) {
			end++
		}
		path := old.fs.PathJoin(old.dir, fmt.Sprintf("oracle-%d.sst", start))
		if err := old.writeTransferTable(ctx, path, keys[start:end]); err != nil {
			t.Fatal(err)
		}
		oldPaths = append(oldPaths, path)
		start = end
	}
	if _, err := old.db.IngestWithStats(oldPaths); err != nil {
		t.Fatal(err)
	}
	stage := &transferStage{keys: keys, capture: func([]byte, []byte) error { return nil }, verify: func(context.Context) error { return nil }}
	paths, err := bounded.writeTransferTables(ctx, 1, stage)
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) != buckets+1 {
		t.Fatalf("wanted oversized bucket split: %d tables", len(paths))
	}
	if err := bounded.ingestTransferTables(ctx, paths); err != nil {
		t.Fatal(err)
	}
	if err := wal.stageTransferWAL(ctx, stage, 1); err != nil {
		t.Fatal(err)
	}
	if wal.db.Metrics().Ingest.Count != 0 {
		t.Fatal("private staging used SST placement")
	}
	for _, candidate := range []*Store{bounded, wal} {
		a, err := old.db.NewIter(nil)
		if err != nil {
			t.Fatal(err)
		}
		b, err := candidate.db.NewIter(nil)
		if err != nil {
			t.Fatal(err)
		}
		av, bv := a.First(), b.First()
		for av && bv {
			if !(bytes.Equal(a.Key(), proofIdentityKey) && bytes.Equal(b.Key(), proofIdentityKey)) && (!bytes.Equal(a.Key(), b.Key()) || !bytes.Equal(a.Value(), b.Value())) {
				t.Fatalf("stored bytes differ at %x", a.Key())
			}
			av, bv = a.Next(), b.Next()
		}
		if av != bv || a.Error() != nil || b.Error() != nil {
			t.Fatal("iterator results differ", a.Error(), b.Error())
		}
		a.Close()
		b.Close()
	}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := wal.stageTransferWAL(canceled, stage, 1); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if err := bounded.ingestTransferTables(canceled, []string{"must-not-open"}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}

// Reference path from the preceding implementation, retained only as an oracle.
func (s *Store) ingestTransferTables(ctx context.Context, paths []string) error {
	for _, path := range paths {
		if err := ctx.Err(); err != nil {
			return err
		}
		if _, err := s.db.IngestWithStats([]string{path}); err != nil {
			return err
		}
	}
	return nil
}
