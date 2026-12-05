package chunkstore

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"slices"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

func TestNativeIngestLiveStore(t *testing.T) {
	const names = 2048
	const namesPerTable = 4
	const valueBytes = 20 << 10
	s, _ := openTestStore(t, t.TempDir(), Options{
		fs: nativeTestDiskFS{vfs.Default}, ExactBlocks: true, CacheSize: 8 << 20,
		MemTableSize: 2 << 20, L0CompactionThreshold: 2, CompactionWorkers: 2,
	})
	defer closeTestStore(t, s)
	s.StopBackground()

	tables, err := s.newNativeTables("fixture", 1)
	if err != nil {
		t.Fatal(err)
	}
	defer tables.close()
	defer s.fs.RemoveAll(tables.directory)
	var value [valueBytes]byte
	rng := rand.New(rand.NewPCG(1, 2))
	for i := 0; i < len(value); i += 8 {
		binary.LittleEndian.PutUint64(value[i:], rng.Uint64())
	}
	for i := range names {
		// Once the ninth distinct bucket arrives the production writer closes
		// its current group. Cycle through buckets as successive names arrive.
		key := ContinuationBucketKey(uint32(i/namesPerTable%32), []byte("block"))
		meta := Metadata{ID: uint64(i + 1), Generation: 1, Continuation: true}
		if err := tables.add(t.Context(), meta, RelayoutKV{key, value[:]}); err != nil {
			t.Fatal(err)
		}
	}
	if err := tables.close(); err != nil {
		t.Fatal(err)
	}
	tableCount := len(tables.paths)
	if tableCount != names/namesPerTable {
		t.Fatalf("fixture produced %d tables for %d names", tableCount, names)
	}

	// The live stream has keys on either side of the time-bucket namespace.
	// Keep writing and flushing its overlapping versions while ingest runs.
	ctx, stop := context.WithCancel(t.Context())
	started := make(chan struct{})
	done := make(chan struct{})
	var writeErr error
	before := s.db.Metrics()
	go func() {
		defer close(done)
		writeErr = writeDuringNativeIngest(ctx, s.db, value[:], started)
	}()
	defer func() {
		stop()
		<-done
	}()
	select {
	case <-started:
	case <-done:
		t.Fatalf("live writes exited during setup: %v", writeErr)
	}

	var commits int
	s.nativeTestHook = func(stage string) error {
		if stage == "native-ingest-batch" {
			commits++
		}
		return nil
	}
	began := time.Now()
	err = s.ingestNativeFiles(t.Context(), tables.paths)
	elapsed := time.Since(began)
	stop()
	<-done
	if writeErr != nil {
		t.Fatal(writeErr)
	}
	if err != nil {
		t.Fatal(err)
	}
	after := s.db.Metrics()
	flushes := after.Flush.Count - before.Flush.Count
	compactions := after.Compact.Count - before.Compact.Count
	if flushes < 2 || compactions == 0 {
		t.Fatalf("live fixture did not flush and compact: %d flushes, %d compactions", flushes, compactions)
	}
	stats := s.NativeStats()
	t.Logf("%d names, %d SSTs (%.1f KiB/SST), %d ingest commits, %.3f s/range, %.0f names/s, %d flushes, %d compactions",
		names, tableCount, float64(stats.SSTBytes)/float64(tableCount)/1024, commits,
		elapsed.Seconds(), float64(names)/elapsed.Seconds(), flushes, compactions)
	// The old eight-file grouping took 64 commits for these 512 tables.
	const wantCommits = 16
	if commits != wantCommits {
		t.Fatalf("ingest commits = %d, want %d", commits, wantCommits)
	}
}

func writeDuringNativeIngest(ctx context.Context, db *pebble.DB, value []byte, started chan<- struct{}) error {
	for i := 0; ctx.Err() == nil; i++ {
		b := db.NewBatch()
		for j := range 48 {
			prefix := byte('a')
			if j%2 != 0 {
				prefix = 'z'
			}
			key := binary.BigEndian.AppendUint32([]byte{prefix}, uint32(j))
			if err := b.Set(key, value, nil); err != nil {
				b.Close()
				return err
			}
		}
		err := b.Commit(pebble.NoSync)
		b.Close()
		if err != nil {
			return err
		}
		if err := db.Flush(); err != nil {
			return err
		}
		if i == 2 {
			close(started)
		}
	}
	return nil
}

func TestNativeIngestBatchKeepsPointBits(t *testing.T) {
	const tableCount = 73
	var input PointBlock
	input.Present = [2]uint64{3, 1}
	input.Points[0] = Point{Timestamp: 100, Value: math.Copysign(0, -1)}
	input.Points[1] = Point{Timestamp: 101, Value: math.Float64frombits(0x7ff8000000000042)}
	input.Points[64] = Point{Timestamp: 164, Value: math.SmallestNonzeroFloat64}
	value := EncodePointBlock(&input)
	meta := Metadata{ID: 1, Generation: 1, Continuation: true}

	ingest := func(previous bool) *Store {
		t.Helper()
		db, _ := openTestStore(t, "/db", Options{fs: vfs.NewMem(), ExactBlocks: true, CacheSize: 1 << 20, MemTableSize: 1 << 20})
		t.Cleanup(func() { closeTestStore(t, db) })
		db.StopBackground()
		tables, err := db.newNativeTables("point-bits", 1)
		if err != nil {
			t.Fatal(err)
		}
		defer tables.close()
		defer db.fs.RemoveAll(tables.directory)
		for bucket := range uint32(tableCount) {
			key := ContinuationBucketKey(bucket, []byte("block"))
			if err := tables.add(t.Context(), meta, RelayoutKV{key, value}); err != nil {
				t.Fatal(err)
			}
		}
		if err := tables.close(); err != nil {
			t.Fatal(err)
		}
		if len(tables.paths) != tableCount {
			t.Fatalf("fixture produced %d tables, want %d", len(tables.paths), tableCount)
		}
		if previous {
			for group := range slices.Chunk(tables.paths, 8) {
				if _, err := db.db.IngestWithStats(group); err != nil {
					t.Fatal(err)
				}
			}
		} else if err := db.ingestNativeFiles(t.Context(), tables.paths); err != nil {
			t.Fatal(err)
		}
		return db
	}

	old, updated := ingest(true), ingest(false)
	read := func(s *Store, key []byte) []byte {
		t.Helper()
		data, closer, err := s.db.Get(key)
		if err != nil {
			t.Fatal(err)
		}
		data = bytes.Clone(data)
		if err := closer.Close(); err != nil {
			t.Fatal(err)
		}
		return data
	}
	for bucket := range uint32(tableCount) {
		key := appendContinuationKey(nil, continuationPrefix(meta.ID, meta.Generation), ContinuationBucketKey(bucket, []byte("block")))
		want, got := read(old, key), read(updated, key)
		if !bytes.Equal(want, got) || !bytes.Equal(value, got) {
			t.Fatalf("bucket %d changed the encoded point block", bucket)
		}
		var decoded PointBlock
		if err := DecodePointBlock(got, &decoded); err != nil {
			t.Fatal(err)
		}
		if decoded.Present != input.Present {
			t.Fatalf("bucket %d changed point presence", bucket)
		}
		for _, slot := range []int{0, 1, 64} {
			a, b := input.Points[slot], decoded.Points[slot]
			if a.Timestamp != b.Timestamp || math.Float64bits(a.Value) != math.Float64bits(b.Value) {
				t.Fatalf("bucket %d slot %d changed a point", bucket, slot)
			}
		}
	}
}
