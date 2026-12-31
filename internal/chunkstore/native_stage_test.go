package chunkstore

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/cockroachdb/pebble/vfs"
)

func TestNativeStageConcurrentCommits(t *testing.T) {
	t.Parallel()
	s, _ := openTestStore(t, "/store", Options{fs: vfs.NewMem(), CacheSize: 1 << 20, MemTableSize: 16 << 20})
	s.StopBackground()
	defer closeTestStore(t, s)

	// A point-only level means range-key placement scans file metadata even
	// when all of the incoming data is disjoint from existing keys.
	const seedFiles = 256
	seed := make([]string, seedFiles)
	for i := range seed {
		seed[i] = writeConvoySST(t, s, fmt.Sprintf("p/%06d/", i), 1)
	}
	if err := s.db.Ingest(seed); err != nil {
		t.Fatal(err)
	}
	if got := s.db.Metrics().Levels[numLevels-1].NumFiles; got < seedFiles {
		t.Fatalf("fixture has only %d files in the bottom level", got)
	}

	const imports, tablesPerImport, valuesPerTable = 4, 32, 64
	run := func(prefix string, stage func(*nativeTables) error) {
		t.Helper()
		tables := make([]nativeTables, imports)
		for imp := range tables {
			tables[imp].store = s
			for i := range tablesPerImport {
				tablePrefix := fmt.Sprintf("%s/%d/%02d/", prefix, imp, i)
				tables[imp].paths = append(tables[imp].paths, writeConvoySST(t, s, tablePrefix, valuesPerTable))
			}
		}

		var foreground, background sync.WaitGroup
		var commits atomic.Uint64
		start, stop := make(chan struct{}), make(chan struct{})
		errs := make(chan error, imports*2)
		for i := range imports {
			foreground.Go(func() {
				key := fmt.Appendf(nil, "a/live/%d", i)
				<-start
				for {
					select {
					case <-stop:
						return
					default:
					}
					if err := s.db.Set(key, []byte("live"), pebble.NoSync); err != nil {
						errs <- err
						return
					}
					commits.Add(1)
				}
			})
			background.Go(func() {
				<-start
				if err := stage(&tables[i]); err != nil {
					errs <- err
				}
			})
		}
		began := time.Now()
		close(start)
		background.Wait()
		elapsed := time.Since(began)
		close(stop)
		foreground.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
		t.Logf("%s: %.0f foreground commits/s, %d tables in %s", prefix, float64(commits.Load())/elapsed.Seconds(), imports*tablesPerImport, elapsed.Round(time.Millisecond))
		// Compare every stored key and value against the SST input, including
		// signed zero, NaN payloads, infinity and subnormal IEEE-754 values.
		for imp := range imports {
			for i := range tablesPerImport {
				for value := range valuesPerTable {
					key := fmt.Appendf(nil, "%s/%d/%02d/%02d", prefix, imp, i, value)
					got, closer, err := s.db.Get(key)
					if err != nil {
						t.Fatal(err)
					}
					equal := bytes.Equal(got, convoyValue(value))
					if err := closer.Close(); err != nil || !equal {
						t.Fatalf("staged value differs at %q: %v", key, err)
					}
				}
			}
		}
	}
	run("sst", func(tables *nativeTables) error {
		for paths := tables.paths; len(paths) > 0; paths = paths[8:] {
			if _, err := s.db.IngestWithStats(paths[:8]); err != nil {
				return err
			}
		}
		return nil
	})
	priorIngests := s.db.Metrics().Ingest.Count
	run("wal", func(tables *nativeTables) error {
		return tables.stage(context.Background())
	})
	if s.db.Metrics().Ingest.Count != priorIngests || s.NativeStats().StageBatches == 0 {
		t.Fatal("wanted bounded WAL staging with no SST placement")
	}
}

func writeConvoySST(t *testing.T, s *Store, prefix string, values int) string {
	t.Helper()
	path := s.fs.PathJoin(s.dir, fmt.Sprintf("convoy-%x.sst", prefix))
	file, err := s.fs.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := sstable.NewWriter(objstorageprovider.NewFileWritable(file), s.pebbleOptions.MakeWriterOptions(numLevels-1, s.db.FormatMajorVersion().MaxTableFormat()))
	for i := range values {
		if err := w.Set(fmt.Appendf(nil, "%s%02d", prefix, i), convoyValue(i)); err != nil {
			t.Fatal(errors.Join(err, w.Close()))
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func convoyValue(i int) []byte {
	patterns := [...]uint64{0, 1 << 63, 0x7ff8000000000042, 0xfff0000000000000, 1}
	value := make([]byte, 512)
	for offset := 0; offset < len(value); offset += 8 {
		binary.BigEndian.PutUint64(value[offset:], patterns[(i+offset/8)%len(patterns)])
	}
	return value
}
