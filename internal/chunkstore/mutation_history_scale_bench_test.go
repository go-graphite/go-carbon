package chunkstore

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/sstable"
)

const (
	historyScaleCatalog = 50_000_000
	historyScaleActive  = 20_000_000
	historyScaleHighID  = 6 * historyScaleCatalog
	historyScaleEpoch   = 1_000_000
	historyScaleTS      = historyScaleEpoch - 1
	historyScaleSlots   = 1024
)

func historyScaleOptions() Options {
	return Options{
		ExactBlocks: true, CacheSize: 512 << 20, MemTableSize: 32 << 20,
		SyncInterval: time.Hour, CompactionWorkers: 2,
		Now: func() time.Time { return time.Unix(historyScaleEpoch, 0) },
	}
}

func historyScaleMetadata() Metadata {
	return Metadata{MetricConfig: MetricConfig{
		Retentions: []Retention{{Step: 1, Count: historyScaleSlots}}, AggregationMethod: Average,
	}, Generation: 1, Revision: 1}
}

func historyScaleActiveIndex(i uint64) uint64 { return 5*(i/2) + i%2 }

// BenchmarkPrepareMutationHistoryScale creates a reusable disk fixture. Run
// with MUTATION_HISTORY_SCALE_DIR set to a new directory and -benchtime=1x.
func BenchmarkPrepareMutationHistoryScale(b *testing.B) {
	dir := os.Getenv("MUTATION_HISTORY_SCALE_DIR")
	if dir == "" {
		b.Skip("set MUTATION_HISTORY_SCALE_DIR to a new fixture directory")
	}
	if b.N != 1 {
		b.Fatal("fixture setup requires -benchtime=1x")
	}
	if err := os.Mkdir(dir, 0755); err != nil {
		b.Fatal(err)
	}
	s, err := Open(dir, historyScaleOptions())
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			b.Error(err)
		}
	}()

	m := historyScaleMetadata()
	var initial chunk
	slot := historyScaleTS % historyScaleSlots
	initial.set(slot%chunkSlots, Point{Timestamp: historyScaleTS, Value: 1})
	chunkValue := s.encodeChunk(&initial)
	historyValue := []byte(`{"Version":1,"Floor":1,"Head":1}`)
	tables := []struct {
		prefix string
		rows   uint64
		row    func(uint64) ([]byte, []byte, error)
	}{
		{"catalog", historyScaleCatalog, func(i uint64) ([]byte, []byte, error) {
			m.ID = 6 * (i + 1)
			key := strconv.AppendUint([]byte("m/scale."), 1_000_000_000+m.ID, 10)
			value, err := s.encodeCatalog(m)
			return key, value, err
		}},
		{"chunk", historyScaleActive, func(i uint64) ([]byte, []byte, error) {
			m.ID = 6 * (historyScaleActiveIndex(i) + 1)
			return chunkKey(m, 0, slot/chunkSlots), chunkValue, nil
		}},
		// Track 0.1% of the catalog, with proof keys interleaved across the
		// ID range. They are outside the active write set.
		{"proof", historyScaleCatalog / 1000, func(i uint64) ([]byte, []byte, error) {
			m.ID = 6 * (1000*i + 3)
			return mutationKey(m), historyValue, nil
		}},
	}
	var files []string
	for _, table := range tables {
		const rowsPerTable = 1_000_000
		for first := uint64(0); first < table.rows; first += rowsPerTable {
			path := filepath.Join(dir, fmt.Sprintf("fixture-%s-%d.sst", table.prefix, first))
			f, err := s.fs.Create(path)
			if err != nil {
				b.Fatal(err)
			}
			w := sstable.NewWriter(objstorageprovider.NewFileWritable(f),
				s.pebbleOptions.MakeWriterOptions(numLevels-1, s.db.FormatMajorVersion().MaxTableFormat()))
			for i := first; i < min(first+rowsPerTable, table.rows); i++ {
				key, value, err := table.row(i)
				if err != nil {
					b.Fatal(errors.Join(err, w.Close()))
				}
				if err := w.Set(key, value); err != nil {
					b.Fatal(errors.Join(err, w.Close()))
				}
			}
			if err := w.Close(); err != nil {
				b.Fatal(err)
			}
			files = append(files, path)
		}
	}
	if err := s.db.Ingest(files); err != nil {
		b.Fatal(err)
	}
	if err := s.db.Set(sequenceKey(), uint64Bytes(historyScaleHighID), pebble.Sync); err != nil {
		b.Fatal(err)
	}
}

// BenchmarkMutationHistoryWriteScale uses cached metadata and the real
// single-point chunk write path. Set MUTATION_HISTORY_SCALE_DIR to the prepared
// fixture, and MUTATION_HISTORY_SCALE_LAYOUT to fixed for the old 8 MiB bitmap.
func BenchmarkMutationHistoryWriteScale(b *testing.B) {
	dir := os.Getenv("MUTATION_HISTORY_SCALE_DIR")
	if dir == "" {
		b.Skip("set MUTATION_HISTORY_SCALE_DIR to the prepared fixture")
	}
	opts := historyScaleOptions()
	base, err := Open(dir, opts)
	if err != nil {
		b.Fatal(err)
	}
	trial := filepath.Join(b.TempDir(), "checkpoint")
	err = base.db.Checkpoint(trial)
	if closeErr := base.Close(); err != nil || closeErr != nil {
		b.Fatal(errors.Join(err, closeErr))
	}
	marker, err := os.ReadFile(filepath.Join(dir, "CHUNKSTORE"))
	if err != nil {
		b.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(trial, "CHUNKSTORE"), marker, 0644); err != nil {
		b.Fatal(err)
	}
	s, err := Open(trial, opts)
	if err != nil {
		b.Fatal(err)
	}
	defer func() {
		if err := s.Close(); err != nil {
			b.Error(err)
		}
	}()
	if high, err := readWatermark(s.db); err != nil || high != historyScaleHighID {
		b.Fatalf("catalog watermark = %d, want %d: %v", high, historyScaleHighID, err)
	}
	switch os.Getenv("MUTATION_HISTORY_SCALE_LAYOUT") {
	case "fixed":
		const fixedBudget = 256 * mutationHistoryShards * mutationHistorySlotBytes
		s.absentMutationHistory = newMutationHistoryCache(historyScaleHighID, fixedBudget)
	case "", "scaled":
		want := mutationHistorySlotsForID(historyScaleHighID, int(^uint(0)>>1))
		if s.absentMutationHistory == nil || len(s.absentMutationHistory.shards[0].pages) != want {
			b.Fatal("Go memory limit is too low to benchmark the full ID range")
		}
	default:
		b.Fatal("MUTATION_HISTORY_SCALE_LAYOUT must be fixed or scaled")
	}

	// All fixture histories are known at construction. Warm the confirmed
	// misses in a permuted order so page residency has no ordering bias.
	m := historyScaleMetadata()
	index := uint64(0)
	for range historyScaleCatalog {
		if index%1000 != 2 {
			m.ID = 6 * (index + 1)
			s.absentMutationHistory.remember(m)
		}
		index = (index + 11_845_529) % historyScaleCatalog
	}

	before := s.ProofStats()
	ctx := b.Context()
	var name [32]byte
	point := [1]Point{{Timestamp: historyScaleTS}}
	b.ReportAllocs()
	index = 0
	for i := 0; b.Loop(); i++ {
		m.ID = 6 * (historyScaleActiveIndex(index) + 1)
		m.Name = string(strconv.AppendUint(append(name[:0], "scale."...), 1_000_000_000+m.ID, 10))
		m.Revision = 1 + uint64(i/historyScaleActive)
		point[0].Value = float64(i + 2)
		unlock := s.lockMetricMutation(m.Name)
		err := s.update(ctx, m, point[:], -1)
		unlock()
		if err != nil {
			b.Fatal(err)
		}
		index = (index + 3_841_417) % historyScaleActive
	}

	after := s.ProofStats()
	hits := after.HistoryCacheHits - before.HistoryCacheHits
	reads := after.HistoryPebbleReads - before.HistoryPebbleReads
	if hits+reads != uint64(b.N) || after.UntrackedWrites-before.UntrackedWrites != uint64(b.N) {
		b.Fatalf("want %d absent-history writes, got hits=%d and reads=%d", b.N, hits, reads)
	}
	b.ReportMetric(100*float64(hits)/float64(b.N), "hit-rate-pct")
	b.ReportMetric(float64(reads)/float64(b.N), "proof-gets/write")
	// The single point takes one chunk Get in addition to the proof lookup.
	b.ReportMetric(1+float64(reads)/float64(b.N), "pebble-gets/write")
}
