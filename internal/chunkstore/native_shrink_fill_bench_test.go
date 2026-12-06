package chunkstore_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/whisperio"
)

// BenchmarkNativeShrinkFill runs queued 3,072-name pulls against one survivor.
// Names have three independently populated archives and both imported classic
// and live compressed survivor layouts. The timer includes donor export and
// durable receipt publication. Run with -benchtime=1x. Fixture creation
// and the point oracle are outside the timer.
func BenchmarkNativeShrinkFill(b *testing.B) {
	for _, slots := range []int{1, 4, 8} {
		b.Run(fmt.Sprintf("slots=%d", slots), func(b *testing.B) {
			b.StopTimer()
			for range b.N {
				runNativeShrinkFill(b, slots, 3072)
			}
		})
	}
}

// The smaller correctness fixture verifies points independently of the receipt.
func TestNativeShrinkFillDifferential(t *testing.T) {
	runNativeShrinkFill(t, 1, 260)
}

func runNativeShrinkFill(tb testing.TB, slots, perPull int) {
	tb.Helper()
	b, benchmark := tb.(*testing.B)
	ctx := context.Background()
	const from, until = 1_000_800, 1_011_600
	clock := func() time.Time { return time.Unix(1_015_200, 0) }
	window := &store.NativeWindow{From: from, Until: until}
	retentions := []store.Retention{{Step: 60, Count: 2048}, {Step: 300, Count: 2048}, {Step: 900, Count: 2048}}
	open := func(imports int) *store.Store {
		tb.Helper()
		opts := store.Options{NativeCombineWorkers: 2, NativeImportConcurrency: imports,
			NativeCombineMemory: int64(imports) * (2 << 30), ExactBlocks: true, TimeBuckets: true,
			Continuation: &whisperio.ContinuationCodec{}, Now: clock, CacheSize: 64 << 20, MemTableSize: 16 << 20, SyncInterval: time.Hour}
		dir := "/fixture"
		if benchmark {
			dir = tb.TempDir()
		} else {
			opts = opts.WithFS(vfs.NewMem())
		}
		db, err := store.Open(dir, opts)
		if err != nil {
			tb.Fatal(err)
		}
		return db
	}
	donor, survivor := open(1), open(slots)
	defer donor.Close()
	defer survivor.Close()
	pulls := 1
	if benchmark {
		pulls = max(2, slots)
	}
	names := make([]string, pulls*perPull)
	codec := &whisperio.ContinuationCodec{}
	donorSeed := make([]store.TransferMetric, 0, 128)
	survivorSeed := make([]store.TransferMetric, 0, 128)
	flush := func(db *store.Store, records []store.TransferMetric) {
		tb.Helper()
		if len(records) != 0 {
			if _, err := db.ImportTransfer(ctx, records); err != nil {
				tb.Fatal(err)
			}
		}
	}
	restore := func(snap store.Snapshot, legacy bool) store.TransferMetric {
		tb.Helper()
		kv := largeContinuationMemory{}
		snap.Metadata.Revision = 1
		if err := codec.RestoreArchives(ctx, kv, snap, clock); err != nil {
			tb.Fatal(err)
		}
		record := store.TransferMetric{Config: snap.Metadata.MetricConfig, Continuation: true,
			Version: store.TransferVersion{Name: snap.Metadata.Name, ID: 1, Generation: 1, Revision: 1}}
		for k, v := range kv {
			if legacy {
				// An older writer advanced the revision without updating its
				// optional seek index. It must use the materializing path.
				v = codec.CheckIndex([]byte(k), v, 2)
			}
			record.Keys = append(record.Keys, store.RelayoutKV{Key: []byte(k), Value: v})
		}
		slices.SortFunc(record.Keys, func(a, b store.RelayoutKV) int { return bytes.Compare(a.Key, b.Key) })
		return record
	}
	const historyPoints = 192
	const survivorBits uint64 = 0x8000000000000001 // finite survivor value wins at the same timestamp
	history := func(retention store.Retention) []store.Point {
		points := make([]store.Point, 0, historyPoints)
		for j := historyPoints; j > 0; j-- {
			value := float64(j)
			if j == historyPoints {
				value = math.Float64frombits(0x7ff8000000000042)
			}
			points = append(points, store.Point{Timestamp: from - int64(j*retention.Step), Value: value})
		}
		return points
	}
	var compressedHistory []store.Archive
	rng := rand.New(rand.NewPCG(42, 19))
	for i := range names {
		name := fmt.Sprintf("fixture.window.service.%05d.archive", i)
		names[i] = name
		cfg := store.MetricConfig{Name: name, Retentions: retentions, AggregationMethod: store.Last, XFilesFactor: 0.5}
		source := store.Snapshot{Metadata: store.Metadata{MetricConfig: cfg}}
		for _, retention := range retentions {
			a := store.Archive{Retention: retention}
			for ts := int64(from); ts < until; ts += int64(retention.Step) {
				a.Points = append(a.Points, store.Point{Timestamp: ts, Value: 1 + rng.Float64()})
			}
			a.Points[0].Value = math.Copysign(0, -1)
			a.Points[1].Value = math.SmallestNonzeroFloat64
			source.Archives = append(source.Archives, a)
		}
		donorSeed = append(donorSeed, restore(source, false))
		if len(donorSeed) == cap(donorSeed) {
			flush(donor, donorSeed)
			donorSeed = donorSeed[:0]
		}
		if i%4 == 0 {
			continue // Absent history publishes the already staged donor.
		}
		if i%2 == 0 {
			if _, err := survivor.Create(ctx, cfg); err != nil {
				tb.Fatal(err)
			}
			if err := survivor.UpdateMany(ctx, name, []store.Point{{Timestamp: from - 900, Value: 42}}); err != nil {
				tb.Fatal(err)
			}
			if compressedHistory == nil {
				snap, err := survivor.Snapshot(ctx, name)
				if err != nil {
					tb.Fatal(err)
				}
				compressedHistory = snap.Archives
			}
		} else {
			target := store.Snapshot{Metadata: source.Metadata}
			for _, retention := range retentions {
				points := append(history(retention),
					store.Point{Timestamp: from + int64(retention.Step), Value: math.Inf(-1)},
					store.Point{Timestamp: from + 2*int64(retention.Step), Value: math.Float64frombits(survivorBits)},
				)
				target.Archives = append(target.Archives, store.Archive{Retention: retention, Points: points})
			}
			survivorSeed = append(survivorSeed, restore(target, i%4 == 1))
			if len(survivorSeed) == cap(survivorSeed) {
				flush(survivor, survivorSeed)
				survivorSeed = survivorSeed[:0]
			}
		}
	}
	flush(donor, donorSeed)
	flush(survivor, survivorSeed)
	pin, err := donor.PinNativeWindowSource()
	if err != nil {
		tb.Fatal(err)
	}
	defer pin.Close()
	var wg sync.WaitGroup
	errs := make(chan error, pulls)
	admit := make(chan struct{}, slots)
	if benchmark {
		b.StartTimer()
	}
	start := time.Now()
	for i := range pulls {
		wg.Go(func() {
			admit <- struct{}{}
			defer func() { <-admit }()
			first, end := i*perPull, (i+1)*perPull
			rangeNames := names[first:end]
			request := windowRange(rangeNames, window)
			request.Start, request.End = int64(first), int64(end)
			input, output := io.Pipe()
			exported := make(chan error, 1)
			go func() {
				err := pin.WriteWindow(ctx, rangeNames, output, window)
				_ = output.CloseWithError(err)
				exported <- err
			}()
			receipt, err := survivor.NativeImport(ctx, request, input)
			_ = input.CloseWithError(err)
			if exportErr := <-exported; exportErr != nil {
				errs <- exportErr
			} else if err != nil {
				errs <- err
			} else if err := receipt.Validate(); err != nil {
				errs <- err
			} else if receipt.CopiedCount != len(rangeNames) {
				errs <- fmt.Errorf("copied %d of %d names", receipt.CopiedCount, len(rangeNames))
			}
		})
	}
	wg.Wait()
	elapsed := time.Since(start)
	if benchmark {
		b.StopTimer()
	}
	close(errs)
	for err := range errs {
		tb.Fatal(err)
	}
	stats := survivor.NativeStats()
	if stats.CombineMaterializedArchives == 0 {
		tb.Fatal("fixture did not exercise materialization")
	}
	if benchmark {
		b.ReportMetric(float64(len(names))/elapsed.Seconds(), "names/s")
		b.ReportMetric(float64(stats.WireBytes)/float64(len(names)), "wire-B/name")
		b.ReportMetric(stats.ReserveSeconds*1000/float64(len(names)), "reserve-ms/name")
		b.ReportMetric(stats.BuildSeconds*1000/float64(len(names)), "build-ms/name")
		b.ReportMetric(stats.IngestSeconds*1000/float64(len(names)), "stage-ms/name")
		b.ReportMetric(float64(stats.CombineMaterializedArchives)/float64(len(names)), "materialized/name")
	}
	for i, name := range names {
		source, err := donor.Snapshot(ctx, name)
		if err != nil {
			tb.Fatal(err)
		}
		got, err := survivor.Snapshot(ctx, name)
		if err != nil {
			tb.Fatal(err)
		}
		if len(got.Archives) != len(retentions) || len(source.Archives) != len(retentions) {
			tb.Fatalf("archive count changed for %s", name)
		}
		for ai, archive := range got.Archives {
			inside := pointBits(source.Archives[ai].Points, window, true)
			if i%2 != 0 {
				inside[from+2*int64(archive.Retention.Step)] = survivorBits
			}
			assertPointBits(tb, inside, pointBits(archive.Points, window, true))
			outside := pointBits(archive.Points, window, false)
			switch {
			case i%4 == 0:
				assertPointBits(tb, nil, outside)
			case i%2 != 0:
				assertPointBits(tb, pointBits(history(archive.Retention), window, false), outside)
			default:
				assertPointBits(tb, pointBits(compressedHistory[ai].Points, window, false), outside)
			}
		}
	}
}
