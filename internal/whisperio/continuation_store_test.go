package whisperio

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	whisper "github.com/go-graphite/go-whisper"
)

// Drives the actual indexed-batch backend, including an imported OOO sidecar,
// source compactions, database compactions and process-style close/reopen.
func TestContinuationStoreMatchesCWhisperAfterImport(t *testing.T) {
	t.Parallel() // All stores, source files and clocks belong to this matrix.
	// Pebble's race build captures a stack on each table iterator open.
	// Bound the number of cases contending on those captures at once.
	slots := make(chan struct{}, 8)
	var cases sync.WaitGroup
	defer cases.Wait()
	for _, config := range []struct {
		name, retentions string
		seed, block      int
		integers         bool
		// reuse overwrites rewritten blocks' groups in place
		// (ContinuationCodec.ReuseBlockKeys).
		reuse bool
	}{
		{"wrap", "1s:20s,5s:2m,30s:10m", 18, 16, false, false},
		{"wrap-reuse", "1s:20s,5s:2m,30s:10m", 18, 16, false, true},
		// Two-group blocks in a two-block ring: a block that wraps restarts
		// with fewer groups than its previous incarnation left behind.
		{"groups", "1s:5m,10s:1h", 100, 150, false, false},
		{"groups-reuse", "1s:5m,10s:1h", 100, 150, false, true},
		{"production-float", "1s:2d,60s:28d,3600s:2y", 1000, 7200, false, false},
		{"production-integer", "1s:2d,60s:28d,3600s:2y", 1000, 7200, true, false},
	} {
		for _, method := range []whisper.AggregationMethod{whisper.Average, whisper.Sum, whisper.First, whisper.Last, whisper.Min, whisper.Max} {
			for _, xff := range []float32{0, .5, 1} {
				run := func(t *testing.T) {
					ctx := context.Background()
					const base = int64(1792432631)
					now := time.Unix(base+2, 0)
					clock := func() time.Time { return now }
					root := t.TempDir()
					sourceDir := filepath.Join(root, "source")
					if err := os.Mkdir(sourceDir, 0700); err != nil {
						t.Fatal(err)
					}
					path := filepath.Join(sourceDir, "oracle.wsp")
					w, err := whisper.CreateWithOptions(path, whisper.MustParseRetentionDefs(config.retentions), method, xff,
						&whisper.Options{Compressed: true, OutOfOrder: true, PointsPerBlock: config.block, Now: clock})
					if err != nil {
						t.Fatal(err)
					}
					var seed []*whisper.TimeSeriesPoint
					for age := config.seed; age > 0; age-- {
						v := float64(age)
						if !config.integers {
							v += .1
						}
						seed = append(seed, &whisper.TimeSeriesPoint{Time: int(base) - age, Value: v})
					}
					if err := w.UpdateMany(seed); err != nil {
						t.Fatal(err)
					}
					closeSource := func() {
						if err := w.Close(); err != nil {
							t.Fatal(err)
						}
						w = nil
					}
					openSource := func() {
						var err error
						w, err = whisper.OpenWithOptions(path, &whisper.Options{OutOfOrder: true, Now: clock})
						if err != nil {
							t.Fatal(err)
						}
					}
					defer func() {
						if w != nil {
							closeSource()
						}
					}()
					dir := filepath.Join(root, "shared")
					// Both read paths must match CWhisper. Use point lookups
					// at the ends of the xff=0 trace and the iterator for
					// repeated reads between those boundaries.
					options := store.Options{ExactBlocks: true, Continuation: &ContinuationCodec{ReuseBlockKeys: config.reuse}, IncrementalSource: sourceDir, Now: clock,
						CacheSize: 1 << 20, MemTableSize: 1 << 20, SyncInterval: time.Hour, TimeBuckets: os.Getenv("GO_CARBON_TEST_TIME_BUCKETS") == "1", FetchSharedIterator: true}
					var db *store.Store
					defer func() {
						if db != nil {
							if err := db.Close(); err != nil {
								t.Error(err)
							}
						}
					}()
					merges := 0
					reusedBefore := SkippedBlockDeletes()
					defer func() {
						// Only the v6 layout rewrites blocks under their old keys; v7
						// moves a rewritten block to its new time bucket.
						if config.reuse && !options.TimeBuckets && SkippedBlockDeletes() == reusedBefore {
							t.Error("no block rewrite reused its keys")
						}
					}()
					// The larger batches rotate the 300-slot two-block ring:
					// 100 seed points plus 40 batches of six new points.
					rounds, fineWindow := 40, 4000
					if config.seed > 128 {
						// This fixture starts with 1000 fine points. Keep
						// both compactions, the reopen and all live slots.
						rounds, fineWindow = 24, 1200
					}
					batchSize := 3
					if config.block == 150 {
						batchSize = 6
					}
					for seq := 0; seq < rounds; seq++ {
						stamp := base + int64(batchSize*(seq+1))
						now = time.Unix(stamp+2, 0)
						input := make([]store.Point, 0, batchSize+2)
						for age := int64(batchSize); age > 0; age-- {
							v := float64(seq)*8 + float64(age)
							if !config.integers {
								v = float64(seq)*2 + float64(age)/4 + .1
							}
							input = append(input, store.Point{Timestamp: stamp - age, Value: v})
						}
						if seq >= 3 {
							age := int64(17)
							if config.block == 150 {
								// Keep the correction outside the live rollup buffer.
								age = 67
							}
							if config.seed > 128 {
								age = int64(config.seed / 2)
							}
							for _, v := range []float64{111, 222} {
								if !config.integers {
									v += .25
								}
								input = append(input, store.Point{Timestamp: stamp - age, Value: v + float64(seq)})
							}
						}
						if w == nil {
							openSource()
						}
						points := make([]*whisper.TimeSeriesPoint, len(input))
						for i, p := range input {
							points[i] = &whisper.TimeSeriesPoint{Time: int(p.Timestamp), Value: p.Value}
						}
						if err := w.UpdateMany(points); err != nil {
							t.Fatal(err)
						}
						compact := seq%9 == 8
						if compact {
							if err := w.MergeOutOfOrder(); err != nil {
								t.Fatal(err)
							}
						}
						if seq == 3 {
							closeSource()
							db, err = openMemoryTestStore(t, dir, options)
							if err != nil {
								t.Fatal(err)
							}
							capture, err := ReadSnapshotIn(ctx, "metric", path, root)
							if err != nil {
								t.Fatal(err)
							}
							staged, err := db.StageFileSnapshot(ctx, capture)
							if err != nil {
								t.Fatal(err)
							}
							if _, err := db.PublishFileOwnership(ctx, capture, staged); err != nil {
								t.Fatal(err)
							}
							// Production imports fold sidecars. Put the filesystem
							// oracle at that same boundary before both resume writes.
							oracle, err := whisper.OpenWithOptions(path, &whisper.Options{OutOfOrder: true, Now: func() time.Time { return importFoldTime }})
							if err != nil {
								t.Fatal(err)
							}
							if _, err := foldSidecar(oracle, importFoldTime); err != nil {
								oracle.Close()
								t.Fatal(err)
							}
							if err := oracle.Close(); err != nil {
								t.Fatal(err)
							}
						} else if db != nil {
							err := db.UpdateManyMaintained(ctx, "metric", input, store.ContinuationMaintenance{Allow: func() bool { return compact }, Result: func(merged bool, err error) {
								if merged {
									merges++
								}
							}})
							if err != nil {
								t.Fatalf("write round%d: %v", seq, err)
							}
						}
						if db == nil {
							continue
						}
						if seq%11 == 10 {
							if err := db.Compact(); err != nil {
								t.Fatal(err)
							}
						}
						if seq%17 == 16 {
							if err := db.Close(); err != nil {
								t.Fatal(err)
							}
							db = nil
							db, err = openMemoryTestStore(t, dir, options)
							if err != nil {
								t.Fatal(err)
							}
						}
						now = time.Unix(stamp+3, 0)
						ages := []int{8, 20, 100, 240, fineWindow}
						// The bounded fine read covers every populated fine slot.
						// Check the full fine and minute spans at both ends; on
						// the intermediate boundaries verify the physical state
						// and read the minute archive without its empty history.
						if seq == 3 || compact || seq%17 == 16 || seq == rounds-1 {
							if seq == 3 || seq == rounds-1 || config.seed <= 128 {
								ages = append(ages, 172800, 2419200)
							} else {
								ages = append(ages, 172801)
							}
							if w != nil {
								closeSource()
							}
							if err := db.VerifyContinuationSource(ctx, "metric", path); err != nil {
								t.Fatalf("physical state round%d: %v", seq, err)
							}
						}
						if w == nil {
							openSource()
						}
						until := int(now.Unix()) - 1
						var fine *whisper.TimeSeries
						if config.seed > 128 {
							// The production fixtures' nested windows all select
							// the same 1s archive. Decode its native bytes once;
							// the store still fetches each original window.
							fine, err = w.Fetch(int(now.Unix())-fineWindow, until)
							if err != nil {
								t.Fatal(err)
							}
						}
						for _, age := range ages {
							from := int(now.Unix()) - age
							want, skip := fine, 0
							if fine != nil && age <= fineWindow {
								skip = fineWindow - age
							} else {
								want, err = w.Fetch(from, until)
								if err != nil {
									t.Fatal(err)
								}
							}
							var got *store.Series
							if xff == 0 && (seq == 0 || seq == rounds-1) {
								func() {
									defer db.SetFetchSharedIteratorForTest(false)()
									got, err = db.Fetch(ctx, "metric", from, until)
								}()
							} else {
								got, err = db.Fetch(ctx, "metric", from, until)
							}
							if err != nil {
								t.Fatalf("fetch round%d age%d: %v", seq, age, err)
							}
							if want == nil || got == nil {
								if want != nil || got != nil {
									t.Fatal("fetch presence mismatch")
								}
								continue
							}
							if want.FromTime()+skip*want.Step() != got.FromTime || want.UntilTime() != got.UntilTime || want.Step() != got.Step || len(want.Values())-skip != len(got.Values) {
								t.Fatalf("fetch shape round%d age%d", seq, age)
							}
							for i, v := range want.Values()[skip:] {
								if math.IsNaN(v) && math.IsNaN(got.Values[i]) {
									continue
								}
								if math.Float64bits(v) != math.Float64bits(got.Values[i]) {
									t.Fatalf("round%d age%d timestamp%d: source=%g shared=%g", seq, age, got.FromTime+i*got.Step, v, got.Values[i])
								}
							}
						}
					}
					if merges == 0 {
						t.Fatal("trace did not compact an OOO sidecar")
					}
				}
				cases.Go(func() {
					slots <- struct{}{}
					defer func() { <-slots }()
					t.Run(fmt.Sprintf("%s/%s/xff%g", config.name, method, xff), run)
				})
			}
		}
	}
}
