package persister

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"os/exec"
	"regexp"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/helper"
	whisper "github.com/go-graphite/go-whisper"
)

func TestStorageFetchEdges(t *testing.T) {
	t.Parallel()
	now := new(atomic.Int64)
	now.Store(storageEpoch)
	c := storageConfig("metric", "1s:1m,10s:10m,60s:1h", whisper.Sum, 0.5)
	for _, kind := range storageBackends[1:] {
		t.Run(kind, func(t *testing.T) {
			parallelStorageCase(t)
			oracle := newStorageMemoryBackend(t, "classic", now)
			candidate := newStorageMemoryBackend(t, kind, now)
			for _, s := range []*storageBackend{oracle, candidate} {
				storageMust(t, s.create(c))
			}
			for _, populated := range []bool{false, true} {
				if populated {
					for _, s := range []*storageBackend{oracle, candidate} {
						storageMust(t, s.update(c.Name, storagePoints(storageEpoch-50, 50, 1)))
					}
				}
				for _, age := range []int{-1, 0, 1, 59, 60, 61, 599, 600, 601, 3599, 3600, 3601} {
					for _, width := range []int{0, 1, 9, 10, 11, 60} {
						t.Run(fmt.Sprintf("populated=%v/age=%d/width=%d", populated, age, width), func(t *testing.T) {
							from := storageEpoch - age
							want, err := oracle.fetch(c.Name, from, from+width)
							storageMust(t, err)
							got, err := candidate.fetch(c.Name, from, from+width)
							storageMust(t, err)
							if diff := storageSeriesDiff(want, got); diff != "" {
								t.Fatal(diff)
							}
						})
					}
				}
			}
		})
	}
}

func TestStorageRandomizedParity(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"cwhisper-ooo", "pebble-chunk", "pebble-exact"} {
		for _, seed := range []int64{1, 4271, 82597} {
			for _, method := range []whisper.AggregationMethod{whisper.Average, whisper.Sum, whisper.Last, whisper.Max, whisper.Min, whisper.First} {
				t.Run(fmt.Sprintf("%s/seed=%d/%s", kind, seed, method), func(t *testing.T) {
					parallelStorageCase(t)
					now := new(atomic.Int64)
					now.Store(storageEpoch)
					// A fixed seed lets failures replay the same write order and timestamps.
					// skipcq: GSC-G404
					rng := rand.New(rand.NewSource(seed))
					oracle := newStorageMemoryBackend(t, "classic", now)
					candidate := newStorageMemoryBackend(t, kind, now)
					c := storageConfig("metric", "1s:1m,10s:10m,60s:1h", method, 0.5)
					storageMust(t, oracle.create(c))
					storageMust(t, candidate.create(c))
					for round := 0; round < 12; round++ {
						now.Add(int64(rng.Intn(20)))
						batch := make([]whisper.TimeSeriesPoint, 1+rng.Intn(24))
						for i := range batch {
							batch[i] = whisper.TimeSeriesPoint{Time: int(now.Load()) - rng.Intn(750), Value: float64(rng.Intn(201) - 100)}
						}
						if round%3 == 0 {
							batch = append(batch, whisper.TimeSeriesPoint{Time: batch[0].Time, Value: 999})
						}
						storageMust(t, oracle.update(c.Name, batch))
						storageMust(t, candidate.update(c.Name, batch))
						storageCompare(t, oracle, candidate, c, fmt.Sprintf("seed=%d round=%d now=%d batch=%v", seed, round, now.Load(), batch))
						if round%5 == 4 {
							storageMust(t, candidate.compact([]string{c.Name}))
							storageMust(t, candidate.reopen())
							storageCompare(t, oracle, candidate, c, fmt.Sprintf("seed=%d round=%d compacted", seed, round))
						}
					}
				})
			}
		}
	}
}

func TestStorageCircularSlotWriteOrder(t *testing.T) {
	t.Parallel()
	now := new(atomic.Int64)
	now.Store(storageEpoch)
	for _, kind := range storageBackends[1:] {
		for _, schema := range []string{"1s:1m", "1s:10s,10s:1m,60s:1h"} {
			for _, order := range []string{"correction-first", "future-first", "future-only"} {
				if kind == "cwhisper" && order != "future-only" {
					continue // Plain cwhisper does not support historical corrections.
				}
				t.Run(fmt.Sprintf("%s/%s/%s", kind, schema, order), func(t *testing.T) {
					now.Store(storageEpoch)
					oracle := newStorageMemoryBackend(t, "classic", now)
					candidate := newStorageMemoryBackend(t, kind, now)
					c := storageConfig("metric", schema, whisper.Average, 0)
					storageMust(t, oracle.create(c))
					storageMust(t, candidate.create(c))
					initial := []whisper.TimeSeriesPoint{{Time: storageEpoch - 50, Value: 7}, {Time: storageEpoch - 40, Value: 8}}
					correction := []whisper.TimeSeriesPoint{{Time: storageEpoch - 50, Value: 11}}
					future := []whisper.TimeSeriesPoint{{Time: storageEpoch + 10, Value: 9}}
					batches := [][]whisper.TimeSeriesPoint{initial, future, correction}
					switch order {
					case "correction-first":
						batches = [][]whisper.TimeSeriesPoint{initial, correction, future}
					case "future-only":
						batches = [][]whisper.TimeSeriesPoint{initial, future}
					}
					for i, batch := range batches {
						storageMust(t, oracle.update(c.Name, batch))
						storageMust(t, candidate.update(c.Name, batch))
						storageCompare(t, oracle, candidate, c, fmt.Sprintf("batch=%d", i))
					}
					now.Add(20)
					storageCompare(t, oracle, candidate, c, "future-now-visible")
					storageMust(t, candidate.compact([]string{c.Name}))
					storageMust(t, candidate.reopen())
					storageCompare(t, oracle, candidate, c, "compacted-and-reopened")
				})
			}
		}
	}
}

func storageRecoveryBatches(kind string) [][]whisper.TimeSeriesPoint {
	result := [][]whisper.TimeSeriesPoint{storagePoints(storageEpoch-200, 64, 1), storagePoints(storageEpoch-100, 64, 1)}
	if kind != "cwhisper" {
		result = append(result, storagePoints(storageEpoch-136, 36, 1))
	}
	return result
}

// Crash recovery needs at least two metrics to verify that replay and
// compaction recover unrelated keys, including one with no post-flush write.
const storageCrashMetrics = 2

// This helper exits after acknowledged writes without running any defer or
// cleanup. In particular Pebble never receives Close; recovery must replay WAL.
// It models process loss, not a power failure or a torn device write.
func TestStorageCrashWriter(t *testing.T) {
	dir := os.Getenv("GO_CARBON_STORAGE_CRASH_DIR")
	if dir == "" {
		t.Skip("subprocess helper")
	}
	now := storageTestClock(t)
	s := &storageBackend{kind: os.Getenv("GO_CARBON_STORAGE_CRASH_BACKEND"), dir: dir, now: now}
	storageMust(t, s.open())
	for i := range storageCrashMetrics {
		name := fmt.Sprintf("metric-%d", i)
		storageMust(t, s.create(storageConfig(name, "1s:10m", whisper.Average, 0.5)))
		for _, batch := range storageRecoveryBatches(s.kind) {
			storageMust(t, s.update(name, batch))
		}
	}
	if os.Getenv("GO_CARBON_STORAGE_CRASH_FLUSH") == "1" {
		if s.db != nil {
			storageMust(t, s.db.Flush())
		}
		// Leave a mixture of SST data and newer WAL data to recover.
		storageMust(t, s.update("metric-0", storagePoints(storageEpoch-30, 8, 1)))
	}
	// Bypass test cleanup and deferred closes to simulate process termination.
	// skipcq: RVV-A0003
	os.Exit(23)
}

func TestStorageCrashRecovery(t *testing.T) {
	t.Parallel()
	now := new(atomic.Int64)
	now.Store(storageEpoch)
	for _, kind := range storageBackends {
		modes := []string{"unclosed"}
		if kind == "pebble-chunk" || kind == "pebble-exact" {
			modes = append(modes, "sst-and-wal")
		}
		for _, mode := range modes {
			t.Run(kind+"/"+mode, func(t *testing.T) {
				t.Parallel()
				dir := t.TempDir()
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestStorageCrashWriter$")
				cmd.Env = append(os.Environ(), "GO_CARBON_STORAGE_CRASH_DIR="+dir, "GO_CARBON_STORAGE_CRASH_BACKEND="+kind)
				if mode == "sst-and-wal" {
					cmd.Env = append(cmd.Env, "GO_CARBON_STORAGE_CRASH_FLUSH=1")
				}
				output, err := cmd.CombinedOutput()
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) || exitErr.ExitCode() != 23 {
					t.Fatalf("writer did not reach the acknowledged-write exit: %v\n%s", err, output)
				}
				candidate := &storageBackend{kind: kind, dir: dir, now: now}
				storageMust(t, candidate.open())
				t.Cleanup(func() { storageMust(t, candidate.close()) })
				oracle := newStorageMemoryBackend(t, "classic", now)
				var metrics []string
				for i := range storageCrashMetrics {
					c := storageConfig(fmt.Sprintf("metric-%d", i), "1s:10m", whisper.Average, 0.5)
					storageMust(t, oracle.create(c))
					for _, batch := range storageRecoveryBatches(kind) {
						storageMust(t, oracle.update(c.Name, batch))
					}
					if mode == "sst-and-wal" && i == 0 {
						storageMust(t, oracle.update(c.Name, storagePoints(storageEpoch-30, 8, 1)))
					}
					storageCompare(t, oracle, candidate, c, "crash-recovery")
					for _, s := range []*storageBackend{oracle, candidate} {
						storageMust(t, s.update(c.Name, storagePoints(storageEpoch-10, 8, 1)))
					}
					metrics = append(metrics, c.Name)
				}
				storageMust(t, candidate.compact(metrics))
				storageMust(t, candidate.reopen())
				for _, name := range metrics {
					c := storageConfig(name, "1s:10m", whisper.Average, 0.5)
					storageCompare(t, oracle, candidate, c, "post-recovery-write-and-compaction")
				}
			})
		}
	}
}

func TestStorageConcurrentMetrics(t *testing.T) {
	t.Parallel()
	now := new(atomic.Int64)
	now.Store(storageEpoch)
	for _, kind := range storageBackends {
		t.Run(kind, func(t *testing.T) {
			parallelStorageCase(t)
			candidate := newStorageBackend(t, kind, now)
			oracle := newStorageBackend(t, "classic", now)
			var wg sync.WaitGroup
			for metric := 0; metric < 8; metric++ {
				c := storageConfig(fmt.Sprintf("metric-%d", metric), "1s:10m", whisper.Average, 0.5)
				storageMust(t, candidate.create(c))
				storageMust(t, oracle.create(c))
				wg.Go(func() {
					for batch := 0; batch < 8; batch++ {
						input := storagePoints(storageEpoch-256+batch*8, 8, 1)
						for i := range input {
							input[i].Value += float64(metric * 100)
						}
						for _, s := range []*storageBackend{oracle, candidate} {
							if err := s.update(c.Name, input); err != nil {
								t.Errorf("metric=%s batch=%d: %v", c.Name, batch, err)
								return
							}
						}
						v, err := candidate.fetch(c.Name, storageEpoch-256, storageEpoch)
						if err != nil || v == nil {
							t.Errorf("read during writes: series=%v err=%v", v, err)
							return
						}
					}
				})
			}
			wg.Wait()
			storageMust(t, candidate.reopen())
			for metric := 0; metric < 8; metric++ {
				c := storageConfig(fmt.Sprintf("metric-%d", metric), "1s:10m", whisper.Average, 0.5)
				storageCompare(t, oracle, candidate, c, "concurrent-metrics-reopened")
			}
		})
	}
}

// Drive the real persister path too: direct library parity alone cannot catch
// configuration wiring or an acknowledgement that drops an uncommitted batch.
func TestStoragePersisterRoundTrip(t *testing.T) {
	t.Parallel()
	now := new(atomic.Int64)
	now.Store(storageEpoch)
	for _, kind := range storageBackends {
		t.Run(kind, func(t *testing.T) {
			parallelStorageCase(t)
			candidate := newStorageBackend(t, kind, now)
			oracle := newStorageBackend(t, "classic", now)
			c := storageConfig("metric", "1s:10m", whisper.Average, 0.5)
			storageMust(t, oracle.create(c))
			cache := &fakeCache{}
			p := NewWhisper(candidate.dir, WhisperSchemas{{Name: "all", Pattern: regexp.MustCompile(".*"), Retentions: whisper.NewRetentionsNoPointer(c.Retentions)}}, NewWhisperAggregation(), nil, cache.pop, cache.confirm, cache.pop)
			p.whisperNow = func() time.Time { return time.Unix(now.Load(), 0) }
			p.SetRequeue(cache.requeue)
			p.SetFLock(true)
			p.SetCompressed(kind == "cwhisper" || kind == "cwhisper-ooo")
			if candidate.db != nil {
				p.SetMetricStore(candidate.db)
			}
			if kind == "cwhisper-ooo" {
				p.EnableOutOfOrder(1, 1<<30)
				p.outOfOrder.ticker = helper.NewHardThrottleTicker(1)
				t.Cleanup(p.outOfOrder.ticker.Stop)
			}
			count := 0
			for _, batch := range storageRecoveryBatches(kind) {
				storageMust(t, oracle.update(c.Name, batch))
				for _, point := range batch {
					cache.add(c.Name, int64(point.Time), point.Value)
					count++
				}
				p.store(c.Name)
				if cache.confirmedPoints() != count || cache.notConfirmedPoints() != 0 {
					t.Fatalf("acknowledgements: confirmed=%d want=%d pending=%d", cache.confirmedPoints(), count, cache.notConfirmedPoints())
				}
			}
			storageMust(t, candidate.reopen())
			storageCompare(t, oracle, candidate, c, "persister-reopened")
			v, err := candidate.fetch(c.Name, storageEpoch-200, storageEpoch-199)
			storageMust(t, err)
			if v == nil || len(v.values) != 1 || math.IsNaN(v.values[0]) {
				t.Fatal("persisted query is empty")
			}
		})
	}
}

func TestStorageEpochCrossingFetchParity(t *testing.T) {
	now := storageTestClock(t)
	now.Store(1000)
	c := storageConfig("metric", "10s:30m", whisper.Average, 0)
	tests := []struct {
		name   string
		points []whisper.TimeSeriesPoint
	}{
		{name: "empty"},
		{name: "missing-slot-zero", points: []whisper.TimeSeriesPoint{{Time: 10, Value: 1}, {Time: 20, Value: 2}, {Time: 990, Value: 3}}},
		// 1800 aliases physical slot zero, but has a different timestamp and is
		// not part of these reads. Its presence must suppress Whisper's zero sentinel.
		{name: "occupied-slot-zero", points: []whisper.TimeSeriesPoint{{Time: 10, Value: 1}, {Time: 20, Value: 2}, {Time: 990, Value: 3}, {Time: 1800, Value: 4}}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			oracle := newStorageMemoryBackend(t, "classic", now)
			candidate := newStorageMemoryBackend(t, "pebble-chunk", now)
			for _, s := range []*storageBackend{oracle, candidate} {
				storageMust(t, s.create(c))
				storageMust(t, s.update(c.Name, tt.points))
			}
			for _, from := range []int{-600, -60, 0} {
				want, err := oracle.fetch(c.Name, from, 1000)
				storageMust(t, err)
				got, err := candidate.fetch(c.Name, from, 1000)
				storageMust(t, err)
				if diff := storageSeriesDiff(want, got); diff != "" {
					t.Fatalf("query=[%d,1000): %s", from, diff)
				}
			}
		})
	}
}
