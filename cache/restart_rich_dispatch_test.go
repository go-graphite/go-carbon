package cache

import (
	"fmt"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/internal/recovery"
	"github.com/go-graphite/go-carbon/points"
)

const restartFixtureFullPoints = 960

func restartFixturePoints(name string, count int, first time.Time, timestamp int64) *points.Points {
	data := make([]points.Point, count)
	for i := range data {
		data[i] = points.Point{Timestamp: timestamp + int64(i), Value: float64(i)}
	}
	if count >= 4 {
		data[0].Value = math.Float64frombits(0x7ff8000000000001)
		data[1].Value = math.Copysign(0, -1)
		data[2].Value = math.Inf(-1)
		data[2].Timestamp = data[1].Timestamp
		data[3].Timestamp = data[0].Timestamp - 1
	}
	return &points.Points{Metric: name, Data: data, FirstArrival: first.UnixNano()}
}

// A compact checkpoint with aged, known names and one new, urgent name.
// Live arrivals use the ordinary cache entry point after the real restore.
func restartFixture(t *testing.T, thin, full int, oldestOnly bool) *Cache {
	t.Helper()
	return restartFixtureWithCheckpoint(t, oldestOnly, func(write func(*points.Points) error) {
		old := time.Now().Add(-20 * time.Minute)
		for i := range thin + full {
			name, count := fmt.Sprintf("thin.%04d", i), 13
			if i >= thin {
				name, count = fmt.Sprintf("saved-full.%04d", i-thin), restartFixtureFullPoints
			}
			if err := write(restartFixturePoints(name, count, old, 60)); err != nil {
				t.Fatal(err)
			}
		}
		if err := write(restartFixturePoints("new.0", 1, old, 60)); err != nil {
			t.Fatal(err)
		}
	})
}

func restartFixtureWithCheckpoint(t *testing.T, oldestOnly bool, save func(func(*points.Points) error)) *Cache {
	t.Helper()
	dir, root := t.TempDir(), t.TempDir()
	writeRestartCheckpoint(t, dir, root, save)
	return restoreRestartCheckpoint(t, dir, root, oldestOnly)
}

func writeRestartCheckpoint(t *testing.T, dir, root string, save func(func(*points.Points) error)) {
	t.Helper()
	builder := recovery.NewBuilder(func(name string) bool { return name != "new.0" })
	dump, err := recovery.NewWriterFormat(filepath.Join(dir, "cache-compact.1.2.bin"), 0, 64<<10, builder, recovery.FormatCompact)
	if err != nil {
		t.Fatal(err)
	}
	save(dump.WritePoints)
	cacheFile, err := dump.Close()
	if err != nil {
		t.Fatal(err)
	}
	wal, err := recovery.NewWriter(filepath.Join(dir, "input.1.2.bin"), 1, 4096, builder)
	if err != nil {
		t.Fatal(err)
	}
	inputFile, err := wal.Close()
	if err != nil {
		t.Fatal(err)
	}
	indexFile, err := recovery.WriteIndex(dir, builder)
	if err != nil {
		t.Fatal(err)
	}
	if err := recovery.Publish(dir, root, cacheFile, inputFile, indexFile, "test-read-index"); err != nil {
		t.Fatal(err)
	}
}

func restoreRestartCheckpoint(t *testing.T, dir, root string, oldestOnly bool) *Cache {
	t.Helper()
	bundle, err := recovery.OpenBundle(dir, root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bundle.Close() })

	c := batchingCache(t, restartFixtureFullPoints, restartFixtureFullPoints*time.Second)
	t.Cleanup(c.Stop)
	c.SetMaxSize(20_000_000_000)
	c.SetWriteoutPacing(true)
	c.SetWriteoutRestoreSpread(true)
	c.SetWriteoutSparseSpread(true)
	if err := c.SetWriteoutSpread(.25); err != nil {
		t.Fatal(err)
	}
	// The configured sorted strategy supplies the pre-change age-only
	// oracle. These comparisons use a single warm/cold partition.
	if oldestOnly {
		if err := c.SetWriteStrategy("sorted"); err != nil {
			t.Fatal(err)
		}
	} else {
		c.SetRestartOrder(func() bool { return true })
	}
	c.EnableInputLog()
	if err := c.AttachPendingRecoveryWithPreparedNames(bundle); err != nil {
		t.Fatal(err)
	}
	if err := c.RecoverPending(nil, 0); err != nil {
		t.Fatal(err)
	}
	return c
}

func restartFixtureAddFull(c *Cache, start, count int) {
	first := time.Now().Add(-time.Second)
	for i := start; i < start+count; i++ {
		c.Add(restartFixturePoints(fmt.Sprintf("live-full.%04d", i), restartFixtureFullPoints, first, 3600))
	}
}

func restartFixtureTake(t *testing.T, c *Cache) *points.Points {
	t.Helper()
	name := c.WriteoutQueue().TryGet()
	p, ok := c.PopNotConfirmed(name)
	if !ok {
		t.Fatalf("no batch for dispatched metric %q", name)
	}
	return p
}

// Restart writeout reserves 1 attempt in 4 for batches of at least 384 points and averages at least 249 points per update in the mixed-load fixture.
func TestPerfRestartRichDispatchCheckpointPrefix(t *testing.T) {
	t.Parallel()
	if restartRichMinPoints != 384 || restartRichEvery != 4 {
		t.Fatalf("rich lane reserves 1 in %d attempts for %d points", restartRichEvery, restartRichMinPoints)
	}
	const thin, full, updates = 2048, 512, 512
	c := restartFixture(t, thin, 0, false)
	q := c.WriteoutQueue()
	q.update() // The retained plan has no full batches.
	restartFixtureAddFull(c, 0, full)
	q.update()

	if !c.WriteoutReady("thin.0000") || !c.WriteoutReady("live-full.0000") || !c.WriteoutReady("new.0") {
		t.Fatal("expected expired restored, full live, and new checkpoint batches to be eligible")
	}
	var fullWritten, pointCount int
	for range updates {
		p := restartFixtureTake(t, c)
		if len(p.Data) == restartFixtureFullPoints {
			fullWritten++
		}
		pointCount += len(p.Data)
		c.Confirm(p)
	}
	perUpdate := float64(pointCount) / updates
	t.Logf("%d updates: %d full (%.0f%%), %.2f points/update", updates, fullWritten, 100*float64(fullWritten)/updates, perUpdate)
	if fullWritten != updates/4 || perUpdate < 249 {
		t.Fatalf("need 25%% full batches and at least 249 points/update, got %d/%d and %.2f", fullWritten, updates, perUpdate)
	}
}

func TestRestartRichDispatchDrainsEveryCheckpointName(t *testing.T) {
	t.Parallel()
	const thin, full = 48, 12
	// With both lanes busy, at least one ordinary turn in four and one
	// rich turn in eight prefer the retained checkpoint plan.
	const bound = max(4*(thin+1), 8*full)
	c := restartFixture(t, thin, full, false)
	// Every saved name is cold. Warm rich traffic arrives on every update.
	c.SetRestartWarmFirst(func(name string) bool { return strings.HasPrefix(name, "live-full.") }, nil, nil)
	q := c.WriteoutQueue()
	q.update()
	var updates int
	for updates < bound && c.PendingOutstanding() != 0 {
		restartFixtureAddFull(c, updates, 1)
		q.update()
		p := restartFixtureTake(t, c)
		c.Confirm(p)
		updates++
	}
	t.Logf("checkpoint with %d thin, %d full and one new name: drained in %d successful updates (bound %d)", thin, full, updates, bound)
	if left := c.PendingOutstanding(); left != 0 {
		t.Fatalf("%d checkpoint names still unconfirmed after %d updates", left, bound)
	}
}

func TestRestartRichDispatchSkipsReplacedRichBatch(t *testing.T) {
	c := New()
	t.Cleanup(c.Stop)
	c.SetRestartOrder(func() bool { return true })
	now := time.Now()
	for i := range 3 {
		c.Add(points.OnePoint(fmt.Sprintf("thin.%d", i), 1, int64(i)))
	}
	c.Add(restartFixturePoints("replaced", restartFixtureFullPoints, now, 10))
	c.Add(restartFixturePoints("still-full", restartFixtureFullPoints, now, 20))
	q := c.WriteoutQueue()
	q.update()

	c.Pop("replaced")
	c.Add(points.OnePoint("replaced", 1, 10))
	for i := range 3 {
		p := restartFixtureTake(t, c)
		if want := fmt.Sprintf("thin.%d", i); p.Metric != want {
			t.Fatalf("ordinary turn got %q, want %q", p.Metric, want)
		}
		c.Confirm(p)
	}
	p := restartFixtureTake(t, c)
	if p.Metric != "still-full" {
		t.Fatalf("rich turn selected %q after the old batch was replaced", p.Metric)
	}
	c.Confirm(p)

	q.update()
	p = restartFixtureTake(t, c)
	if p.Metric != "replaced" || len(p.Data) != 1 {
		t.Fatalf("replacement was lost after refresh: %q, %d points", p.Metric, len(p.Data))
	}
	c.Confirm(p)
}

func TestRestartRichDispatchPreservesPointBits(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name       string
		oldestOnly bool
	}{{"oldest", true}, {"mixed", false}}
	var baseline map[string][]points.Point
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := restartFixture(t, 12, 4, tc.oldestOnly)
			restartFixtureAddFull(c, 0, 8)
			q := c.WriteoutQueue()
			q.update()
			q.update() // Exercise overlapping snapshots, including after retry.
			written := make(map[string][]points.Point)
			retried := false
			for range 26 { // 25 distinct names plus one failed write.
				p := restartFixtureTake(t, c)
				if p.Metric == "thin.0000" && !retried {
					retried = true
					c.Requeue(p)
					q.update()
					continue
				}
				if _, exists := written[p.Metric]; exists {
					t.Fatalf("duplicate successful update of %q", p.Metric)
				}
				written[p.Metric] = slices.Clone(p.Data)
				c.Confirm(p)
			}
			if !retried || c.PendingOutstanding() != 0 || !c.IsEmpty() || q.TryGet() != "" {
				t.Fatal("expected one retry and complete confirmation of both snapshots")
			}
			if tc.oldestOnly {
				baseline = written
				return
			}
			for name, want := range baseline {
				if !slices.EqualFunc(written[name], want, func(a, b points.Point) bool {
					return a.Timestamp == b.Timestamp && math.Float64bits(a.Value) == math.Float64bits(b.Value)
				}) {
					t.Fatalf("timestamp, value bits or per-metric order changed for %q", name)
				}
			}
			t.Logf("%d successful updates matched age-only dispatch bit for bit", len(written))
		})
	}
}

func TestRestartRichDispatchDoubledLoadReplay(t *testing.T) {
	t.Parallel()
	const intervals, updateBudget = 8, 128
	// Eleven full live batches give 82.5 incoming points per write slot,
	// close to 8.3M points/s arriving against 100k updates/s.
	const liveBatches = 11
	type replay struct {
		pointsPerUpdate float64
		growth, peak    int64
	}
	for _, tc := range []struct {
		name      string
		savedThin int
		liveThin  int
	}{
		{"restored thin prefix", 2048, 0},
		{"live thin wave near checkpoint end", 24, 2048},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				run := func(oldestOnly bool) replay {
					c := restartFixture(t, tc.savedThin, 0, oldestOnly)
					for i := range tc.liveThin {
						c.Add(restartFixturePoints(fmt.Sprintf("live-thin.%04d", i), 13, time.Now(), 1800))
					}
					if tc.liveThin > 0 {
						// Let the live thin batches reach their normal pacing deadlines.
						time.Sleep(restartFixtureFullPoints * time.Second)
					}
					q := c.WriteoutQueue()
					q.update()
					start := c.Size()
					minCommitted, peak := math.MaxInt, start
					for i := range intervals {
						restartFixtureAddFull(c, i*liveBatches, liveBatches)
						q.update()
						peak = max(peak, c.Size())
						var committed int
						for range updateBudget {
							p := restartFixtureTake(t, c)
							committed += len(p.Data)
							c.Confirm(p)
						}
						minCommitted = min(minCommitted, committed)
					}
					if tc.liveThin > 0 && c.PendingOutstanding() != 0 {
						t.Fatal("late wave left checkpoint names unconfirmed")
					}
					return replay{float64(minCommitted) / updateBudget, c.Size() - start, peak}
				}
				before, after := run(true), run(false)
				t.Logf("doubled-load replay, worst interval points/update %.2f -> %.2f, cache growth %+d -> %+d, peak %d -> %d points",
					before.pointsPerUpdate, after.pointsPerUpdate, before.growth, after.growth, before.peak, after.peak)
				if before.pointsPerUpdate > 13 || before.growth <= 0 ||
					after.pointsPerUpdate < float64(liveBatches*restartFixtureFullPoints)/updateBudget ||
					after.growth >= 0 || after.peak >= before.peak {
					t.Fatal("mixed dispatch must sustain the replay's input rate and lower the cache peak")
				}
			})
		})
	}
}
