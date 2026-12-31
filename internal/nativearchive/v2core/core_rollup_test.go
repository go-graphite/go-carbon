package v2core

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2convert"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	whisper "github.com/go-graphite/go-whisper"
)

type rollupFixture struct {
	source, root string
	plan         v2convert.Plan
	metrics      []chunkstore.Snapshot
}

func makeRollupFixture(t *testing.T, n int) rollupFixture {
	t.Helper()
	dir := t.TempDir()
	f := rollupFixture{source: filepath.Join(dir, "checkpoint"), root: filepath.Join(dir, "owner")}
	month := time.Date(2024, time.February, 1, 0, 0, 0, 0, time.UTC).Unix()
	now := month + 128
	store, err := chunkstore.Open(filepath.Join(dir, "writer"), chunkstore.Options{
		ExactBlocks: true, Now: func() time.Time { return time.Unix(now, 0) },
	})
	check(t, err)
	var names []string
	for i := range n {
		grid := [][3]int{{1, 5, 20}, {2, 8, 32}, {5, 15, 60}}[i%3]
		r := []chunkstore.Retention{{Step: grid[0], Count: 512}, {Step: grid[1], Count: 384}, {Step: grid[2], Count: 192}}
		name := fmt.Sprintf("fixture.rollup.%02d", i)
		names = append(names, name)
		method := chunkstore.AggregationMethod(1 + i%6)
		s := chunkstore.Snapshot{Metadata: chunkstore.Metadata{MetricConfig: chunkstore.MetricConfig{
			Name: name, Retentions: r, AggregationMethod: method, XFilesFactor: 0.5,
		}}}
		for _, arc := range r {
			s.Archives = append(s.Archives, chunkstore.Archive{Retention: arc})
		}
		for j := -2 * grid[2]; j < 2*grid[2]; j += grid[0] {
			if j%7 != 2 {
				value := float64((j+3)%13 - i)
				if j%11 == 0 {
					value = math.Copysign(0, -1)
				}
				s.Archives[0].Points = append(s.Archives[0].Points, chunkstore.Point{Timestamp: month + int64(j), Value: value})
			}
		}
		_, err := store.CreateFromSnapshot(t.Context(), s)
		check(t, err)
		f.metrics = append(f.metrics, s)
	}
	check(t, store.Flush())
	check(t, store.Checkpoint(f.source))
	check(t, store.Close())
	f.plan = checkpointPlan(t, f.source, names, now)
	f.convert(t, f.root, "")
	return f
}

func (f rollupFixture) convert(t *testing.T, root, policy string) {
	t.Helper()
	plan := f.plan
	plan.RollupPolicy = policy
	export, dict := root+"-export", root+"-dict"
	_, err := v2convert.ConvertWithKeyPolicy(t.Context(), f.source, export, dict, v2convert.DenseLayout, v2convert.PackedKeys, plan, 8<<20)
	check(t, err)
	check(t, BootstrapWithKeyPolicy(t.Context(), root, export, dict, v2convert.PackedKeys))
}

type rollupTestKey struct {
	name    string
	archive uint32
	time    int64
}

func projectedRollups(t *testing.T, s *Snapshot, names []string, group v2part.Group) (int64, map[rollupTestKey]uint64) {
	t.Helper()
	out := make(map[rollupTestKey]uint64)
	byID := make(map[uint64]string, len(names))
	for _, name := range names {
		id, ok, err := s.PackedID(group, name)
		check(t, err)
		if !ok {
			t.Fatalf("no ID for %q", name)
		}
		byID[id] = name
	}
	through, err := s.ScanRollups(t.Context(), func(c RollupCell) error {
		k := rollupTestKey{byID[c.ID], c.Archive, c.Time}
		if _, ok := out[k]; ok || k.name == "" {
			return fmt.Errorf("duplicate or foreign rollup cell %+v", k)
		}
		out[k] = c.Bits
		return nil
	})
	check(t, err)
	return through, out
}

func rollupOptions(through int64, batches int) MaintenanceOptions {
	return MaintenanceOptions{MaxPartBytes: 8 << 20, Rollup: &RollupOptions{Through: through, Workers: 4, MaxBatches: batches}}
}

func testWhisperRollups(t *testing.T, f rollupFixture) map[rollupTestKey]uint64 {
	t.Helper()
	out := make(map[rollupTestKey]uint64)
	for i, m := range f.metrics {
		var retentions []whisper.Retention
		for _, a := range m.Archives {
			retentions = append(retentions, whisper.NewRetention(a.Retention.Step, a.Retention.Count))
		}
		w, err := whisper.CreateWithOptions(filepath.Join(t.TempDir(), "oracle.wsp"), whisper.NewRetentionsNoPointer(retentions),
			whisper.AggregationMethod(m.Metadata.AggregationMethod), m.Metadata.XFilesFactor, &whisper.Options{
				Sparse: true, Now: func() time.Time { return time.Unix(f.plan.Now, 0) },
			})
		check(t, err)
		var points []*whisper.TimeSeriesPoint
		for _, p := range m.Archives[0].Points {
			points = append(points, &whisper.TimeSeriesPoint{Time: int(p.Timestamp), Value: p.Value})
		}
		check(t, w.UpdateMany(points))
		for a := 1; a < len(m.Archives); a++ {
			coarse, err := w.ArchivePoints(a)
			check(t, err)
			for _, p := range coarse {
				if int64(p.Time+m.Archives[a].Retention.Step) > f.plan.Now {
					continue
				}
				out[rollupTestKey{f.plan.Names[i], uint32(a), int64(p.Time)}] = math.Float64bits(p.Value)
			}
		}
		check(t, w.Close())
	}
	return out
}

func TestNativeRollupDifferential(t *testing.T) {
	f := makeRollupFixture(t, 12)
	converted := filepath.Join(t.TempDir(), "classic")
	f.convert(t, converted, v2convert.ClassicClosed)
	classic := make(map[rollupTestKey]uint64)
	for key, value := range ownerRows(t, openSnapshot(t, converted)) {
		k, err := v2part.Decode([]byte(key))
		check(t, err)
		if k.Archive > 0 && k.Archive != v2part.MetadataArchive {
			p, _, _, err := sealrollup.ReadRecord(value)
			check(t, err)
			classic[rollupTestKey{string(k.Metric), k.Archive, p.Time}] = p.Bits
		}
	}
	whisper := testWhisperRollups(t, f)
	if len(classic) == 0 || !maps.Equal(classic, whisper) {
		t.Fatalf("converter and Whisper differ: converter %d, Whisper %d", len(classic), len(whisper))
	}

	progress := runMaintenance(t, f.root, rollupOptions(f.plan.Now, 1)).Rollup
	if progress.Complete || progress.Batches != 1 || progress.Chunks < 2 || progress.Windows == 0 {
		t.Fatalf("expected a partitioned progress checkpoint: %+v", progress)
	}
	saved := filepath.Join(t.TempDir(), "partial")
	readReplay(t, f.root, saved)
	final := runMaintenance(t, saved, rollupOptions(f.plan.Now, 0)).Rollup
	if !final.Complete || final.Cursor <= progress.Cursor || final.Batches != 1 || final.Windows+progress.Windows != len(classic) {
		t.Fatalf("resume did not write exactly the remaining cells: start %+v, end %+v", progress, final)
	}
	s := openSnapshot(t, saved)
	fence, actual := projectedRollups(t, s, f.plan.Names, f.plan.Group)
	if fence != f.plan.Now || !maps.Equal(classic, actual) {
		t.Fatalf("owner and converter differ at %d: owner %d, converter %d", fence, len(actual), len(classic))
	}
	// The finished snapshot remains independently readable on reopen.
	complete := filepath.Join(t.TempDir(), "complete")
	check(t, s.Save(t.Context(), complete))
	reopened, savedCells := projectedRollups(t, openSnapshot(t, complete), f.plan.Names, f.plan.Group)
	if reopened != fence || !maps.Equal(actual, savedCells) {
		t.Fatal("snapshot changed the completed rollup checkpoint")
	}
}

func TestNativeRollupActiveWindow(t *testing.T) {
	f := makeRollupFixture(t, 1)
	now := f.plan.Now
	runMaintenance(t, f.root, rollupOptions(now, 0))
	data, _, _ := maintenanceView(t, f.root)
	var key v2part.Key
	for raw := range data {
		k, err := v2part.Decode([]byte(raw))
		check(t, err)
		if k.Partition == v2part.MonthPartition(now) && k.Archive == 0 {
			key = k
			break
		}
	}
	if key.Metric == "" {
		t.Fatal("missing fixture scope")
	}
	var arrivals []v2part.Row
	for i, offset := range []int64{-1, 0, 1} {
		stamp := now + offset
		key.BlockStart = stamp % 512
		encoded, err := partsformat.Encode(key)
		check(t, err)
		point := sealrollup.Sample{Time: stamp, Bits: math.Float64bits(float64(i + 1))}
		arrivals = append(arrivals, v2part.Row{Key: encoded, Value: sealrollup.EncodeRecord(point, 11)})
	}
	commitReplayRows(t, f.root, arrivals...)
	want := rollupTestKey{f.plan.Names[0], 1, now - now%5}
	owner, err := OpenMaintenance(t.Context(), f.root)
	check(t, err)
	defer func() { check(t, owner.Close()) }()
	pinned, err := owner.Snapshot()
	check(t, err)
	defer func() { check(t, pinned.Close()) }()

	first, err := owner.Maintain(t.Context(), rollupOptions(now, 0))
	check(t, err)
	if first.ScopesCompacted == 0 || !first.Rollup.Complete {
		t.Fatalf("pending input was not compacted before seal: %+v", first)
	}
	current, err := owner.Snapshot()
	check(t, err)
	_, cells := projectedRollups(t, current, f.plan.Names, f.plan.Group)
	if _, early := cells[want]; early {
		t.Fatal("active coarse window appeared before its end")
	}
	rows := ownerRows(t, current)
	check(t, current.Close())
	for _, a := range arrivals {
		if !bytes.Equal(rows[string(a.Key)], a.Value) {
			t.Fatal("maintenance lost an active-window arrival")
		}
	}

	next := want.time + 5
	_, err = owner.Maintain(t.Context(), rollupOptions(next, 0))
	check(t, err)
	current, err = owner.Snapshot()
	check(t, err)
	fence, cells := projectedRollups(t, current, f.plan.Names, f.plan.Group)
	check(t, current.Close())
	if fence != next || cells[want] != math.Float64bits(2) {
		t.Fatalf("closing window: fence %d, coarse value %g", fence, math.Float64frombits(cells[want]))
	}
	earlier, old := projectedRollups(t, pinned, f.plan.Names, f.plan.Group)
	if _, exists := old[want]; earlier != now || exists {
		t.Fatal("pinned checkpoint changed after publication")
	}
	check(t, pinned.Close())
	retry, err := owner.Maintain(t.Context(), rollupOptions(next, 0))
	check(t, err)
	if retry.Rollup.Batches != 0 || retry.Rollup.Windows != 0 || !retry.Rollup.Complete || retry.DeferredFiles != 0 {
		t.Fatalf("repeat was not a no-op after reclaim: %+v", retry)
	}

	// Fine retention has passed, but the committed coarse winner still
	// supplies the wider archive on the next checkpoint.
	_, err = owner.Maintain(t.Context(), rollupOptions(next+520, 0))
	check(t, err)
	current, err = owner.Snapshot()
	check(t, err)
	_, carried := projectedRollups(t, current, f.plan.Names, f.plan.Group)
	check(t, current.Close())
	if carried[want] != cells[want] {
		t.Fatal("advancing the fence dropped a closed cell still in the coarse archive")
	}
}

func TestNativeRollupSupersedesStaleProgress(t *testing.T) {
	f := makeRollupFixture(t, 9)
	now, next := f.plan.Now, f.plan.Now+120
	runMaintenance(t, f.root, rollupOptions(now, 0))
	first := runMaintenance(t, f.root, rollupOptions(next, 1)).Rollup
	if first.Complete || first.Chunks == 0 {
		t.Fatalf("expected a staged generation: %+v", first)
	}

	owner, err := OpenReadOnly(t.Context(), f.root)
	check(t, err)
	var obsolete []string
	for _, chunk := range owner.rollups.building {
		obsolete = append(obsolete, filepath.Join(f.root, chunk.file().path()))
	}
	s, err := owner.Snapshot()
	check(t, err)
	fence, cells := projectedRollups(t, s, f.plan.Names, f.plan.Group)
	if fence != now || len(cells) == 0 {
		t.Fatal("staged generation replaced the last complete checkpoint")
	}

	// Choose a fine archive in the committed prefix of the new generation.
	rows := ownerRows(t, s)
	var key v2part.Key
	for raw := range rows {
		k, err := v2part.Decode([]byte(raw))
		check(t, err)
		if k.Archive != 0 || k.Partition != v2part.MonthPartition(now) {
			continue
		}
		id, ok, err := s.PackedID(f.plan.Group, string(k.Metric))
		check(t, err)
		if ok && id <= first.Cursor {
			key = k
			break
		}
	}
	check(t, s.Close())
	check(t, owner.Close())
	if key.Metric == "" {
		t.Fatal("fixture has no fine key in the committed prefix")
	}
	var policy chunkstore.MetricConfig
	for _, m := range f.metrics {
		if m.Metadata.Name == string(key.Metric) {
			policy = m.Metadata.MetricConfig
			break
		}
	}
	fine, coarse := policy.Retentions[0], policy.Retentions[1]
	step := int64(coarse.Step)
	start := now - now%step + step
	var arrivals []v2part.Row
	for stamp := start; stamp < start+step; stamp += int64(fine.Step) {
		key.BlockStart = stamp / int64(fine.Step) % int64(fine.Count)
		raw, err := partsformat.Encode(key)
		check(t, err)
		point := sealrollup.Sample{Time: stamp, Bits: math.Float64bits(2)}
		arrivals = append(arrivals, v2part.Row{Key: raw, Value: sealrollup.EncodeRecord(point, 11)})
	}
	commitReplayRows(t, f.root, arrivals...)
	restart := runMaintenance(t, f.root, rollupOptions(next, 1))
	if restart.ScopesCompacted == 0 || restart.Rollup.Complete || restart.Rollup.Cursor != first.Cursor {
		t.Fatalf("changed input did not restart from the first batch: %+v", restart)
	}
	for _, path := range obsolete {
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("stale staged chunk was not reclaimed: %v", err)
		}
	}

	runMaintenance(t, f.root, rollupOptions(next, 0))
	fence, cells = projectedRollups(t, openSnapshot(t, f.root), f.plan.Names, f.plan.Group)
	want := float64(2)
	if policy.AggregationMethod == chunkstore.Sum {
		want *= float64(len(arrivals))
	}
	if fence != next || cells[rollupTestKey{policy.Name, 1, start}] != math.Float64bits(want) {
		t.Fatal("restarted checkpoint omitted an arrival in the old prefix")
	}
}

func TestNativeRollupCrash(t *testing.T) {
	if root := os.Getenv("NATIVE_ROLLUP_CRASH_ROOT"); root != "" {
		stop, err := strconv.Atoi(os.Getenv("NATIVE_ROLLUP_CRASH_STEP"))
		check(t, err)
		fence, err := strconv.ParseInt(os.Getenv("NATIVE_ROLLUP_CRASH_FENCE"), 10, 64)
		check(t, err)
		owner, err := OpenMaintenance(t.Context(), root)
		check(t, err)
		_, err = owner.maintain(t.Context(), maintenanceOptions{
			MaintenanceOptions: rollupOptions(fence, 0),
			now:                time.Now,
			observe: func(step maintenanceStep) error {
				if int(step) == stop {
					return syscall.Kill(os.Getpid(), syscall.SIGKILL)
				}
				return nil
			},
		})
		check(t, err)
		t.Fatal("test process did not reach crash point")
	}
	f := makeRollupFixture(t, 9)
	start := runMaintenance(t, f.root, rollupOptions(f.plan.Now, 1)).Rollup
	prefix := openSnapshot(t, f.root)
	control := filepath.Join(t.TempDir(), "control")
	check(t, prefix.Save(t.Context(), control))
	wantStats := runMaintenance(t, control, rollupOptions(f.plan.Now, 0)).Rollup
	_, want := projectedRollups(t, openSnapshot(t, control), f.plan.Names, f.plan.Group)

	for _, point := range []struct {
		name string
		step maintenanceStep
	}{
		{"chunks-written", rollupChunksWritten},
		{"chunks-synced", rollupChunksSynced},
		{"directory-synced", rollupDirectorySynced},
		{"catalog-prepared", rollupCatalogPrepared},
		{"checkpoint-committed", rollupCheckpointCommitted},
	} {
		t.Run(point.name, func(t *testing.T) {
			// Save before pausing for parallel execution. A child in
			// fork/exec can inherit a sibling's open lock even though
			// Save has closed it by the time the sibling starts.
			root := filepath.Join(t.TempDir(), "recover")
			check(t, prefix.Save(t.Context(), root))
			t.Parallel()
			exe, err := os.Executable()
			check(t, err)
			cmd := exec.CommandContext(t.Context(), exe, "-test.run=^TestNativeRollupCrash$")
			cmd.Env = append(os.Environ(), "NATIVE_ROLLUP_CRASH_ROOT="+root,
				"NATIVE_ROLLUP_CRASH_STEP="+strconv.Itoa(int(point.step)), "NATIVE_ROLLUP_CRASH_FENCE="+strconv.FormatInt(f.plan.Now, 10))
			output, err := cmd.CombinedOutput()
			var exit *exec.ExitError
			if !errors.As(err, &exit) || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("worker did not die at %s: %v\n%s", point.name, err, output)
			}
			owner, err := OpenReadOnly(t.Context(), root)
			check(t, err)
			s, err := owner.Snapshot()
			check(t, err)
			fence, cells := projectedRollups(t, s, f.plan.Names, f.plan.Group)
			check(t, s.Close())
			committed := point.step == rollupCheckpointCommitted
			if !committed && (fence != 0 || owner.meta.Rollups.Building.Cursor != start.Cursor || len(cells) != 0) {
				t.Fatal("uncommitted output appeared after reopening")
			}
			if committed && (fence != f.plan.Now || !maps.Equal(cells, want)) {
				t.Fatal("committed output did not survive reopen")
			}
			check(t, owner.Close())
			retry := runMaintenance(t, root, rollupOptions(f.plan.Now, 0)).Rollup
			// Peak worker overlap depends on scheduling. The retry must
			// finish the same work with a valid peak, regardless of overlap.
			wantRetry := *wantStats
			wantRetry.PeakWorkers = retry.PeakWorkers
			if !committed && (*retry != wantRetry || retry.PeakWorkers < 1 || retry.PeakWorkers > retry.WorkerLimit) ||
				committed && (!retry.Complete || retry.Batches != 0 || retry.Windows != 0) {
				t.Fatalf("retry differed from the completed prefix: got %+v want %+v", retry, wantStats)
			}
			fence, cells = projectedRollups(t, openSnapshot(t, root), f.plan.Names, f.plan.Group)
			if fence != f.plan.Now || !maps.Equal(cells, want) {
				t.Fatal("resumed output differs from uninterrupted checkpoint")
			}
		})
	}
}
