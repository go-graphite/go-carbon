package v2core

import (
	"bytes"
	"errors"
	"fmt"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2convert"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

var testMaintenance = MaintenanceOptions{MaxPartBytes: 1 << 20}

func commitReplayRows(t *testing.T, root string, rows ...v2part.Row) L0Stats {
	t.Helper()
	stats, err := Replay(t.Context(), root, replayRows(rows...))
	check(t, err)
	return stats
}

func partInventory(t *testing.T, snap *Snapshot) []PartInfo {
	t.Helper()
	parts, err := snap.Parts()
	check(t, err)
	return parts
}

func maintenanceView(t *testing.T, root string) (map[string][]byte, []PartInfo, L0Stats) {
	t.Helper()
	e, err := OpenReadOnly(t.Context(), root)
	check(t, err)
	defer func() { check(t, e.Close()) }()
	s, err := e.Snapshot()
	check(t, err)
	defer func() { check(t, s.Close()) }()
	stats, err := s.L0()
	check(t, err)
	return ownerRows(t, s), partInventory(t, s), stats
}

func runMaintenance(t *testing.T, root string, opts MaintenanceOptions) MaintenanceStats {
	t.Helper()
	e, err := OpenMaintenance(t.Context(), root)
	check(t, err)
	defer func() { check(t, e.Close()) }()
	stats, err := e.Maintain(t.Context(), opts)
	check(t, err)
	return stats
}

func TestNativeMaintainReplayDifferential(t *testing.T) {
	root := replayFixture(t)
	base, beforeParts, pending := maintenanceView(t, root)
	if pending != (L0Stats{}) || len(beforeParts) != 1 {
		t.Fatalf("G34 owner parts=%d l0=%+v", len(beforeParts), pending)
	}
	if stats := runMaintenance(t, root, testMaintenance); stats != (MaintenanceStats{}) {
		t.Fatalf("maintenance rewrote owner with no replay: %+v", stats)
	}
	from := firstData(t, base)
	// These occupy one exact slot across two turns of the ring. Include an
	// original sealed overlap, negative zero and distinct NaN payloads.
	removeZero := makeReplayRow(t, from, -10, 0x8000000000000000, 9, false)
	sealedOverlap := makeReplayRow(t, from, 0, 0x7ff8000000000011, 100, true)
	newer := makeReplayRow(t, from, 110, 0x7ff8000000000012, 1, false)
	tied := makeReplayRow(t, from, 110, 0x7ff8000000000013, 1, false)
	negativeZero := makeReplayRow(t, from, -20, 0x8000000000000000, 2, false)
	if !bytes.Equal(removeZero.Key, newer.Key) {
		t.Fatal("fixture must overlap")
	}
	commitReplayRows(t, root, sealedOverlap, removeZero)
	commitReplayRows(t, root, newer, negativeZero)
	commitReplayRows(t, root, tied)

	control := filepath.Join(t.TempDir(), "control")
	want, l0 := readReplay(t, root, control)
	if l0.Segments != 3 || !bytes.Equal(want[string(newer.Key)], newer.Value) ||
		!bytes.Equal(want[string(negativeZero.Key)], negativeZero.Value) ||
		!bytes.Equal(want[string(from.Key)], from.Value) {
		t.Fatal("unexpected G35 overlap winners")
	}
	stats := runMaintenance(t, root, testMaintenance)
	if stats.ScopesCompacted != 1 || stats.PartsReplaced != 1 || stats.SegmentsRetired != 3 ||
		stats.RemovedFiles != 4 || stats.DeferredFiles != 0 {
		t.Fatalf("unexpected maintenance result %+v", stats)
	}
	saved := filepath.Join(t.TempDir(), "compacted")
	got, pending := readReplay(t, root, saved)
	if !reflect.DeepEqual(got, want) || pending != (L0Stats{}) {
		t.Fatal("compaction changed logical keys or values")
	}
	for _, path := range []string{root, saved} {
		if stats := commitReplayRows(t, path, removeZero, sealedOverlap); stats != (L0Stats{}) {
			t.Fatalf("compacted batch retry changed pending inventory: %+v", stats)
		}
		if stats := runMaintenance(t, path, testMaintenance); stats != (MaintenanceStats{}) {
			t.Fatalf("maintenance retry had work: %+v", stats)
		}
	}
	// Compare future replay with the uncompacted G35 control. A newer
	// correction can replace a folded winner, and an equal rank cannot.
	correction := makeReplayRow(t, from, 110, 0xfff8000000000014, 1, true)
	correctionTie := makeReplayRow(t, from, 110, 0xfff8000000000015, 1, true)
	laterSealedOverlap := makeReplayRow(t, from, 0, 0x7ff8000000000016, 200, true)
	for _, path := range []string{root, saved, control} {
		commitReplayRows(t, path, correction, laterSealedOverlap)
		commitReplayRows(t, path, correctionTie)
	}
	wantLater, _ := readReplay(t, control, "")
	if !bytes.Equal(wantLater[string(correction.Key)], correction.Value) {
		t.Fatal("control did not select the later correction")
	}
	for _, path := range []string{root, saved} {
		got, _ := readReplay(t, path, "")
		if !reflect.DeepEqual(got, wantLater) {
			t.Fatal("replay ranking changed after compaction")
		}
		runMaintenance(t, path, testMaintenance)
		got, _ = readReplay(t, path, "")
		if !reflect.DeepEqual(got, wantLater) {
			t.Fatal("repeated compaction changed replay ranking")
		}
	}
}

func TestNativeMaintainScopedSegment(t *testing.T) {
	base := t.TempDir()
	now := time.Date(2025, 3, 1, 0, 0, 10, 0, time.UTC)
	checkpoint, plan := makeCheckpointAt(t, base, []string{"fixture.scope"}, now)
	export, dictionary, root := filepath.Join(base, "export"), filepath.Join(base, "dict"), filepath.Join(base, "owner")
	_, err := v2convert.ConvertWithKeyPolicy(t.Context(), checkpoint, export, dictionary, v2convert.SingletonLayout, v2convert.PackedKeys, plan, 1<<20)
	check(t, err)
	check(t, BootstrapWithKeyPolicy(t.Context(), root, export, dictionary, v2convert.PackedKeys))
	rows, parts, _ := maintenanceView(t, root)
	if len(parts) != 2 {
		t.Fatalf("expected two scopes, got %d", len(parts))
	}
	var batch []v2part.Row
	for key, value := range rows {
		k, err := v2part.Decode([]byte(key))
		check(t, err)
		if k.Archive == v2part.MetadataArchive {
			continue
		}
		p, _, _, err := sealrollup.ReadRecord(value)
		check(t, err)
		delta := int64(-10)
		if p.Time == k.Partition {
			delta = 10
		}
		batch = append(batch, makeReplayRow(t, v2part.Row{Key: []byte(key), Value: value}, delta, 0x7ff8000000000017, 9, true))
	}
	if len(batch) != 2 {
		t.Fatal("expected data in both scopes")
	}
	committed := commitReplayRows(t, root, batch...)
	want, _ := readReplay(t, root, "")
	opts := testMaintenance
	opts.Scope = &parts[0].Scope
	first := runMaintenance(t, root, opts)
	if first.ScopesCompacted != 1 || first.PartsReplaced != 1 || first.SegmentsRetired != 0 || first.RemovedFiles != 1 {
		t.Fatalf("first scope collected data from a second scope: %+v", first)
	}
	saved := filepath.Join(base, "saved")
	got, l0 := readReplay(t, root, saved)
	if !reflect.DeepEqual(got, want) || l0 != committed {
		t.Fatal("the shared L0 segment or logical rows changed after the first scope")
	}
	for _, path := range []string{root, saved} {
		if again := runMaintenance(t, path, opts); again != (MaintenanceStats{}) {
			t.Fatalf("the folded scope was replayed on reopen: %+v", again)
		}
		remaining := testMaintenance
		remaining.Scope = &parts[1].Scope
		if last := runMaintenance(t, path, remaining); last.ScopesCompacted != 1 || last.SegmentsRetired != 1 || last.RemovedFiles != 2 {
			t.Fatalf("shared segment was not reclaimed after its last scope: %+v", last)
		}
		got, _, l0 := maintenanceView(t, path)
		if !reflect.DeepEqual(got, want) || l0 != (L0Stats{}) {
			t.Fatal("both compacted scopes must reopen exactly")
		}
	}
}

func TestNativeMaintainPinsAndRetention(t *testing.T) {
	root := replayFixture(t)
	base, _, _ := maintenanceView(t, root)
	from := firstData(t, base)
	commitReplayRows(t, root, makeReplayRow(t, from, -10, 0x8000000000000000, 99, false))

	e, err := OpenMaintenance(t.Context(), root)
	check(t, err)
	defer func() { check(t, e.Close()) }()
	s, err := e.Snapshot()
	check(t, err)
	defer func() { check(t, s.Close()) }()
	oldFiles := maps.Clone(s.view.files)
	oldParts := partInventory(t, s)
	before := ownerRows(t, s)
	keep := 20 * time.Minute
	now := time.Date(2025, 3, 1, 0, 0, 0, 0, time.UTC)
	opts := maintenanceOptions{MaintenanceOptions: testMaintenance, now: func() time.Time { return now }}
	opts.RetainFor = keep

	stats, err := e.maintain(t.Context(), opts)
	check(t, err)
	if stats.PartsReplaced != 1 || stats.SegmentsRetired != 1 || stats.DeferredFiles != 2 || stats.RemovedFiles != 0 {
		t.Fatalf("replaced files must stay until release and deadline: %+v", stats)
	}
	if !reflect.DeepEqual(partInventory(t, s), oldParts) || !reflect.DeepEqual(ownerRows(t, s), before) {
		t.Fatal("pinned reader lost its part or data")
	}
	now = now.Add(keep)
	stats, err = e.maintain(t.Context(), opts)
	check(t, err)
	if stats.DeferredFiles != 2 || stats.RemovedFiles != 0 {
		t.Fatalf("expired grace must still honor a live pin: %+v", stats)
	}
	for name := range oldFiles {
		_, err := e.root.Lstat(name)
		check(t, err)
	}
	check(t, s.Close())
	now = now.Add(-time.Nanosecond)
	opts.RetainFor = 0 // cannot bring an already recorded deadline forward
	stats, err = e.maintain(t.Context(), opts)
	check(t, err)
	if stats.DeferredFiles != 2 || stats.RemovedFiles != 0 {
		t.Fatalf("released pins must still honor the recorded deadline: %+v", stats)
	}
	now = now.Add(time.Nanosecond)
	stats, err = e.maintain(t.Context(), opts)
	check(t, err)
	if stats.DeferredFiles != 0 || stats.RemovedFiles != 2 {
		t.Fatalf("unreferenced replacements should be reclaimed at deadline: %+v", stats)
	}
	for name := range oldFiles {
		if _, err := e.root.Lstat(name); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("retired file %s remains: %v", name, err)
		}
	}
	fresh, err := e.Snapshot()
	check(t, err)
	defer func() { check(t, fresh.Close()) }()
	if reflect.DeepEqual(partInventory(t, fresh), oldParts) || !reflect.DeepEqual(ownerRows(t, fresh), before) {
		t.Fatal("new snapshot did not pin the replacement with the same logical rows")
	}
}

// spec: Sealed replay maintenance with a 1-byte output quota publishes 0 replacement parts and keeps the old inventory.
func TestPerfNativeMaintainQuota(t *testing.T) {
	root := replayFixture(t)
	base, _, _ := maintenanceView(t, root)
	from := firstData(t, base)
	commitReplayRows(t, root, makeReplayRow(t, from, -10, 0x8000000000000000, 99, false))
	want, beforeParts, beforeL0 := maintenanceView(t, root)
	e, err := OpenMaintenance(t.Context(), root)
	check(t, err)
	stats, err := e.Maintain(t.Context(), MaintenanceOptions{MaxPartBytes: 1})
	if !errors.Is(err, v2part.ErrPartLimit) || stats != (MaintenanceStats{}) {
		t.Fatalf("quota refusal = %+v, %v", stats, err)
	}
	if _, err := e.root.Lstat(partStage); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("quota refusal left a stage: %v", err)
	}
	check(t, e.Close())
	got, afterParts, afterL0 := maintenanceView(t, root)
	if !reflect.DeepEqual(got, want) || !reflect.DeepEqual(afterParts, beforeParts) || afterL0 != beforeL0 {
		t.Fatal("quota refusal changed the active inventory")
	}
	runMaintenance(t, root, testMaintenance)
}

func TestNativeMaintainCrashRecovery(t *testing.T) {
	if root := os.Getenv("TEST_NATIVE_MAINTAIN_ROOT"); root != "" {
		step, err := strconv.Atoi(os.Getenv("TEST_NATIVE_MAINTAIN_STEP"))
		check(t, err)
		e, err := OpenMaintenance(t.Context(), root)
		check(t, err)
		_, err = e.maintain(t.Context(), maintenanceOptions{
			MaintenanceOptions: testMaintenance, now: time.Now,
			observe: func(s maintenanceStep) error {
				if s == maintenanceStep(step) {
					return syscall.Kill(os.Getpid(), syscall.SIGKILL)
				}
				return nil
			},
		})
		check(t, err)
		check(t, e.Close())
		t.Fatal("requested fault point not reached")
	}

	seed := replayFixture(t)
	base, _, _ := maintenanceView(t, seed)
	from := firstData(t, base)
	commitReplayRows(t, seed, makeReplayRow(t, from, -10, 0x8000000000000000, 99, false))
	for _, step := range []maintenanceStep{
		partWritten, partSynced, partLinked, retirementPrepared,
		inventoryCommitted, beforeRetiredUnlink, afterRetiredUnlink, beforeRetirementClear,
	} {
		t.Run(fmt.Sprint(step), func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "crash")
			want, oldStats := readReplay(t, seed, root)
			_, oldParts, _ := maintenanceView(t, root)
			cmd := exec.Command(os.Args[0], "-test.run=^TestNativeMaintainCrashRecovery$")
			cmd.Env = append(os.Environ(), "TEST_NATIVE_MAINTAIN_ROOT="+root, fmt.Sprintf("TEST_NATIVE_MAINTAIN_STEP=%d", step))
			out, err := cmd.CombinedOutput()
			var exited *exec.ExitError
			if !errors.As(err, &exited) || exited.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("wanted SIGKILL at step %d, got %v\n%s", step, err, out)
			}
			got, parts, l0 := maintenanceView(t, root)
			if !reflect.DeepEqual(got, want) || len(parts) != 1 {
				t.Fatal("reopen after kill changed the logical inventory")
			}
			if step < inventoryCommitted {
				if l0 != oldStats || !reflect.DeepEqual(parts, oldParts) {
					t.Fatal("replacement became visible before the commit")
				}
			} else if l0 != (L0Stats{}) || reflect.DeepEqual(parts, oldParts) {
				t.Fatal("reopen did not see the complete committed replacement")
			}
			stats := runMaintenance(t, root, testMaintenance)
			got, parts, l0 = maintenanceView(t, root)
			if stats.DeferredFiles != 0 || !reflect.DeepEqual(got, want) || l0 != (L0Stats{}) || len(parts) != 1 {
				t.Fatalf("retry failed to converge: %+v", stats)
			}
			files, err := filepath.Glob(filepath.Join(root, firstOwner, "parts", "*"))
			check(t, err)
			if !slices.Equal(files, []string{filepath.Join(root, parts[0].Name)}) {
				t.Fatalf("retry left old or unpublished parts: %v", files)
			}
			runs, err := os.ReadDir(filepath.Join(root, firstOwner, l0Directory))
			check(t, err)
			if len(runs) != 0 {
				t.Fatal("retry left retired segments")
			}
			if again := runMaintenance(t, root, testMaintenance); again != (MaintenanceStats{}) {
				t.Fatalf("maintenance repeated completed work: %+v", again)
			}
		})
	}
}

func TestNativeMaintainRetirementSurvivesReplay(t *testing.T) {
	root := replayFixture(t)
	base, _, _ := maintenanceView(t, root)
	from := firstData(t, base)
	folded := makeReplayRow(t, from, -10, 0x8000000000000000, 9, false)
	commitReplayRows(t, root, folded)
	opts := testMaintenance
	opts.RetainFor = time.Hour
	keep := runMaintenance(t, root, opts)
	if keep.RemovedFiles != 0 || keep.DeferredFiles != 2 {
		t.Fatalf("new retirement skipped grace: %+v", keep)
	}
	dir := filepath.Join(root, firstOwner, l0Directory)
	old, err := os.ReadDir(dir)
	check(t, err)
	if len(old) != 1 {
		t.Fatal("retained replay file missing")
	}
	next := makeReplayRow(t, from, -20, 0x7ff8000000000042, 10, true)
	if l0 := commitReplayRows(t, root, next); l0.Segments != 1 {
		t.Fatalf("new replay did not use the compacted catalog: %+v", l0)
	}
	_, err = os.Stat(filepath.Join(dir, old[0].Name()))
	check(t, err)
	if l0 := commitReplayRows(t, root, folded); l0.Segments != 1 {
		t.Fatalf("already compacted replay was admitted again: %+v", l0)
	}
	opts.RetainFor = 0
	keep = runMaintenance(t, root, opts)
	if keep.RemovedFiles != 2 || keep.DeferredFiles != 2 {
		t.Fatalf("retry shortened an existing recorded deadline: %+v", keep)
	}
}
