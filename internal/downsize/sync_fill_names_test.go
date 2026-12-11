package downsize

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"
)

func TestSyncExplicitFillPlan(t *testing.T) {
	dir := t.TempDir()
	state := filepath.Join(dir, "new-state")
	ring := filepath.Join(dir, "ring.json")
	const target = "http://127.0.0.1:4242"
	if err := os.WriteFile(ring, []byte(`{"hash":"jump_fnv1a","replicas":1,"nodes":[{"id":"a","node":"a","endpoint":"`+target+`"}]}`), 0600); err != nil {
		t.Fatal(err)
	}
	names := filepath.Join(dir, "names.tsv")
	args := []string{
		"--to", target, "--source", "http://127.0.0.1:4243,http://127.0.0.1:4244",
		"--state", state, "--ring", ring, "--jwt-secret", filepath.Join(dir, "missing-key"),
		"--window", "cutover:100:200", "--no-full-history", "--fill-names", names, "--plan-only",
	}
	for _, invalid := range []string{"", "2\ta\n", "0\ta\n0\ta\n", "0\tb\n0\ta\n", "1\ta\n0\tb\n"} {
		if err := os.WriteFile(names, []byte(invalid), 0600); err != nil {
			t.Fatal(err)
		}
		if err := SyncMain(context.Background(), args); err == nil {
			t.Fatalf("plan accepted %q", invalid)
		}
	}
	if err := os.WriteFile(names, []byte("0\ta\n1\ta\n1\tb\n"), 0600); err != nil {
		t.Fatal(err)
	}
	events, err := captureCopyEvents(t, func() error {
		return SyncMain(context.Background(), args)
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(events) != 1 || events[0]["event"] != "sync_fill_plan" {
		t.Fatalf("expected one sync_fill_plan event, got %v", events)
	}
	wantWindows := []any{map[string]any{"name": "cutover", "from": float64(100), "until": float64(200)}}
	if got := events[0]["windows"]; !reflect.DeepEqual(got, wantWindows) {
		t.Fatalf("plan windows = %v, want %v", got, wantWindows)
	}
	if _, err := os.Stat(state); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("plan touched state: %v", err)
	}
}

type explicitFillBackend struct {
	*fakeSync
	interrupted bool
}

func (b *explicitFillBackend) List(context.Context, string, string, string, int) ([]string, error) {
	return nil, errors.New("explicit fill must bypass catalog discovery")
}

func (b *explicitFillBackend) CopyWindow(ctx context.Context, source, target string, names []string, journal string, windows syncRanges) (syncCopyResult, error) {
	if b.interrupted && source == syncD2 {
		return syncCopyResult{}, context.Canceled
	}
	return b.fakeSync.CopyWindow(ctx, source, target, names, journal, windows)
}

func TestSyncExplicitFillDonorPairsAndResume(t *testing.T) {
	dir := t.TempDir()
	ring, owner := ownedTestRing(t, dir)
	var names []string
	for i := 0; len(names) < 3; i++ {
		if name := fmt.Sprintf("metric.%04d", i); owner(name) {
			names = append(names, name)
		}
	}
	state := filepath.Join(dir, "state")
	manifest := filepath.Join(dir, "names.tsv")
	roster := fmt.Sprintf("0\t%s\n1\t%s\n", names[0], names[1])
	if err := os.WriteFile(manifest, []byte(roster), 0600); err != nil {
		t.Fatal(err)
	}
	c, err := parseSyncCommand([]string{
		"--to", syncT, "--source", syncD1 + "," + syncD2, "--state", state, "--ring", ring,
		"--window", "cutover:100:200", "--no-full-history", "--fill-names", manifest,
		"--jwt-secret", filepath.Join(dir, "test-key"),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.loadFillSelection(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := c.saveConfig(); err != nil {
		t.Fatal(err)
	}
	b := &explicitFillBackend{fakeSync: newFakeSync(), interrupted: true}
	for _, source := range []string{syncD1, syncD2} {
		for i, name := range names {
			b.store(source).archives[name] = []syncArchive{{Step: 10, Points: 100}}
			b.store(source).points[name] = map[int64]map[int64]float64{10: {90: 4, 100: float64(i + 1), 200: 5}}
		}
	}
	b.store(syncT).points[names[0]] = map[int64]map[int64]float64{10: {100: 42}}
	b.store(syncT).archives[names[0]] = b.store(syncD1).archives[names[0]]
	if err := runSync(context.Background(), c.sync, b); !errors.Is(err, context.Canceled) {
		t.Fatalf("want interruption: %v", err)
	}
	if err := os.Remove(manifest); err != nil {
		t.Fatal(err)
	}
	c, err = parseSyncCommand([]string{"--resume", state})
	if err != nil {
		t.Fatal(err)
	}
	if err := c.loadFillSelection(context.Background()); err != nil {
		t.Fatal(err)
	}
	b.interrupted = false
	if err := runSync(context.Background(), c.sync, b); err != nil {
		t.Fatal(err)
	}
	want := []string{syncD1 + " " + names[0], syncD2 + " " + names[1]}
	if !slices.Equal(b.copies, want) {
		t.Fatalf("copied %v, want %v", b.copies, want)
	}
	dst := b.store(syncT).points
	if dst[names[0]][10][100] != 42 || dst[names[1]][10][100] != 2 || len(dst[names[1]][10]) != 1 || dst[names[2]] != nil {
		t.Fatalf("unexpected target window contents: %v", dst)
	}
	if err := os.WriteFile(c.fillNames, []byte(fmt.Sprintf("1\t%s\n", names[2])), 0600); err != nil {
		t.Fatal(err)
	}
	if err := c.loadFillSelection(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := runSync(context.Background(), c.sync, b); err == nil {
		t.Fatal("resumed with a changed donor/name roster")
	}
}
