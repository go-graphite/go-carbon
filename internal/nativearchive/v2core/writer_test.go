package v2core

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"syscall"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/v2root"
)

func TestWriterResumesCommittedApplications(t *testing.T) {
	root := replayFixture(t)
	base, _ := readReplay(t, root, "")
	from := firstData(t, base)
	a := makeReplayRow(t, from, -10, 0x8000000000000000, 8, false)
	b := makeReplayRow(t, from, -20, 0x7ff80000000000ff, 9, false)
	offline := filepath.Join(t.TempDir(), "offline")
	readReplay(t, root, offline)
	_, err := Replay(t.Context(), offline, replayRows(a))
	check(t, err)
	wantStats, err := Replay(t.Context(), offline, replayRows(b))
	check(t, err)
	wantRows, _ := readReplay(t, offline, "")

	w, err := OpenWriter(t.Context(), root)
	check(t, err)
	_, err = w.Apply(t.Context(), replayRows(a))
	check(t, err)
	if got, err := w.Apply(t.Context(), replayRows(a)); err != nil || got.Segments != 1 {
		t.Fatalf("same-process retry: %+v, %v", got, err)
	}
	for name, open := range map[string]func() error{
		"writer": func() error {
			other, err := OpenWriter(t.Context(), root)
			if err == nil {
				check(t, other.Close())
			}
			return err
		},
		"import": func() error {
			lock, err := v2root.AcquireForImport(root)
			if err == nil {
				check(t, lock.Close())
			}
			return err
		},
		"reader": func() error {
			reader, err := OpenReadOnly(t.Context(), root)
			if err == nil {
				check(t, reader.Close())
			}
			return err
		},
	} {
		if err := open(); !errors.Is(err, syscall.EWOULDBLOCK) {
			t.Errorf("%s did not contend on the root lock: %v", name, err)
		}
	}
	check(t, w.Close())
	check(t, w.Close())
	if lock, err := v2root.AcquireForImport(root); err == nil {
		check(t, lock.Close())
		t.Fatal("offline import opened a bootstrapped archive")
	}
	if _, err := w.Apply(t.Context(), replayRows(b)); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("apply after close: %v", err)
	}

	w, err = OpenWriter(t.Context(), root)
	check(t, err)
	if got, err := w.Apply(t.Context(), replayRows(a)); err != nil || got.Segments != 1 {
		t.Fatalf("retry after restart: %+v, %v", got, err)
	}
	bad := v2part.Row{Key: []byte("bad")}
	if _, err := w.Apply(t.Context(), replayRows(b, bad)); err == nil {
		t.Fatal("invalid application accepted")
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := w.Apply(canceled, replayRows(b)); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled application: %v", err)
	}
	active, cancel := context.WithCancel(t.Context())
	defer cancel()
	if _, err := w.apply(active, replayRows(b), func(step l0Step) {
		if step == l0DirectorySynced {
			cancel()
		}
	}); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel after segment sync: %v", err)
	}
	files, err := os.ReadDir(filepath.Join(root, firstOwner, l0Directory))
	check(t, err)
	if len(files) != 1 {
		t.Fatalf("canceled application left %d files, want one committed run", len(files))
	}
	if got, err := w.Apply(t.Context(), replayRows(b)); err != nil || got != wantStats {
		t.Fatalf("resumed application: %+v, %v; want %+v", got, err, wantStats)
	}
	check(t, w.Close())
	rows, stats := readReplay(t, root, "")
	if !reflect.DeepEqual(rows, wantRows) || stats != wantStats {
		t.Fatal("writer rows differ bitwise from the offline replay")
	}
}

func TestWriterFailedStartReleasesResources(t *testing.T) {
	root := replayFixture(t)
	base, _ := readReplay(t, root, "")
	row := makeReplayRow(t, firstData(t, base), -10, 0, 8, false)
	_, err := Replay(t.Context(), root, replayRows(row))
	check(t, err)
	stage := filepath.Join(root, firstOwner, l0Directory, l0StageFile)
	check(t, os.WriteFile(stage, []byte("interrupted"), 0600))
	before := treeFingerprint(t, root)
	goroutines := runtime.NumGoroutine()
	injected := errors.New("injected startup failure")
	for step := writerLocked; step <= writerRecovering; step++ {
		w, err := openWriter(t.Context(), root, false, func(actual writerStartStep) error {
			if actual == step {
				return injected
			}
			return nil
		})
		if w != nil || !errors.Is(err, injected) {
			t.Fatalf("startup stage %d: owner=%v err=%v", step, w, err)
		}
		lock, err := v2root.Acquire(root)
		check(t, err)
		check(t, lock.Close())
		if !reflect.DeepEqual(treeFingerprint(t, root), before) {
			t.Fatalf("startup stage %d changed the root", step)
		}
	}
	// The importer and owner must also reject the wrong root contents after
	// acquiring the same lock. Refusal must not create any owner files.
	check(t, os.MkdirAll(filepath.Join(root, "prometheus", "imported"), 0700))
	if w, err := OpenWriter(t.Context(), root); w != nil || err == nil {
		t.Fatalf("opened an imported root: %v, %v", w, err)
	}
	check(t, os.Remove(filepath.Join(root, "prometheus", "imported")))
	check(t, os.Remove(filepath.Join(root, "prometheus")))

	// A referenced segment with damaged bytes is not an orphan to remove.
	dir := filepath.Dir(stage)
	entries, err := os.ReadDir(dir)
	check(t, err)
	for _, entry := range entries {
		if entry.Name() == l0StageFile {
			continue
		}
		file := filepath.Join(dir, entry.Name())
		good, err := os.ReadFile(file)
		check(t, err)
		check(t, os.WriteFile(file, []byte("bad data"), 0600))
		if w, err := OpenWriter(t.Context(), root); w != nil || err == nil {
			t.Fatalf("opened a corrupt root: %v, %v", w, err)
		}
		check(t, os.WriteFile(file, good, 0600))
	}

	before = treeFingerprint(t, root)
	w, err := OpenWriter(t.Context(), root)
	check(t, err)
	check(t, w.Close())
	delete(before, stage)
	delete(before, dir) // Recovery removes the stage and changes only its parent directory's mtime.
	after := treeFingerprint(t, root)
	delete(after, dir)
	if !reflect.DeepEqual(after, before) {
		t.Fatalf("recovery changed a committed file: %v", after)
	}

	if after := runtime.NumGoroutine(); after > goroutines {
		t.Fatalf("goroutines after failed starts and close: %d, before %d", after, goroutines)
	}
}

func TestWriterRequiresReopenAfterCommitError(t *testing.T) {
	root := replayFixture(t)
	base, _ := readReplay(t, root, "")
	row := makeReplayRow(t, firstData(t, base), -10, 0, 8, false)
	w, err := OpenWriter(t.Context(), root)
	check(t, err)
	var competing *pebble.DB
	_, err = w.apply(t.Context(), replayRows(row), func(step l0Step) {
		if step == l0DirectorySynced {
			competing, err = pebble.Open(filepath.Join(root, firstOwner), &pebble.Options{ErrorIfNotExists: true})
			check(t, err)
		}
	})
	if !errors.Is(err, errReplayReopen) {
		t.Fatalf("commit error: %v", err)
	}
	check(t, competing.Close())
	if _, err := w.Apply(t.Context(), replayRows(row)); !errors.Is(err, errReplayReopen) {
		t.Fatalf("retry on stale writer: %v", err)
	}
	if err := w.Close(); !errors.Is(err, errReplayReopen) {
		t.Fatalf("close after commit error: %v", err)
	}
	w, err = OpenWriter(t.Context(), root)
	check(t, err)
	got, err := w.Apply(t.Context(), replayRows(row))
	check(t, err)
	if got.Segments != 1 {
		t.Fatalf("reopened retry = %+v", got)
	}
	check(t, w.Close())
}

func TestWriterCrashRecovery(t *testing.T) {
	root := replayFixture(t)
	base, _ := readReplay(t, root, "")
	row := makeReplayRow(t, firstData(t, base), -10, 0x7ff80000000000ff, 9, false)
	want := make(map[string][]byte, len(base)+1)
	for key, value := range base {
		want[key] = value
	}
	want[string(row.Key)] = row.Value
	stages := map[string]int{
		"lock": -int(writerLocked), "hydrate": -int(writerHydrated), "recover": -int(writerRecovering),
		"write": int(l0Written), "sync": int(l0Synced), "rename": int(l0Renamed),
		"sync-directory": int(l0DirectorySynced), "catalog-open": int(l0CatalogPrepared),
		"catalog-commit": int(l0Committed),
	}
	for name, stage := range stages {
		t.Run(name, func(t *testing.T) {
			copyPath := filepath.Join(t.TempDir(), "owner")
			readReplay(t, root, copyPath)
			if stage < 0 {
				dir := filepath.Join(copyPath, firstOwner, l0Directory)
				check(t, os.Mkdir(dir, 0700))
				check(t, os.WriteFile(filepath.Join(dir, l0StageFile), []byte("interrupted"), 0600))
			}
			child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestWriterCrashChild$")
			child.Env = append(os.Environ(), "TEST_NATIVE_WRITER_ROOT="+copyPath,
				fmt.Sprintf("TEST_NATIVE_WRITER_STAGE=%d", stage))
			output, err := child.CombinedOutput()
			exit := &exec.ExitError{}
			ok := errors.As(err, &exit)
			if !ok || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("child did not reach %s: %v\n%s", name, err, output)
			}
			w, err := OpenWriter(t.Context(), copyPath)
			check(t, err)
			if _, err := os.Stat(filepath.Join(copyPath, firstOwner, l0Directory, l0StageFile)); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("orphaned stage survived restart: %v", err)
			}
			committed := 0
			before := base
			if stage == int(l0Committed) {
				committed, before = 1, want
			}
			if got := w.state.stats.Segments; got != committed {
				t.Fatalf("hydrated %d segments, want %d", got, committed)
			}
			files, err := os.ReadDir(filepath.Join(copyPath, firstOwner, l0Directory))
			check(t, err)
			if len(files) != committed {
				t.Fatalf("recovery left %d files, want %d", len(files), committed)
			}
			check(t, w.Close())
			if rows, stats := readReplay(t, copyPath, ""); !reflect.DeepEqual(rows, before) || stats.Segments != committed {
				t.Fatal("crash exposed an uncommitted row or lost a committed one")
			}
			w, err = OpenWriter(t.Context(), copyPath)
			check(t, err)
			got, err := w.Apply(t.Context(), replayRows(row))
			check(t, err)
			if got.Segments != 1 {
				t.Fatalf("restart retry created %d segments", got.Segments)
			}
			check(t, w.Close())
			if rows, _ := readReplay(t, copyPath, ""); !reflect.DeepEqual(rows, want) {
				t.Fatal("restart retry changed row bytes")
			}
		})
	}
}

func TestWriterCrashChild(t *testing.T) {
	root := os.Getenv("TEST_NATIVE_WRITER_ROOT")
	if root == "" {
		return
	}
	stage, err := strconv.Atoi(os.Getenv("TEST_NATIVE_WRITER_STAGE"))
	check(t, err)
	kill := func() { check(t, syscall.Kill(os.Getpid(), syscall.SIGKILL)) }
	if stage < 0 {
		_, err = openWriter(t.Context(), root, false, func(step writerStartStep) error {
			if int(step) == -stage {
				kill()
			}
			return nil
		})
	} else {
		rows, _ := readReplay(t, root, "")
		row := makeReplayRow(t, firstData(t, rows), -10, 0x7ff80000000000ff, 9, false)
		var w *Writer
		w, err = OpenWriter(t.Context(), root)
		check(t, err)
		_, err = w.apply(t.Context(), replayRows(row), func(step l0Step) {
			if int(step) == stage {
				kill()
			}
		})
	}
	t.Fatalf("unexpected return from killed writer: %v", err)
}
