package v2core

import (
	"bytes"
	"errors"
	"fmt"
	"iter"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/partsformat"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2convert"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func replayRows(rows ...v2part.Row) iter.Seq2[v2part.Row, error] {
	return func(yield func(v2part.Row, error) bool) {
		for _, row := range rows {
			if !yield(row, nil) {
				return
			}
		}
	}
}

func readReplay(t *testing.T, root, save string) (map[string][]byte, L0Stats) {
	t.Helper()
	owner, err := OpenReadOnly(t.Context(), root)
	check(t, err)
	defer func() { check(t, owner.Close()) }()
	snap, err := owner.Snapshot()
	check(t, err)
	defer func() { check(t, snap.Close()) }()
	rows := ownerRows(t, snap)
	stats, err := snap.L0()
	check(t, err)
	if save != "" {
		check(t, snap.Save(t.Context(), save))
	}
	return rows, stats
}

func replayFixture(t *testing.T) string {
	t.Helper()
	f := convertExport(t, v2convert.DenseLayout, v2convert.PackedKeys, []string{"fixture.replay"})
	root := f.destination()
	check(t, BootstrapWithKeyPolicy(t.Context(), root, f.export, f.dictionary, v2convert.PackedKeys))
	return root
}

func firstData(t *testing.T, rows map[string][]byte) v2part.Row {
	t.Helper()
	var first v2part.Row
	var oldest int64 = math.MaxInt64
	for raw, value := range rows {
		key, err := partsformat.Decode([]byte(raw))
		check(t, err)
		if key.Archive == v2part.MetadataArchive {
			continue
		}
		p, _, _, err := sealrollup.ReadRecord(value)
		check(t, err)
		if p.Time < oldest {
			oldest, first = p.Time, v2part.Row{Key: []byte(raw), Value: value}
		}
	}
	if first.Key == nil {
		t.Fatal("fixture has no samples")
	}
	return first
}

func makeReplayRow(t *testing.T, from v2part.Row, seconds int64, bits, order uint64, correction bool) v2part.Row {
	t.Helper()
	k, err := partsformat.Decode(from.Key)
	check(t, err)
	p, _, _, err := sealrollup.ReadRecord(from.Value)
	check(t, err)
	p.Time += seconds
	p.Bits = bits
	k.BlockStart = (p.Time / 10) % 12 // makeCheckpoint retention
	encoded, err := partsformat.Encode(k)
	check(t, err)
	value := new([26]byte)
	sealrollup.PutRecord(value, p, order, correction)
	return v2part.Row{Key: encoded, Value: value[:]}
}

func TestNativeReplaySnapshotResume(t *testing.T) {
	root := replayFixture(t)
	base, stats := readReplay(t, root, "")
	if stats != (L0Stats{}) || len(base) != 3 {
		t.Fatalf("G34 baseline = %d rows, %+v", len(base), stats)
	}
	from := firstData(t, base)
	written := makeReplayRow(t, from, 0, 0x7ff8000000000abc, 99, true)
	a := makeReplayRow(t, from, -10, 0x8000000000000000, 8, false)
	b := makeReplayRow(t, from, -20, 0x7ff8000000000001, math.MaxUint64, false)
	future := makeReplayRow(t, from, 110, 0x7ff8000000000002, 1, false)
	corrected := makeReplayRow(t, from, 110, 0x7ff8000000000003, 5, true)
	tied := makeReplayRow(t, from, 110, 0x7ff8000000000004, 5, true)

	first, err := Replay(t.Context(), root, replayRows(a, written))
	check(t, err)
	if first.Segments != 1 || first.Rows != 2 || first.Bytes == 0 {
		t.Fatalf("first replay = %+v", first)
	}
	saved := filepath.Join(t.TempDir(), "saved")
	mid, midStats := readReplay(t, root, saved)
	base[string(a.Key)] = a.Value
	if midStats != first || !reflect.DeepEqual(mid, base) {
		t.Fatalf("sealed row lost or pending row missing after reopen")
	}
	copied, copiedStats := readReplay(t, saved, "")
	if copiedStats != first || !reflect.DeepEqual(copied, base) {
		t.Fatal("snapshot differs before resume")
	}

	if !bytes.Equal(a.Key, corrected.Key) {
		t.Fatal("fixture must collide in the same slot")
	}
	base[string(corrected.Key)] = corrected.Value
	base[string(b.Key)] = b.Value
	for _, path := range []string{root, saved} {
		for _, batch := range [][]v2part.Row{{b, future}, {corrected}, {tied}} {
			_, err := Replay(t.Context(), path, replayRows(batch...))
			check(t, err)
		}
		retried, err := Replay(t.Context(), path, replayRows(written, a))
		check(t, err)
		if retried.Segments != 4 || retried.Rows != 6 {
			t.Fatalf("already committed batch was replayed: %+v", retried)
		}
		got, stats := readReplay(t, path, "")
		if stats != retried || !reflect.DeepEqual(got, base) {
			t.Fatal("replayed rows differ from the expected exact keys and float bits")
		}
	}
}

func TestNativeReplayCommittedPartitions(t *testing.T) {
	for _, layout := range []string{v2convert.SingletonLayout, v2convert.DenseLayout} {
		t.Run(layout, func(t *testing.T) {
			base := t.TempDir()
			now := time.Date(2025, 3, 1, 0, 0, 10, 0, time.UTC)
			checkpoint, plan := makeCheckpointAt(t, base, []string{"fixture.replay"}, now)
			export, dict, root := filepath.Join(base, "export"), filepath.Join(base, "dict"), filepath.Join(base, "owner")
			_, err := v2convert.ConvertWithKeyPolicy(t.Context(), checkpoint, export, dict, layout, v2convert.PackedKeys, plan, 1<<20)
			check(t, err)
			check(t, BootstrapWithKeyPolicy(t.Context(), root, export, dict, v2convert.PackedKeys))
			want, _ := readReplay(t, root, "")
			var batch []v2part.Row
			for raw, value := range want {
				k, err := partsformat.Decode([]byte(raw))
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
				row := makeReplayRow(t, v2part.Row{Key: []byte(raw), Value: value}, delta, 0x7ff8000000000005, 8, false)
				batch = append(batch, row)
			}
			if len(batch) != 2 {
				t.Fatal("fixture must span two committed partitions")
			}
			foreign, err := partsformat.Decode(batch[0].Key)
			check(t, err)
			badTime, _, _, err := sealrollup.ReadRecord(batch[1].Value)
			check(t, err)
			foreign.BlockStart = (badTime.Time / 10) % 12
			badKey, err := partsformat.Encode(foreign)
			check(t, err)
			if _, err := Replay(t.Context(), root, replayRows(batch[0], v2part.Row{Key: badKey, Value: batch[1].Value})); err == nil {
				t.Fatal("accepted a sample in the wrong committed partition")
			}
			if actual, stats := readReplay(t, root, ""); stats.Segments != 0 || !reflect.DeepEqual(actual, want) {
				t.Fatal("a rejected batch changed the owner")
			}
			_, err = Replay(t.Context(), root, replayRows(batch...))
			check(t, err)
			for _, row := range batch {
				want[string(row.Key)] = row.Value
			}
			if actual, _ := readReplay(t, root, ""); !reflect.DeepEqual(actual, want) {
				t.Fatal("cross-partition replay differs from the baseline plus both rows")
			}
		})
	}
}

func TestNativeReplayCrashBoundaries(t *testing.T) {
	root := replayFixture(t)
	base, _ := readReplay(t, root, "")
	a := makeReplayRow(t, firstData(t, base), -10, 0x8000000000000000, 8, false)
	_, err := Replay(t.Context(), root, replayRows(a))
	check(t, err)
	for step := l0Written; step <= l0Committed; step++ {
		t.Run(fmt.Sprint(step), func(t *testing.T) {
			copyPath := filepath.Join(t.TempDir(), "copy")
			old, _ := readReplay(t, root, copyPath)
			child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestNativeReplayCrashChild$")
			child.Env = append(os.Environ(), "TEST_NATIVE_REPLAY_ROOT="+copyPath, fmt.Sprintf("TEST_NATIVE_REPLAY_STEP=%d", step))
			output, err := child.CombinedOutput()
			exit, ok := err.(*exec.ExitError)
			if !ok || exit.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Fatalf("child did not reach stage %d: %v\n%s", step, err, output)
			}
			b := makeReplayRow(t, firstData(t, old), -10, 0x7ff80000000000ff, 9, false)
			before, stats := readReplay(t, copyPath, "")
			wantBefore := 1
			if step == l0Committed {
				old[string(b.Key)] = b.Value
				wantBefore++
			}
			if stats.Segments != wantBefore || !reflect.DeepEqual(before, old) {
				t.Fatal("restart exposed an uncommitted segment or lost a committed one")
			}
			after, err := Replay(t.Context(), copyPath, replayRows(b))
			check(t, err)
			old[string(b.Key)] = b.Value
			got, _ := readReplay(t, copyPath, "")
			if after.Segments != 2 || !reflect.DeepEqual(got, old) {
				t.Fatal("retry after process death did not converge")
			}
			dir := filepath.Join(copyPath, firstOwner, l0Directory)
			entries, err := os.ReadDir(dir)
			check(t, err)
			if len(entries) != 2 {
				t.Fatalf("retry left %d L0 entries, want 2", len(entries))
			}
		})
	}
}

func TestNativeReplayCrashChild(t *testing.T) {
	root := os.Getenv("TEST_NATIVE_REPLAY_ROOT")
	if root == "" {
		return
	}
	step, err := strconv.Atoi(os.Getenv("TEST_NATIVE_REPLAY_STEP"))
	check(t, err)
	rows, _ := readReplay(t, root, "")
	row := makeReplayRow(t, firstData(t, rows), -10, 0x7ff80000000000ff, 9, false)
	_, err = replay(t.Context(), root, replayRows(row), nil, func(at l0Step) {
		if int(at) == step {
			check(t, syscall.Kill(os.Getpid(), syscall.SIGKILL))
		}
	})
	t.Fatalf("unexpected return from killed replay: %v", err)
}

var errReplayFS = errors.New("injected L0 filesystem error")

type failingL0FS struct {
	l0FS
	at string
}

type failingL0File struct {
	l0WriteFile
	at string
}

func (f failingL0FS) Create(name string) (l0WriteFile, error) {
	file, err := f.l0FS.Create(name)
	if err != nil {
		return nil, err
	}
	return failingL0File{file, f.at}, nil
}

func (f failingL0File) Write(p []byte) (int, error) {
	if f.at == "write" {
		n, err := f.l0WriteFile.Write(p[:len(p)/2])
		return n, errors.Join(err, errReplayFS)
	}
	return f.l0WriteFile.Write(p)
}

func (f failingL0File) Sync() error {
	if f.at == "file sync" {
		return errReplayFS
	}
	return f.l0WriteFile.Sync()
}

func (f failingL0FS) Rename(old, new string) error {
	if f.at == "rename" {
		return errReplayFS
	}
	return f.l0FS.Rename(old, new)
}

func (f failingL0FS) Open(name string) (*os.File, error) {
	if f.at == "directory sync" {
		return nil, errReplayFS
	}
	return f.l0FS.Open(name)
}

func TestNativeReplayFSFailures(t *testing.T) {
	root := replayFixture(t)
	base, _ := readReplay(t, root, "")
	row := makeReplayRow(t, firstData(t, base), -10, 0x7ff8000000000007, 8, false)
	for _, at := range []string{"write", "file sync", "rename", "directory sync"} {
		t.Run(at, func(t *testing.T) {
			_, err := replay(t.Context(), root, replayRows(row), func(fs l0FS) l0FS { return failingL0FS{fs, at} }, nil)
			if !errors.Is(err, errReplayFS) {
				t.Fatalf("expected filesystem error, got %v", err)
			}
			got, stats := readReplay(t, root, "")
			if stats.Segments != 0 || !reflect.DeepEqual(got, base) {
				t.Fatal("failed filesystem operation changed the opened owner")
			}
		})
	}
	_, err := Replay(t.Context(), root, replayRows(row))
	check(t, err)
	base[string(row.Key)] = row.Value
	if got, _ := readReplay(t, root, ""); !reflect.DeepEqual(got, base) {
		t.Fatal("retry after filesystem errors did not recover")
	}
}

func TestNativeReplayRefusesTornCommittedSegment(t *testing.T) {
	root := replayFixture(t)
	base, _ := readReplay(t, root, "")
	row := makeReplayRow(t, firstData(t, base), -10, 0x7ff8000000000009, 8, false)
	_, err := Replay(t.Context(), root, replayRows(row))
	check(t, err)
	dir := filepath.Join(root, firstOwner, l0Directory)
	entries, err := os.ReadDir(dir)
	check(t, err)
	if len(entries) != 1 {
		t.Fatalf("expected one segment, got %d", len(entries))
	}
	path := filepath.Join(dir, entries[0].Name())
	image, err := os.ReadFile(path)
	check(t, err)
	for _, damaged := range [][]byte{bytes.Clone(image[:len(image)/2]), bytes.Clone(image)} {
		damaged[len(damaged)-1] ^= 0x80
		check(t, os.WriteFile(path, damaged, 0600))
		owner, err := OpenReadOnly(t.Context(), root)
		if owner != nil {
			check(t, owner.Close())
		}
		if !errors.Is(err, errL0Corrupt) {
			t.Fatalf("did not reject damaged committed segment: %v", err)
		}
	}
	check(t, os.WriteFile(path, image, 0600))
	if _, stats := readReplay(t, root, ""); stats.Segments != 1 {
		t.Fatal("restored committed segment did not reopen")
	}
}

// spec: Replay refuses segment 129 or row 262145 without increasing its committed residency counters.
func TestPerfNativeReplayResidencyLimit(t *testing.T) {
	engine := &Engine{ownerView: &ownerView{packed: &packedCatalog{}}}
	limit := engine.l0RowLimit()
	if limit != 262144 {
		t.Fatalf("row limit = %d, want 262144", limit)
	}
	for _, before := range []L0Stats{{Segments: 128, Rows: 128, Bytes: 128}, {Segments: 2, Rows: 262144, Bytes: 128}} {
		stats := before
		if err := stats.add(l0Segment{Rows: 1, Bytes: 1}, limit); !errors.Is(err, errL0Limit) || stats != before {
			t.Fatalf("over limit: stats = %+v, err = %v, want %+v unchanged", stats, err, before)
		}
	}
}

func TestNativeReplayLimitIsAtomic(t *testing.T) {
	root := replayFixture(t)
	base, _ := readReplay(t, root, "")
	row := makeReplayRow(t, firstData(t, base), -10, 0, 8, false)
	tooMany := func(yield func(v2part.Row, error) bool) {
		for range maxL0Rows + 1 {
			if !yield(row, nil) {
				return
			}
		}
	}
	if _, err := Replay(t.Context(), root, tooMany); !errors.Is(err, errL0Limit) {
		t.Fatalf("expected the L0 limit, got %v", err)
	}
	if got, stats := readReplay(t, root, ""); stats.Segments != 0 || !reflect.DeepEqual(got, base) {
		t.Fatal("oversized replay exposed partial rows")
	}
}
