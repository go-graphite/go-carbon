package v2core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2convert"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/v2root"
	"golang.org/x/sys/unix"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type fixture struct {
	export, dictionary string
	receipt            v2convert.Receipt
}

func makeExport(t *testing.T, layout string) fixture {
	t.Helper()
	return convertExport(t, layout, "", []string{"fixture.archive"})
}

func convertExport(t *testing.T, layout, policy string, names []string) fixture {
	t.Helper()
	base := t.TempDir()
	checkpoint, plan := makeCheckpoint(t, base, names)
	f := fixture{export: filepath.Join(base, "export"), dictionary: filepath.Join(base, "dict")}
	var err error
	f.receipt, err = v2convert.ConvertWithKeyPolicy(t.Context(), checkpoint, f.export, f.dictionary, layout, policy, plan, 1<<20)
	check(t, err)
	return f
}

func makeCheckpoint(t *testing.T, base string, names []string) (string, v2convert.Plan) {
	t.Helper()
	return makeCheckpointAt(t, base, names, time.Unix(1_740_000_060, 0))
}

func makeCheckpointAt(t *testing.T, base string, names []string, now time.Time) (string, v2convert.Plan) {
	t.Helper()
	checkpoint := filepath.Join(base, "checkpoint")
	store, err := chunkstore.Open(filepath.Join(base, "writer"), chunkstore.Options{
		ExactBlocks: true, Now: func() time.Time { return now },
	})
	check(t, err)
	ret := chunkstore.Retention{Step: 10, Count: 12}
	for i, name := range names {
		method := chunkstore.First
		if i%2 != 0 {
			method = chunkstore.Last
		}
		meta := chunkstore.MetricConfig{
			Name: name, Retentions: []chunkstore.Retention{ret},
			AggregationMethod: method, XFilesFactor: 0.5,
		}
		p := chunkstore.Snapshot{
			Metadata: chunkstore.Metadata{MetricConfig: meta},
			Archives: []chunkstore.Archive{{Retention: ret, Points: []chunkstore.Point{
				{Timestamp: now.Unix() - 20, Value: math.Float64frombits(0x8000000000000000)},
				{Timestamp: now.Unix() - 10, Value: math.Float64frombits(0x7ff80000000000a1)},
			}}},
		}
		_, err = store.CreateFromSnapshot(t.Context(), p)
		check(t, err)
	}
	check(t, store.Flush())
	check(t, store.Checkpoint(checkpoint))
	check(t, store.Close())
	return checkpoint, checkpointPlan(t, checkpoint, names, now.Unix())
}

func checkpointPlan(t *testing.T, checkpoint string, names []string, now int64) v2convert.Plan {
	t.Helper()
	entries, err := os.ReadDir(checkpoint)
	check(t, err)
	plan := v2convert.Plan{
		Version: 1, Group: "example/archive", Part: v2part.PartID{1}, Incarnation: v2part.PartID{2},
		Stream: "fixture", Order: 7, Now: now, Names: names,
	}
	for _, entry := range entries {
		b, err := os.ReadFile(filepath.Join(checkpoint, entry.Name()))
		check(t, err)
		plan.Files = append(plan.Files, v2convert.File{
			Name: entry.Name(), SHA256: fmt.Sprintf("%x", sha256.Sum256(b)), Bytes: uint64(len(b)),
		})
	}
	return plan
}

func (f fixture) destination() string {
	return filepath.Join(filepath.Dir(f.export), "native")
}

func copyRow(row v2part.Row) v2part.Row {
	return v2part.Row{Key: bytes.Clone(row.Key), Value: bytes.Clone(row.Value)}
}

func checkSnapshot(t *testing.T, f fixture, s *Snapshot) {
	t.Helper()
	parts, err := s.Parts()
	check(t, err)
	if len(parts)*2 != len(f.receipt.Files) {
		t.Fatalf("snapshot lists %d parts for %d receipt files", len(parts), len(f.receipt.Files))
	}
	root, err := os.OpenRoot(f.export)
	check(t, err)
	defer root.Close()
	var records uint64
	for _, file := range f.receipt.Files {
		if !strings.HasSuffix(file.Name, ".sst") {
			continue
		}
		raw, err := root.ReadFile(file.Name + ".descriptor")
		check(t, err)
		d, err := v2part.ParseDescriptor(raw)
		check(t, err)
		descriptor, err := d.Digest()
		check(t, err)
		info, ok, err := s.Lookup(d.Scope)
		check(t, err)
		if !ok || info.Bytes != file.Bytes || hex.EncodeToString(info.SHA256[:]) != file.SHA256 ||
			info.Source != d.Source || info.Records != d.Coverage.Records || info.Encoding != d.Encoding ||
			info.Descriptor != descriptor {
			t.Fatalf("snapshot differs from converter receipt: %+v", info)
		}
		var expected, actual []v2part.Row
		add := func(row v2part.Row) error {
			expected = append(expected, copyRow(row))
			return nil
		}
		if d.Encoding == v2part.DenseEncoding {
			_, err = v2part.ScanDense(t.Context(), root, file.Name, d, v2part.ReadPortable, add)
		} else {
			_, err = v2part.Scan(t.Context(), root, file.Name, d, add)
		}
		check(t, err)
		check(t, s.Scan(t.Context(), d.Scope, func(row v2part.Row) error {
			actual = append(actual, copyRow(row))
			return nil
		}))
		if !reflect.DeepEqual(expected, actual) {
			t.Fatal("snapshot logical rows differ from portable export")
		}
		records += uint64(len(actual))
	}
	if records != f.receipt.Records {
		t.Fatalf("snapshot rows %d, receipt rows %d", records, f.receipt.Records)
	}
	for _, id := range f.receipt.Dictionary {
		name, found, err := s.LookupName(f.receipt.Group, id.VShard, id.ID)
		check(t, err)
		if !found || name != id.Name {
			t.Fatalf("dictionary lookup differs for %+v", id)
		}
	}
}

// A pinned handle must serve the old inode after a replacement at its path,
// even when the owner is closing. Saving it also reads through the pin.
func TestSnapshotPinsRowsAcrossCloseAndSave(t *testing.T) {
	f := makeExport(t, v2convert.DenseLayout)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dest := f.destination()
	check(t, Bootstrap(ctx, dest, f.export, f.dictionary))
	e, err := OpenReadOnly(ctx, dest)
	check(t, err)
	defer e.Close()
	s, err := e.Snapshot()
	check(t, err)
	defer s.Close()
	second, err := e.Snapshot()
	check(t, err)
	defer second.Close()
	files, err := s.Parts()
	check(t, err)
	for _, p := range files {
		path := filepath.Join(dest, p.Name)
		check(t, os.Remove(path))
		check(t, os.WriteFile(path, []byte("replacement"), 0600))
	}
	done := make(chan error, 1)
	go func() { done <- e.Close() }()
	for {
		e.mu.Lock()
		closing := e.closing
		e.mu.Unlock()
		if closing {
			break
		}
		check(t, ctx.Err())
		runtime.Gosched()
	}
	if _, err := e.Snapshot(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("closing owner admitted new readers: %v", err)
	}
	select {
	case err := <-done:
		t.Fatalf("owner closed with live snapshots: %v", err)
	default:
	}
	checkSnapshot(t, f, s)
	check(t, s.Close())
	select {
	case err := <-done:
		t.Fatalf("owner closed while the second snapshot was pinned: %v", err)
	default:
	}
	saved := filepath.Join(filepath.Dir(dest), "snapshot")
	check(t, second.Save(ctx, saved))
	check(t, second.Close())
	select {
	case err := <-done:
		check(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if _, err := second.Parts(); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("released snapshot remained live: %v", err)
	}
	e2, err := OpenReadOnly(ctx, saved)
	check(t, err)
	defer e2.Close()
	s2, err := e2.Snapshot()
	check(t, err)
	defer s2.Close()
	checkSnapshot(t, f, s2)
	if e, err := OpenReadOnly(ctx, dest); !errors.Is(err, v2part.ErrDigestMismatch) {
		if e != nil {
			e.Close()
		}
		t.Fatalf("reopened owner admitted replacement bytes: %v", err)
	}
	for _, p := range files {
		path := filepath.Join(dest, p.Name)
		check(t, os.Remove(path))
		check(t, os.Mkdir(path, 0700))
	}
	if e, err := OpenReadOnly(ctx, dest); err == nil {
		e.Close()
		t.Fatal("reopened owner admitted a non-regular SST")
	}
}

func TestBootstrapExclusiveOwner(t *testing.T) {
	f := makeExport(t, v2convert.SingletonLayout)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	dest := f.destination()
	taken, resume := make(chan struct{}), make(chan struct{})
	done := make(chan error, 1)
	writerFinished := false
	defer func() {
		cancel()
		if !writerFinished {
			select {
			case <-done:
			case <-time.After(time.Second):
				t.Error("bootstrap worker did not exit after cancellation")
			}
		}
	}()
	go func() {
		done <- bootstrap(ctx, dest, f.export, f.dictionary, func(step publishStep) {
			if step == catalogWritten {
				close(taken)
				select {
				case <-resume:
				case <-ctx.Done():
				}
			}
		})
	}()
	select {
	case <-taken:
	case err := <-done:
		writerFinished = true
		t.Fatalf("first writer exited early: %v", err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := Bootstrap(ctx, dest, f.export, f.dictionary); !errors.Is(err, unix.EWOULDBLOCK) {
		t.Fatalf("second writer should fail while the root is locked: %v", err)
	}
	close(resume)
	select {
	case err := <-done:
		writerFinished = true
		check(t, err)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	if err := Bootstrap(ctx, dest, f.export, f.dictionary); err == nil {
		t.Fatal("second bootstrap replaced a committed owner")
	}
	e, err := OpenReadOnly(ctx, dest)
	check(t, err)
	defer e.Close()
	if lock, err := v2root.Acquire(dest); !errors.Is(err, unix.EWOULDBLOCK) {
		if lock != nil {
			lock.Close()
		}
		t.Fatalf("active offline reader lost its root lock: %v", err)
	}
	s, err := e.Snapshot()
	check(t, err)
	defer s.Close()
	checkSnapshot(t, f, s)
}

func TestBootstrapCrash(t *testing.T) {
	if value := os.Getenv("TEST_NATIVE_PUBLISH_STEP"); value != "" {
		step, err := strconv.Atoi(value)
		check(t, err)
		err = bootstrapWithKeyPolicy(t.Context(), os.Getenv("TEST_NATIVE_ROOT"), os.Getenv("TEST_NATIVE_EXPORT"), os.Getenv("TEST_NATIVE_DICT"), os.Getenv("TEST_NATIVE_POLICY"), func(reached publishStep) {
			if reached == publishStep(step) {
				check(t, unix.Kill(os.Getpid(), unix.SIGKILL))
				select {}
			}
		})
		t.Fatalf("publish step %d did not interrupt bootstrap: %v", step, err)
	}

	for _, policy := range []string{"", v2convert.PackedKeys} {
		f := convertExport(t, v2convert.DenseLayout, policy, []string{"fixture.archive"})
		for step := catalogWritten; step <= ownerSynced; step++ {
			t.Run(fmt.Sprintf("%s/step-%d", policy, step), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
				defer cancel()
				dest := filepath.Join(t.TempDir(), "owner")
				cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestBootstrapCrash$")
				cmd.Env = append(os.Environ(),
					fmt.Sprintf("TEST_NATIVE_PUBLISH_STEP=%d", step),
					"TEST_NATIVE_ROOT="+dest, "TEST_NATIVE_EXPORT="+f.export,
					"TEST_NATIVE_DICT="+f.dictionary, "TEST_NATIVE_POLICY="+policy,
				)
				out, err := cmd.CombinedOutput()
				var exit *exec.ExitError
				if !errors.As(err, &exit) || exit.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL ||
					ctx.Err() != nil {
					t.Fatalf("bootstrap crash step %d: %v\n%s", step, err, out)
				}
				e, err := OpenReadOnly(ctx, dest)
				if step < catalogRenamed {
					if e != nil {
						e.Close()
					}
					if !errors.Is(err, ErrNoCatalog) {
						t.Fatalf("unpublished catalog exposed after crash: %v", err)
					}
					check(t, BootstrapWithKeyPolicy(ctx, dest, f.export, f.dictionary, policy))
					e, err = OpenReadOnly(ctx, dest)
				}
				check(t, err)
				defer e.Close()
				s, err := e.Snapshot()
				check(t, err)
				defer s.Close()
				if policy == "" {
					checkSnapshot(t, f, s)
					return
				}
				entry := f.receipt.Dictionary[0]
				id, ok, err := s.PackedID(f.receipt.Group, entry.Name)
				check(t, err)
				if !ok || id != packID(entry.VShard, entry.ID) {
					t.Fatalf("committed packed ID after step %d = %d, %t", step, id, ok)
				}
				p, ok, err := s.LookupApplicationPolicy(id)
				check(t, err)
				if !ok || p.Name != entry.Name || string(p.definition) != entry.Policy {
					t.Fatalf("committed application policy after step %d differs", step)
				}
			})
		}
	}
}

func writeLegacyOwner(t *testing.T, dest string, f fixture) (string, int64, v2part.Scope) {
	t.Helper()
	// Predecessor on-disk fixture. Its Pebble bindings contain the canonical
	// descriptor, and a local-directory hint can refer to the pre-copy path.
	dir := filepath.Join(dest, "owner-000")
	parts := filepath.Join(dir, "parts")
	check(t, os.MkdirAll(parts, 0700))
	db, err := pebble.Open(dir, &pebble.Options{MemTableSize: 1 << 20})
	check(t, err)
	batch := db.NewBatch()
	var scope v2part.Scope
	var key []byte
	for _, f1 := range f.receipt.Files {
		if !strings.HasSuffix(f1.Name, ".sst") {
			continue
		}
		b, err := os.ReadFile(filepath.Join(f.export, f1.Name))
		check(t, err)
		raw, err := os.ReadFile(filepath.Join(f.export, f1.Name+".descriptor"))
		check(t, err)
		d, err := v2part.ParseDescriptor(raw)
		check(t, err)
		scope = d.Scope
		target := filepath.Join(parts, fmt.Sprintf("%x.sst", d.SHA256))
		check(t, os.WriteFile(target, b, 0600))
		check(t, os.WriteFile(target+".descriptor", []byte("torn predecessor sidecar"), 0600))
		key = append([]byte{255, 'V', '2', 'P', 0}, d.SHA256[:]...)
		check(t, batch.Set(key, raw, nil))
	}
	// The relative catalog binding supersedes this historical path value.
	check(t, batch.Set([]byte{255, 'V', '2', 'D', 0}, []byte("/example/previous/owner"), nil))
	check(t, batch.Commit(pebble.Sync))
	check(t, batch.Close())
	// A later batch removes the binding. Record the WAL size before Close
	// can append its end-of-log marker so the test can tear the newer batch.
	check(t, db.Delete(key, pebble.Sync))
	wals, err := filepath.Glob(filepath.Join(dir, "*.log"))
	check(t, err)
	if len(wals) != 1 {
		t.Fatalf("expected one legacy WAL, got %v", wals)
	}
	info, err := os.Stat(wals[0])
	check(t, err)
	check(t, db.Close())
	check(t, os.WriteFile(filepath.Join(parts, "uncommitted.sst"), []byte("orphan"), 0600))
	return wals[0], info.Size(), scope
}

func TestOpenLegacyOwnerWithTornCatalogTail(t *testing.T) {
	f := makeExport(t, v2convert.SingletonLayout)
	f.receipt.Dictionary = nil
	dest := f.destination()
	wal, end, scope := writeLegacyOwner(t, dest, f)
	// First show the complete successor batch removes the only binding.
	if e, err := OpenReadOnly(t.Context(), dest); !errors.Is(err, ErrNoCatalog) {
		if e != nil {
			e.Close()
		}
		t.Fatalf("complete legacy batch should remove the binding: %v", err)
	}
	// Cut the last byte of the successor record. The original, synced
	// binding remains the complete committed state after read-only replay.
	check(t, os.Truncate(wal, end-1))
	before := treeFingerprint(t, dest)
	e, err := OpenReadOnly(t.Context(), dest)
	check(t, err)
	s, err := e.Snapshot()
	check(t, err)
	defer e.Close()
	defer s.Close()
	checkSnapshot(t, f, s)
	_, found, err := s.Lookup(scope)
	check(t, err)
	if !found {
		t.Fatal("legacy binding lost after the torn WAL")
	}
	check(t, s.Close())
	check(t, e.Close())
	after := treeFingerprint(t, dest)
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("read-only open changed the legacy root: before %v after %v", before, after)
	}
}

func treeFingerprint(t *testing.T, root string) map[string]string {
	t.Helper()
	out := make(map[string]string)
	check(t, filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		b := []byte(nil)
		if !info.IsDir() {
			b, err = os.ReadFile(path)
			if err != nil {
				return err
			}
		}
		out[path] = fmt.Sprintf("%s %d %x", info.Mode(), info.ModTime().UnixNano(), sha256.Sum256(b))
		return nil
	}))
	return out
}

func TestBootstrapRejectsMismatchedReceiptAndDictionary(t *testing.T) {
	f := makeExport(t, v2convert.DenseLayout)
	ctx := t.Context()
	dest := f.destination()
	if err := Bootstrap(ctx, dest, f.export, ""); err == nil {
		t.Fatal("bootstrap accepted a missing dictionary")
	}
	f.receipt.Dictionary[0].ID++
	p := filepath.Join(f.export, "receipt.json")
	b, err := json.Marshal(f.receipt)
	check(t, err)
	check(t, os.WriteFile(p, b, 0600))
	if err := Bootstrap(ctx, dest, f.export, f.dictionary); err == nil {
		t.Fatal("bootstrap accepted a mismatched dictionary")
	}
	f.receipt.Dictionary[0].ID--
	f.receipt.Records++
	b, err = json.Marshal(f.receipt)
	check(t, err)
	check(t, os.WriteFile(p, b, 0600))
	if err := Bootstrap(ctx, dest, f.export, f.dictionary); err == nil {
		t.Fatal("bootstrap accepted a mismatched row count")
	}
	if _, err := os.Stat(dest); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed bootstrap touched the destination: %v", err)
	}
}
