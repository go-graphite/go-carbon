package v2read

import (
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func TestMountedReadRestartAndCompaction(t *testing.T) {
	const (
		first   = "mount.first"
		second  = "mount.second"
		unmoved = "mount.unmoved"
		start   = int64(1700000000)
	)
	ctx := t.Context()
	cfg := testConfig()
	cfg.DeferMerges = true
	schema := sealrollup.Config{Method: sealrollup.Last, Archives: []sealrollup.Archive{{Step: 1, Count: 100}}}
	batch := func(name string, id, order uint64, stamp int64, value float64) v2core.Batch {
		t.Helper()
		policy, err := v2core.EncodeRollupPolicy(v2core.RollupPolicy{Name: v2part.ID(name), Group: "mount", Config: schema})
		if err != nil {
			t.Fatal(err)
		}
		return v2core.Batch{ID: id, Order: order, Clock: start + 5, Policy: policy,
			Points: []v2core.Row{{ID: id, Time: stamp, Bits: math.Float64bits(value), Seq: order}}}
	}
	donorRoot := t.TempDir()
	donor, err := v2core.Open(donorRoot, cfg, v2core.Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	defer donor.Close()
	for epoch := uint64(0); epoch < 2; epoch++ {
		order, stamp := 2*epoch+1, start+int64(epoch)
		if err := donor.AppendBatches(0, []v2core.Batch{
			batch(first, 7, order, stamp, 1+float64(epoch)),
			batch(second, 8, order+1, stamp, 10+float64(epoch)),
		}, epoch+1, true); err != nil {
			t.Fatal(err)
		}
	}
	pin := donor.DBs()[0].NewSnapshot()
	inventory := v2core.SealedSnapshotReader{Snapshot: pin, Directory: filepath.Join(donorRoot, "owner-000")}
	files, err := inventory.ReadPartFiles(ctx)
	if err != nil || len(files) != 4 {
		_ = pin.Close()
		t.Fatalf("donor export contains %d files: %v", len(files), err)
	}
	snapshotDir := filepath.Join(t.TempDir(), "snapshot")
	snapshot, err := v2core.LinkMoveSnapshot(ctx, snapshotDir, inventory)
	if err = errors.Join(err, pin.Close()); err != nil || len(snapshot.Parts) != len(files) {
		t.Fatalf("pinned export contains %d files: %v", len(snapshot.Parts), err)
	}
	if err := donor.AppendBatches(0, []v2core.Batch{batch(unmoved, 9, 5, start, 99)}, 3, true); err != nil {
		t.Fatal(err)
	}
	var parts []v2core.MovePart
	for i := 0; i < len(files); i += 2 {
		raw, err := os.ReadFile(files[i+1].Path)
		if err != nil {
			t.Fatal(err)
		}
		descriptor, err := v2part.ParseDescriptor(raw)
		if err != nil || descriptor.NameIndex.Bytes != 0 {
			t.Fatalf("classic seal has a name index: %v", err)
		}
		dataPath := filepath.Join(snapshotDir, snapshot.Parts[i].ID+".part")
		sealed, err := os.Stat(files[i].Path)
		if err != nil {
			t.Fatal(err)
		}
		linked, err := os.Stat(dataPath)
		if err != nil || !os.SameFile(sealed, linked) {
			t.Fatalf("move did not hard-link the classic SST: %v", err)
		}
		companion := snapshot.Parts[i+1]
		raw, err = os.ReadFile(filepath.Join(snapshotDir, companion.ID+".part"))
		if err != nil {
			t.Fatal(err)
		}
		moved, err := v2part.ParseDescriptor(raw)
		if err != nil || moved.NameIndex.Bytes == 0 || moved.NameIndex.File == (v2part.Digest{}) || moved.SHA256 != descriptor.SHA256 {
			t.Fatalf("missing move-only discovery index or changed SST identity: %v", err)
		}
		part := v2core.MovePart{Path: dataPath, Descriptor: moved}
		if err := v2core.VerifyCoverageMovePart(ctx, part); err != nil {
			t.Fatal(err)
		}
		parts = append(parts, part)
	}

	root := t.TempDir()
	closed := map[*v2core.Engine]bool{}
	closeReader := func(e *v2core.Engine, r *Reader) {
		t.Helper()
		if !closed[e] {
			closed[e] = true
			r.Close()
			if err := e.Close(); err != nil {
				t.Fatal(err)
			}
		}
	}
	open := func() (*v2core.Engine, *Reader) {
		t.Helper()
		r, err := New(1, 16<<20, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		r.Now = func() time.Time { return time.Unix(start+5, 0) }
		r.Identities = &v2core.PolicyCatalog{}
		e, err := v2core.Open(root, cfg, v2core.Hooks{Identities: r.Identities, PublishPending: r.PublishPending, Now: r.Now})
		if err != nil {
			r.Close()
			t.Fatal(err)
		}
		t.Cleanup(func() { closeReader(e, r) })
		return e, r
	}
	restart := func(e *v2core.Engine, r *Reader) (*v2core.Engine, *Reader) {
		t.Helper()
		closeReader(e, r)
		return open()
	}
	check := func(r *Reader, id uint64, firstPoint float64) {
		t.Helper()
		if !r.owners[0].Load().parts.HasMounts() {
			t.Fatal("reader did not register immutable mounted descriptors")
		}
		// Exact lookup runs before discovery and must account for both source
		// epochs and the receiver's equal-timestamp replacement, if present.
		var values []float64
		err := r.FetchMany(ctx, []string{first}, start-1, start+1, start+5, func(_ string, series *Series) error {
			if series == nil || series.Metric.ID != id {
				t.Fatalf("first exact series: %+v, want ID %d", series, id)
			}
			values = slices.Clone(series.Values)
			return nil
		})
		if err != nil || !slices.Equal(values, []float64{firstPoint, 2}) {
			t.Fatalf("exact render %v: %v", values, err)
		}
		names, err := r.Names(ctx)
		if err != nil || !slices.Equal(names, []string{first, second}) {
			t.Fatalf("discovery %v: %v", names, err)
		}
		if _, err := r.Metadata(ctx, unmoved); !errors.Is(err, ErrNotFound) {
			t.Fatalf("unmoved donor name became visible: %v", err)
		}
	}

	target, reader := open()
	companionPath := filepath.Join(snapshotDir, fmt.Sprintf("%x.part", parts[0].Descriptor.NameIndex.File))
	companion, err := os.ReadFile(companionPath)
	if err != nil {
		t.Fatal(err)
	}
	companion[len(companion)-1] ^= 1
	if err := os.WriteFile(companionPath, companion, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := target.MountVerifiedMove(ctx, "test-coverage", parts); err == nil || !strings.Contains(err.Error(), "invalid move name index checksum") {
		t.Fatalf("mount accepted damaged discovery bytes: %v", err)
	}
	companion[len(companion)-1] ^= 1
	if err := os.WriteFile(companionPath, companion, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := target.MountVerifiedMove(ctx, "test-coverage", parts); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(snapshotDir); err != nil {
		t.Fatal(err)
	}
	target, reader = restart(target, reader)
	check(reader, 7, 1)
	if err := target.AppendBatches(0, []v2core.Batch{batch(first, 1, 1, start, 3)}, 1, false); err != nil {
		t.Fatal(err)
	}
	await(t, func() bool {
		metric, err := reader.Metadata(ctx, first)
		return err == nil && metric.ID == 1
	})
	check(reader, 1, 3)
	target, reader = restart(target, reader)
	check(reader, 1, 3)

	db := target.DBs()[0]
	dataFiles := func() []string {
		t.Helper()
		levels, err := db.SSTables(pebble.WithKeyRangeFilter([]byte{'G'}, []byte{'H'}))
		if err != nil {
			t.Fatal(err)
		}
		var files []string
		for _, level := range levels {
			for _, table := range level {
				files = append(files, table.FileNum.String())
			}
		}
		return files
	}
	before := dataFiles()
	if err := db.Compact([]byte{'G'}, []byte{'H'}, true); err != nil {
		t.Fatal(err)
	}
	after := dataFiles()
	if len(before) != 2 || len(after) != 1 || slices.Contains(before, after[0]) {
		t.Fatalf("compaction did not replace mounted SSTs: before %v after %v", before, after)
	}
	_, reader = restart(target, reader)
	check(reader, 1, 3)
}
