package v2core

import (
	"context"
	"errors"
	"math"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func coverageMountFixture(t *testing.T, cfg Config) MovePart {
	t.Helper()
	donor, err := Open(t.TempDir(), cfg, Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = donor.Close() })
	adoptLive(t, donor, adoptPolicy(t, sealrollup.Sum), 2, 1,
		moveSample(1000, 1), moveSample(1001, 2), moveSample(1002, 3), moveSample(1003, 4), moveSample(1004, 5))
	pin := donor.DBs()[0].NewSnapshot()
	defer pin.Close()
	files, err := (SealedSnapshotReader{Snapshot: pin, Directory: donor.owners[0].dir}).ReadPartFiles(t.Context())
	if err != nil || len(files) != 2 {
		t.Fatalf("files=%d err=%v", len(files), err)
	}
	contents, err := os.ReadFile(files[1].Path)
	if err != nil {
		t.Fatal(err)
	}
	d, err := v2part.ParseDescriptor(contents)
	if err != nil {
		t.Fatal(err)
	}
	part := MovePart{Path: files[0].Path, Descriptor: d}
	if err := VerifyCoverageMovePart(t.Context(), part); err != nil {
		t.Fatal(err)
	}
	return part
}

func TestCoverageMountAdmitsOnlyEmptyVShards(t *testing.T) {
	cfg := adoptConfig()
	cfg.DeferMerges = true
	part := coverageMountFixture(t, cfg)
	target, err := Open(t.TempDir(), cfg, Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()
	// The receiver already owns data for this vshard, including an accepted
	// row that has not been explicitly sealed or published by its producer.
	policy := adoptPolicy(t, sealrollup.Sum)
	batch := Batch{ID: 8, Order: 1, Clock: 1010, Policy: policy, Points: []Row{{ID: 8, Time: 1000, Bits: math.Float64bits(99), Seq: 1}}}
	if err := target.AppendBatches(0, []Batch{batch}, 1, false); err != nil {
		t.Fatal(err)
	}
	if _, err := target.MountVerifiedMove(t.Context(), "occupied", []MovePart{part}); err == nil || !strings.Contains(err.Error(), "intersects") {
		t.Fatalf("mount admitted occupied coverage: %v", err)
	}
	pin := target.DBs()[0].NewSnapshot()
	defer pin.Close()
	if mounts, err := readMounts(pin); err != nil || len(mounts) != 0 {
		t.Fatalf("rejected mount became visible: %v, %v", mounts, err)
	}
}

func TestCoverageMountReplayAndLocalContinuation(t *testing.T) {
	cfg := adoptConfig()
	cfg.DeferMerges = true
	part := coverageMountFixture(t, cfg)
	root := t.TempDir()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	target, err := Open(root, cfg, Hooks{Stage: func(stage string) {
		if stage == "move-staged-part" {
			cancel()
		}
	}})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if target != nil {
			_ = target.Close()
		}
	}()
	parts := []MovePart{part}
	if _, err := target.MountVerifiedMove(ctx, "transfer", parts); !errors.Is(err, context.Canceled) {
		t.Fatalf("mount did not stop after staging: %v", err)
	}
	func() {
		pin := target.DBs()[0].NewSnapshot()
		defer pin.Close()
		staged, err := OpenCopiedRollupSnapshot(t.Context(), pin, target.identities, 0)
		if err != nil {
			t.Fatal(err)
		}
		if staged != nil {
			if _, _, visible := staged.LookupMetadata("move.metric"); visible {
				t.Fatal("staged mount exposed donor data")
			}
		}
	}()
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	target, err = Open(root, cfg, Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	stats, err := target.MountVerifiedMove(t.Context(), "transfer", parts)
	if err != nil || stats.PartsPublished != 1 || stats.PerNameMutations != 0 || stats.BytesWritten == 0 {
		t.Fatalf("mount failed to recover: %+v, %v", stats, err)
	}
	stats, err = target.MountVerifiedMove(t.Context(), "transfer", parts)
	if err != nil || stats.PartsPublished != 1 || stats.BytesWritten != 0 {
		t.Fatalf("mount replay wrote again: %+v, %v", stats, err)
	}
	if target.identities.lookup(7) != nil {
		t.Fatal("donor identity was bound in the receiver")
	}

	adoptLive(t, target, adoptPolicy(t, sealrollup.Sum), 1, 1, moveSample(1005, 6))
	check := func() {
		t.Helper()
		pin := target.DBs()[0].NewSnapshot()
		defer pin.Close()
		view, err := OpenCopiedRollupSnapshot(t.Context(), pin, target.identities, 0)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := view.Records(t.Context(), "move.metric")
		if err != nil {
			t.Fatal(err)
		}
		if !slices.ContainsFunc(rows, func(row sealrollup.Record) bool {
			return row.Archive == 1 && row.Sample.Time == 1000 && row.Sample.Bits == math.Float64bits(21)
		}) {
			t.Fatalf("local write lost copied coarse contributions: %+v", rows)
		}
	}
	check()
	if err := target.Close(); err != nil {
		t.Fatal(err)
	}
	target, err = Open(root, cfg, Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	check()
}
