package v2core

import (
	"path/filepath"
	"slices"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func TestCopiedArchiveProbeBounds(t *testing.T) {
	dir := t.TempDir()
	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	install := func(part moveFixture) {
		t.Helper()
		if applied, err := InstallCopiedPart(t.Context(), db, dir, part.path, part.descriptor); err != nil || !applied {
			t.Fatalf("install copied part = %v, %v", applied, err)
		}
	}
	part := movePart(t, 1, 99, 100, moveSample(909, 1), moveSample(910, 2), moveSample(911, 3))
	install(part)
	before := moveIndex(t, db, nil)
	if !before.copiedLSMOnly || !copiedCoverageMisses(&part.descriptor.Coverage, sealrollup.Archive{Step: 1, Count: 100}, 9, 10) {
		t.Fatal("fixture did not produce an excludable copied probe")
	}
	check := func(index *RollupSnapshot, first, last int64, want ...sealrollup.Sample) {
		t.Helper()
		var got []sealrollup.Sample
		err := index.ScanArchiveSamples(t.Context(), "move.metric", 0, first, last, func(p sealrollup.Sample) error {
			p.Sequence = 0
			got = append(got, p)
			return nil
		})
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("slots [%d,%d) = %v, %v; want %v", first, last, got, err, want)
		}
	}
	check(before, 9, 10)
	check(before, 10, 11, moveSample(910, 2)) // At the retention cutoff and the inclusive lower slot.
	check(before, 11, 12, moveSample(911, 3)) // At the coverage maximum and the preceding scan's exclusive upper slot.

	// Publish a correction after the first pin read the descriptor and its
	// metadata. Reopening must read the new part, including on a cached range.
	install(copiedProbeUpdate(t, part, 101, false))
	corrected := moveIndex(t, db, before)
	check(corrected, 10, 11, moveSample(910, 4))
	check(before, 10, 11, moveSample(910, 2))

	install(copiedProbeUpdate(t, part, 102, true))
	check(moveIndex(t, db, corrected), 10, 11)
	check(corrected, 10, 11, moveSample(910, 4))
}

func copiedProbeUpdate(t *testing.T, previous moveFixture, order uint64, expired bool) moveFixture {
	t.Helper()
	rows := make([]KV, 0, 2)
	err := v2part.Read(t.Context(), previous.path, &previous.descriptor, func(k v2part.Key, value []byte) error {
		if k.Archive != v2part.MetadataArchive {
			return nil
		}
		meta, err := DecodeRollupMetadata(k.Metric, k.Group, value)
		if err != nil {
			return err
		}
		meta.Frontier.Order, meta.Revision, meta.Expired = order, order, expired
		k.Part = v2part.PartID{0xff, byte(order)}
		if expired {
			meta.ResetOrder = order
		} else {
			pointKey := k
			pointKey.Archive, pointKey.BlockStart = 0, 10
			p, err := v2part.Encode(pointKey)
			if err != nil {
				return err
			}
			record := sealrollup.Record{Delta: sealrollup.Delta{Slot: 10, Order: order, Sample: moveSample(910, 4)}, Correction: true}
			rows = append(rows, KV{Key: p, Value: sealrollup.EncodeRecord(record)})
		}
		encoded, err := v2part.Encode(k)
		if err != nil {
			return err
		}
		rows = append(rows, KV{Key: encoded, Value: AppendRollupMetadata(nil, meta)})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "update.sst")
	d, err := WriteDenseRollupPart(path, rows, previous.descriptor.Source)
	if err != nil {
		t.Fatal(err)
	}
	return moveFixture{path, d}
}

func TestCopiedArchiveProbeCoarseLastSlot(t *testing.T) {
	dir := t.TempDir()
	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })
	config := sealrollup.Config{Method: sealrollup.Sum, Archives: []sealrollup.Archive{
		{Step: 1, Count: 10}, {Step: 10, Count: 24},
	}}
	policy, err := EncodeRollupPolicy(RollupPolicy{Name: "move.metric", Group: "test", Config: config})
	if err != nil {
		t.Fatal(err)
	}
	part := adoptDonor(t, policy, moveSample(950, 1))
	if _, err := InstallCopiedPart(t.Context(), db, dir, part.Path, part.Descriptor); err != nil {
		t.Fatal(err)
	}
	view := moveIndex(t, db, nil)
	for _, tt := range []struct {
		name        string
		first, last int64
		want        []int64
	}{
		{name: "before last slot", first: 0, last: 23},
		{name: "last slot", first: 23, last: 24, want: []int64{950}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var got []int64
			err := view.ScanArchive(t.Context(), "move.metric", 1, tt.first, tt.last, func(r sealrollup.Record) error {
				got = append(got, r.Sample.Time)
				return nil
			})
			if err != nil || !slices.Equal(got, tt.want) {
				t.Fatalf("read times %v, %v; want %v", got, err, tt.want)
			}
		})
	}
}

func TestCopiedArchiveCoverageWrap(t *testing.T) {
	a := sealrollup.Archive{Step: 10, Count: 10}
	c := v2part.Coverage{MinTime: 190, MaxTime: 211, MinExpiry: 290}
	for _, tt := range []struct {
		first, last int64
		miss        bool
	}{
		{0, 1, false}, {1, 2, false}, {2, 9, true}, {9, 10, false}, {0, 10, false},
	} {
		if got := copiedCoverageMisses(&c, a, tt.first, tt.last); got != tt.miss {
			t.Errorf("slots [%d,%d): miss = %v, want %v", tt.first, tt.last, got, tt.miss)
		}
	}
	c.MinTime = 120 // Ten aligned slot numbers, including both endpoints.
	if copiedCoverageMisses(&c, a, 1, 2) {
		t.Error("coverage spanning a full ring excluded a populated slot")
	}
	c.MinTime, c.MinExpiry = 190, 0
	if copiedCoverageMisses(&c, a, 2, 9) {
		t.Error("coverage without a data expiry bound excluded an interval")
	}
}
