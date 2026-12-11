package chunkstore

import (
	"context"
	"math"
	"reflect"
	"testing"
)

func TestNativeWindowSparseRetentionCutoff(t *testing.T) {
	r := Retention{Step: 10, Count: 10}
	// Old non-aliased cells can survive on disk. A NaN is not a ring owner.
	snap := Snapshot{Archives: []Archive{{Retention: r, Points: []Point{
		{Timestamp: 1010, Value: 1}, {Timestamp: 1100, Value: 2}, {Timestamp: 1110, Value: math.Copysign(0, -1)},
		{Timestamp: 1190, Value: 3}, {Timestamp: 1200, Value: 4}, {Timestamp: 1300, Value: math.NaN()},
	}}}}
	w := NativeWindow{From: 1000, Until: 1201}
	for _, tc := range []struct {
		now  int64
		want []int64
	}{
		{1200, []int64{1110, 1190, 1200}},
		{1210, []int64{1190, 1200}}, // Equality at the cutoff is expired.
		{1300, nil},                 // Latest archive timestamp is still 1200.
	} {
		got, _, err := SelectNativeWindow(snap, w, tc.now)
		if err != nil || len(got.Archives[0].Points) != len(tc.want) {
			t.Fatal(tc.now, got, tc.want, err)
		}
		for i, p := range got.Archives[0].Points {
			if p.Timestamp != tc.want[i] {
				t.Fatal(tc.now, p, tc.want)
			}
		}
	}
}

func TestNativeWindowExpiredBoundaryContributor(t *testing.T) {
	w := NativeWindow{From: 100, Until: 111}
	snap := Snapshot{Archives: []Archive{
		{Retention: Retention{Step: 10, Count: 3}, Points: []Point{{Timestamp: 100, Value: 1}, {Timestamp: 110, Value: 2}}},
		{Retention: Retention{Step: 20, Count: 10}, Points: []Point{{Timestamp: 100, Value: 42}}},
	}}
	got, skips, err := SelectNativeWindow(snap, w, 130)
	if err != nil || len(skips) != 0 || len(got.Archives[0].Points) != 1 ||
		got.Archives[0].Points[0].Timestamp != 110 || len(got.Archives[1].Points) != 1 ||
		got.Archives[1].Points[0] != (Point{Timestamp: 100, Value: 42}) {
		t.Fatal(got, skips, err)
	}
}

// An older importer sees exactly the same archive configuration and scoped
// record format. Empty fine archives do not change its target-wins union.
func TestNativeWindowHistoricalLegacyImporter(t *testing.T) {
	ctx := context.Background()
	s := &Store{exactBlocks: true}
	cfg := MetricConfig{Name: "mixed.versions", Retentions: []Retention{{Step: 10, Count: 10}, {Step: 100, Count: 100}}, AggregationMethod: Sum}
	snap := func(value float64) Snapshot {
		return Snapshot{Metadata: Metadata{MetricConfig: cfg}, Archives: []Archive{
			{Retention: cfg.Retentions[0], Points: []Point{{Timestamp: 2000, Value: 1}}},
			{Retention: cfg.Retentions[1], Points: []Point{{Timestamp: 1000, Value: value}, {Timestamp: 1100, Value: 3}, {Timestamp: 2000, Value: 4}}},
		}}
	}
	w := NativeWindow{From: 1000, Until: 1200}
	selected, _, err := SelectNativeWindow(snap(2), w, 2100)
	if err != nil {
		t.Fatal(err)
	}
	source, err := s.nativeSnapshotRecord(ctx, selected, TransferVersion{}, false)
	if err != nil {
		t.Fatal(err)
	}
	target, err := s.nativeSnapshotRecord(ctx, snap(42), TransferVersion{}, false)
	if err != nil {
		t.Fatal(err)
	}
	want, _, err := s.legacyNativeCombineWindowRecord(ctx, source, target, w)
	if err != nil {
		t.Fatal(err)
	}
	got, _, err := s.nativeCombineWindowRecord(ctx, source, target, w)
	if err != nil || !reflect.DeepEqual(want, got) {
		t.Fatal("legacy importer differs", err)
	}
	result, err := s.nativeRecordSnapshot(ctx, got)
	if err != nil {
		t.Fatal(err)
	}
	if result.Archives[1].Points[0].Value != 42 {
		t.Fatal("lost target point", result)
	}
}
