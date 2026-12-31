package sealrollup

import (
	"math"
	"slices"
	"testing"
)

func TestVersionsWrappedSlotsAndWriteDown(t *testing.T) {
	c := Config{
		Method: Last, XFilesFactor: 0.5,
		Archives: []Archive{{Step: 10, Count: 8}, {Step: 20, Count: 2}, {Step: 40, Count: 2}},
	}
	old, closed, late, next := Tick(2, 0), Tick(3, 0), Tick(4, 0), Tick(5, 0)
	bits := math.Float64bits
	recs := []Version{
		{Archive: 1, Time: 0, Order: old, Upto: old, None: true}, // Epoch 0 shares slot 0 with epoch 40.
		{Archive: 0, Time: 0, Order: Tick(1, 0), Bits: bits(1)},
		{Archive: 0, Time: 0, Order: old, Bits: bits(2)},
		{Archive: 0, Time: 40, Order: closed, Bits: bits(7)},
		{Archive: 1, Time: 40, Order: closed, Upto: closed, Bits: bits(9), Mat: true},
		{Archive: 0, Time: 40, Order: late, Bits: bits(4)},
		{Archive: 0, Time: 50, Order: late, Bits: bits(99), Ghost: true},
		{Archive: 0, Time: 60, Order: next, Bits: bits(6)},
	}
	versions := NewVersions(c, recs)
	if v := versions.slotAt(1, 0, old); v.ok {
		t.Fatalf("absence at the old epoch lost: %+v", v)
	}
	if v := versions.slotAt(1, 0, closed); !v.ok || v.s != (Sample{Time: 40, Bits: bits(9), Sequence: closed}) {
		t.Fatalf("materialized value at the wrapped epoch lost: %+v", v)
	}
	if v := versions.slotAt(0, 5, late); v.ok {
		t.Fatalf("ghost unexpectedly occupied its slot: %+v", v)
	}

	var got []Sample
	load := func(dst []Version, l int, first, last int64, from uint64) ([]Version, error) {
		for _, r := range recs {
			if r.Archive != l || r.Order>>4 < from {
				continue
			}
			if s := slot(r.Time, c.Archives[l]); first <= s && s < last {
				dst = append(dst, r)
			}
		}
		return dst, nil
	}
	err := ScanWindows(c, 1, [][2]int64{{60, 80}, {40, 60}}, load, func(p Sample) {
		got = append(got, p)
	})
	want := []Sample{{Time: 40, Bits: bits(4), Sequence: late}, {Time: 60, Bits: bits(6), Sequence: next}}
	if err != nil || !slices.Equal(got, want) {
		t.Fatalf("wrapped scan = (%+v, %v), want %+v", got, err, want)
	}

	keep, mats := WriteDown(c, recs, nil)
	if expected := []bool{false, false, true, false, true, true, false, true}; !slices.Equal(keep, expected) {
		t.Fatalf("keep = %v, want %v", keep, expected)
	}
	for _, expected := range []Version{
		{Archive: 1, Time: 0, Order: old, Upto: old, None: true},
		{Archive: 1, Time: 40, Order: late, Upto: late, Bits: bits(4), Mat: true},
	} {
		if !slices.Contains(mats, expected) {
			t.Errorf("write-down missing %+v in %+v", expected, mats)
		}
	}
	var merged []Version
	for i, r := range recs {
		if keep[i] {
			merged = append(merged, r)
		}
	}
	after := NewVersions(c, append(merged, mats...))
	for l, a := range c.Archives {
		for s := int64(0); s < a.Count; s++ {
			before, had := versions.SlotValue(l, s)
			got, has := after.SlotValue(l, s)
			if had != has || before != got {
				t.Errorf("archive %d slot %d after write-down = (%+v, %v), want (%+v, %v)", l, s, got, has, before, had)
			}
		}
	}
}
