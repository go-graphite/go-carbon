package sealrollup

import (
	"math"
	"slices"
	"testing"
)

func TestScanWindowsNarrowsCoveredHistory(t *testing.T) {
	c := Config{
		Archives:     []Archive{{Step: 1, Count: 16}, {Step: 16, Count: 128}},
		Method:       Last,
		XFilesFactor: 0.01,
	}
	bits := math.Float64bits
	direct := Version{Archive: 1, Order: Tick(2, 1), Upto: Tick(2, 1), Bits: bits(42), Class: 1}
	covered := Version{Time: 6, Order: Tick(2, 0), Bits: bits(2), Class: 1}
	recs := []Version{direct, covered}
	for ts := int64(16); ts < 1040; ts++ {
		if ts%16 == covered.Time {
			continue
		}
		recs = append(recs, Version{Time: ts, Order: Tick(1, 0), Bits: bits(3), Class: 1})
	}
	//nolint:unparam // ScanWindows requires a loader that can return an error.
	load := func(dst []Version, level int, first, last int64, from uint64) ([]Version, error) {
		for _, r := range recs {
			if r.Archive == level && r.Order>>4 >= from {
				if s := slot(r.Time, c.Archives[level]); first <= s && s < last {
					dst = append(dst, r)
				}
			}
		}
		return dst, nil
	}
	check := func(t *testing.T, want Sample) {
		t.Helper()
		var got []Sample
		// The range crosses the coarse ring boundary, so epoch zero shares
		// a requested slot with epoch 2048.
		err := ScanWindows(c, 1, [][2]int64{{2032, 2064}}, load, func(p Sample) {
			got = append(got, p)
		}, true)
		if err != nil || !slices.Equal(got, []Sample{want}) {
			t.Fatalf("scan = (%+v, %v), want %+v", got, err, want)
		}
	}
	t.Run("covered", func(t *testing.T) {
		allocs := testing.AllocsPerRun(5, func() {
			check(t, Sample{Bits: direct.Bits, Sequence: direct.Order})
		})
		if allocs > 128 {
			t.Fatalf("wide fine history used %.0f allocations for one covered coarse slot", allocs)
		}
	})
	t.Run("uncovered ghost needs older input", func(t *testing.T) {
		event := Version{Time: 7, Order: Tick(3, 0), Ghost: true, Class: 1}
		recs = append(recs, event)
		check(t, Sample{Bits: covered.Bits, Sequence: event.Order})
		recs = recs[:len(recs)-1]
	})
	t.Run("coverage does not cross epochs", func(t *testing.T) {
		event := Version{Time: 2055, Order: Tick(1, 0), Bits: bits(99), Class: 1}
		recs = append(recs, event)
		check(t, Sample{Time: 2048, Bits: event.Bits, Sequence: event.Order})
		recs = recs[:len(recs)-1]
	})
	t.Run("copied precedence can select weaker coverage", func(t *testing.T) {
		recs[0].Seq = 1
		recs[0].Upto = Tick(1, 0)
		recs[1].Seq = 2
		recs = append(recs, direct)
		check(t, Sample{Bits: covered.Bits, Sequence: covered.Order})
	})
}
