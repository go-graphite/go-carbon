package chunkstore

import (
	"context"
	"fmt"
	"math"
	"testing"
	"time"
)

func TestPointSumAddNamed(t *testing.T) {
	h := NameHash(7, "a.b.c")
	points := []Point{{Timestamp: 60, Value: 1}, {Timestamp: 120, Value: 2.5}, {Timestamp: 180, Value: -3}, {Timestamp: 240, Value: 1e300}}
	var whole PointSum
	for _, p := range points {
		whole.AddNamed(h, p.Timestamp, p.Value)
	}
	// Any split into point sets, folded in any order, adds up to the whole.
	for split := 0; split <= len(points); split++ {
		var left, right PointSum
		for i := len(points) - 1; i >= 0; i-- {
			if i < split {
				left.AddNamed(h, points[i].Timestamp, points[i].Value)
			} else {
				right.AddNamed(h, points[i].Timestamp, points[i].Value)
			}
		}
		left.Merge(right)
		if left != whole {
			t.Fatalf("split %d: %+v != %+v", split, left, whole)
		}
	}
	// Name binding: the same point under another name, or another seed, differs.
	var a, b, seeded PointSum
	a.AddNamed(h, 60, 1)
	b.AddNamed(NameHash(7, "a.b.d"), 60, 1)
	seeded.AddNamed(NameHash(8, "a.b.c"), 60, 1)
	if a.Sum == b.Sum || a.Sum == seeded.Sum {
		t.Fatal("nsum-v1 term is not bound to the name and seed")
	}
	// Moving a point from one name to another keeps the count, flips the sum.
	var before, after PointSum
	before.AddNamed(NameHash(7, "x"), 60, 1)
	before.AddNamed(NameHash(7, "y"), 120, 2)
	after.AddNamed(NameHash(7, "x"), 60, 1)
	after.AddNamed(NameHash(7, "x"), 120, 2)
	if before.Count != after.Count || before.Sum == after.Sum {
		t.Fatal("moved point not detected")
	}
	// -0 keeps its sign bit; NaN payloads and infinities are skipped.
	var zero, negZero, skipped PointSum
	zero.AddNamed(h, 60, 0)
	negZero.AddNamed(h, 60, math.Copysign(0, -1))
	if zero.Sum == negZero.Sum || negZero.Count != 1 {
		t.Fatal("-0 must differ from +0")
	}
	for _, v := range []float64{math.NaN(), math.Float64frombits(0x7ff8000000000001), math.Float64frombits(0xfff0000000000002), math.Inf(1), math.Inf(-1)} {
		skipped.AddNamed(h, 60, v)
		skipped.AddNamedAlt(h, 60, v)
	}
	if skipped != (PointSum{}) {
		t.Fatalf("non-finite values counted: %+v", skipped)
	}
	// The second lane is independent of the first.
	var lane1, lane2 PointSum
	lane1.AddNamed(h, 60, 1)
	lane2.AddNamedAlt(NameHash2(7, "a.b.c"), 60, 1)
	if lane1.Sum == lane2.Sum || NameHash2(7, "a.b.c") == h {
		t.Fatal("second lane repeats the first")
	}
}

func openNamedSumStore(t testing.TB) *Store {
	t.Helper()
	s, err := Open(t.TempDir(), Options{Now: func() time.Time { return time.Unix(10000, 0) }})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// The 10 s archive covers [9880, 10000), so windows from 9890 read it (Fetch
// starts at From-1); the 60 s archive reaches back to 4000.
var namedSumRetentions = []Retention{{Step: 10, Count: 12}, {Step: 60, Count: 100}}

func writeNamedSum(t testing.TB, s *Store, name string, points ...Point) {
	t.Helper()
	ctx := context.Background()
	if _, err := s.Metadata(ctx, name); err != nil {
		if _, err := s.Create(ctx, MetricConfig{Name: name, Retentions: namedSumRetentions, AggregationMethod: Average}); err != nil {
			t.Fatal(err)
		}
	}
	if len(points) > 0 {
		if err := s.UpdateMany(ctx, name, points); err != nil {
			t.Fatal(err)
		}
	}
}

func namedSums(t testing.TB, s *Store, names []string, from, until int, seed uint64) []NamedSum {
	t.Helper()
	out := make([]NamedSum, len(names))
	if err := s.NamedSumBatch(context.Background(), names, from, until, seed, true, func(i int, sum NamedSum) error {
		out[i] = sum
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return out
}

func TestNamedSumBatchMatchesAcrossStores(t *testing.T) {
	ctx := context.Background()
	points := []Point{{Timestamp: 9890, Value: 1}, {Timestamp: 9900, Value: 2}, {Timestamp: 9910, Value: math.Copysign(0, -1)}, {Timestamp: 9920, Value: math.NaN()}, {Timestamp: 9930, Value: 4}}
	names := []string{"m.a", "m.b", "m.missing"}
	source := openNamedSumStore(t)
	for _, name := range names[:2] {
		writeNamedSum(t, source, name, points...)
	}
	want := namedSums(t, source, names, 9890, 9950, 42)
	if !want[0].Found || want[0].Step != 10 || want[0].Count != 4 || want[0].Sum == want[1].Sum || want[2].Found || want[2].Hash != NameHash(42, "m.missing") {
		t.Fatalf("source sums %+v", want)
	}

	// Export/import under different catalog IDs gives the same sums.
	records, err := source.ExportTransfer(ctx, names[:2])
	if err != nil {
		t.Fatal(err)
	}
	target := openNamedSumStore(t)
	for i := range 3 {
		writeNamedSum(t, target, fmt.Sprintf("filler.%d", i))
	}
	if _, err := target.ImportTransfer(ctx, records); err != nil {
		t.Fatal(err)
	}
	ms, _ := source.Metadata(ctx, "m.a")
	mt, _ := target.Metadata(ctx, "m.a")
	if ms.ID == mt.ID {
		t.Fatal("fixture should import under another ID")
	}
	if got := namedSums(t, target, names, 9890, 9950, 42); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("imported %+v != %+v", got, want)
	}

	// Two donors holding disjoint points of a name add up to the target.
	d1, d2 := openNamedSumStore(t), openNamedSumStore(t)
	writeNamedSum(t, d1, "m.a", points[0], points[2])
	writeNamedSum(t, d2, "m.a", points[1], points[3], points[4])
	s1, s2 := namedSums(t, d1, names[:1], 9890, 9950, 42)[0], namedSums(t, d2, names[:1], 9890, 9950, 42)[0]
	if s1.Sum+s2.Sum != want[0].Sum || s1.Sum2+s2.Sum2 != want[0].Sum2 || s1.Count+s2.Count != want[0].Count {
		t.Fatal("donor union does not add up to the target")
	}
	// An overlapping point (held by both donors) does not.
	writeNamedSum(t, d2, "m.a", points[0])
	s2 = namedSums(t, d2, names[:1], 9890, 9950, 42)[0]
	if s1.Sum+s2.Sum == want[0].Sum {
		t.Fatal("double-held point must not match")
	}
}

func TestNamedSumBatchCountsOnlySlotsInsideWindow(t *testing.T) {
	s := openNamedSumStore(t)
	writeNamedSum(t, s, "fine", Point{Timestamp: 9890, Value: 1}, Point{Timestamp: 9900, Value: 2})
	sum := func(name string, from, until int) NamedSum {
		t.Helper()
		return namedSums(t, s, []string{name}, from, until, 1)[0]
	}
	before := sum("fine", 9890, 9950)
	// A write at or after Until leaves the sum alone; one inside changes it.
	writeNamedSum(t, s, "fine", Point{Timestamp: 9950, Value: 9}, Point{Timestamp: 9990, Value: 9})
	if got := sum("fine", 9890, 9950); got != before {
		t.Fatalf("write after Until changed the sum: %+v != %+v", got, before)
	}
	writeNamedSum(t, s, "fine", Point{Timestamp: 9940, Value: 9})
	if got := sum("fine", 9890, 9950); got.Sum == before.Sum || got.Count != before.Count+1 {
		t.Fatalf("write inside the window not seen: %+v", got)
	}

	// From 9000 the serving archive is 60 s. Until 9950 cuts the slot
	// [9900, 9960), whose timestamp is inside the per-name window.
	writeNamedSum(t, s, "coarse", Point{Timestamp: 9000, Value: 1}, Point{Timestamp: 9840, Value: 2})
	before = sum("coarse", 9000, 9950)
	if before.Step != 60 || before.Count != 2 {
		t.Fatalf("coarse fixture %+v", before)
	}
	writeNamedSum(t, s, "coarse", Point{Timestamp: 9900, Value: 5})
	if got := sum("coarse", 9000, 9950); got.Sum == before.Sum || got.Count != 3 {
		t.Fatalf("slot straddling Until not counted: %+v", got)
	}
}

// A missing edge slot must dirty both lanes even though its end lies outside
// the window. Exercise every alignment of both bounds on the coarse archive.
func TestNamedSumBatchCoarseWindowEdges(t *testing.T) {
	source, target := openNamedSumStore(t), openNamedSumStore(t)
	writeNamedSum(t, source, "coarse", Point{Timestamp: 9000, Value: 1}, Point{Timestamp: 9900, Value: 2})
	writeNamedSum(t, target, "coarse")
	for from := 8941; from <= 9060; from++ {
		for until := 9841; until <= 9960; until++ {
			a := namedSums(t, source, []string{"coarse"}, from, until, 42)[0]
			b := namedSums(t, target, []string{"coarse"}, from, until, 42)[0]
			var want uint64
			for _, ts := range []int{9000, 9900} {
				if from <= ts && ts < until {
					want++
				}
			}
			if a.Step != 60 || a.Count != want || b.Count != 0 || (a.Sum != b.Sum) != (want > 0) || (a.Sum2 != b.Sum2) != (want > 0) {
				t.Fatalf("[%d,%d): source %+v target %+v, want %d points", from, until, a, b, want)
			}
		}
	}
}
