package prom

import (
	"errors"
	"math"
	"testing"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
)

func TestAggregateDemandOrderedFloats(t *testing.T) {
	negativeZero := math.Copysign(0, -1)
	quietNaN := uint64(0x7ff800000000003a)
	for _, tc := range []struct {
		name   string
		op     AggregateOp
		values []float64
		want   uint64
	}{
		{"compensated sum", AggregateSum, []float64{1e16, 1, -1e16}, math.Float64bits(1)},
		{"count nonstale NaN", AggregateCount, []float64{math.Float64frombits(quietNaN), negativeZero, math.Float64frombits(value.StaleNaN)}, math.Float64bits(2)},
		{"ordered min", AggregateMin, []float64{negativeZero, 0}, math.Float64bits(negativeZero)},
		{"ordered max", AggregateMax, []float64{0, negativeZero}, 0},
		{"NaN payload", AggregateMax, []float64{math.Float64frombits(quietNaN)}, quietNaN},
		{"finite value replaces NaN", AggregateMin, []float64{math.Float64frombits(quietNaN), 1}, math.Float64bits(1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, err := NewAggregator(AggregateRequest{Op: tc.op, Start: 20, End: 20, Lookback: 10, Grouping: []string{"site"}, MQEOrder: true})
			if err != nil {
				t.Fatal(err)
			}
			for _, f := range tc.values {
				if err := a.Add(t.Context(), labels.FromStrings("__name__", "m", "site", "west"), []SelectSample{
					{Timestamp: 10, Value: 1e30}, {Timestamp: 20, Value: f},
				}); err != nil {
					t.Fatal(err)
				}
			}
			rows, counts, err := a.Result(t.Context())
			if err != nil || len(rows) != 1 || len(rows[0].Samples) != 1 {
				t.Fatalf("rows %+v, counts %+v, error %v", rows, counts, err)
			}
			if got := math.Float64bits(rows[0].Samples[0].Value); got != tc.want {
				t.Fatalf("bits %016x, want %016x", got, tc.want)
			}
			if !labels.Equal(rows[0].Labels, labels.FromStrings("site", "west")) || counts != (AggregateResult{int64(len(tc.values)), int64(2 * len(tc.values))}) {
				t.Fatalf("wrong labels or source counts: %+v %+v", rows, counts)
			}
		})
	}
}

func TestAggregateDemandGridAndDecline(t *testing.T) {
	for _, op := range []AggregateOp{AggregateNone, 5, 6, 257} {
		if _, err := NewAggregator(AggregateRequest{Op: op, Start: 20, End: 20, Lookback: 10}); !errors.Is(err, ErrAggregateDecline) {
			t.Fatalf("unsupported operation %d: %v", op, err)
		}
	}
	a, err := NewAggregator(AggregateRequest{Op: AggregateCount, Start: 10, End: 40, Step: 10, Lookback: 10})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Add(t.Context(), labels.EmptyLabels(), []SelectSample{
		{Timestamp: 10, Value: 1}, {Timestamp: 30, Value: 2},
	}); err != nil {
		t.Fatal(err)
	}
	out, _, err := a.Result(t.Context())
	if err != nil || len(out) != 1 || len(out[0].Samples) != 4 {
		t.Fatalf("grid %+v, error %v", out, err)
	}
	for i, want := range []uint64{math.Float64bits(1), value.StaleNaN, math.Float64bits(1), value.StaleNaN} {
		if got := out[0].Samples[i]; got.Timestamp != int64(10*(i+1)) || math.Float64bits(got.Value) != want {
			t.Fatalf("point %d is %+v", i, got)
		}
	}
	if err := a.Add(t.Context(), labels.EmptyLabels(), []SelectSample{{Timestamp: 10, StartTimestamp: 5}}); !errors.Is(err, ErrAggregateDecline) {
		t.Fatalf("start timestamp: %v", err)
	}
}

func TestAggregateReuseDenseCells(t *testing.T) {
	ctx := t.Context()
	req := AggregateRequest{Op: AggregateSum, Start: 0, End: 255, Step: 1, Lookback: 1}
	ls := labels.FromStrings("__name__", "demo")
	eval := func(sample SelectSample) []SelectSeries {
		agg, err := NewAggregator(req)
		if err != nil {
			t.Fatal(err)
		}
		defer agg.Release()
		if err := agg.Add(ctx, ls, []SelectSample{sample}); err != nil {
			t.Fatal(err)
		}
		rows, _, err := agg.Result(ctx)
		if err != nil || len(rows) != 1 {
			t.Fatalf("aggregate rows: %v, error: %v", rows, err)
		}
		return rows
	}
	first := eval(SelectSample{Timestamp: 0, Value: 7})
	second := eval(SelectSample{Timestamp: 255, Value: 11})
	if len(first[0].Samples) != 2 || first[0].Samples[0].Value != 7 {
		t.Fatalf("first output changed after scratch release: %+v", first[0].Samples)
	}
	if len(second[0].Samples) != 1 || second[0].Samples[0].Timestamp != 255 || second[0].Samples[0].Value != 11 {
		t.Fatalf("second output contains earlier scratch: %+v", second[0].Samples)
	}
}

// spec: Reusing a 256-cell dense aggregate grid takes 0 backing-array allocations after warmup.
func TestPerfAggregateDenseGridAllocs(t *testing.T) {
	class := aggregateCellBuffer(256)
	for len(class) > 0 {
		<-class
	}
	agg := Aggregator{groups: []*aggregateGroup{{}}}
	if got := testing.AllocsPerRun(20, func() {
		agg.groups[0].cells = newAggregateCells(256)
		agg.Release()
	}); got != 0 {
		t.Fatalf("dense grid allocations = %g, want 0", got)
	}
}
