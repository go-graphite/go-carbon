package prom

import (
	"bytes"
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
)

func TestRangeBatchIrregularDifferential(t *testing.T) {
	negativeZero := math.Copysign(0, -1)
	nan := math.Float64frombits(0x7ff800000000003a)
	stale := math.Float64frombits(value.StaleNaN)
	req := SelectRequest{
		Tenant: "demo", Start: -24, End: 39, Mode: SelectWindow,
		Range: 11, Step: 9, EvalStart: -16, EvalEnd: 39,
	}
	rows := []SelectSeries{
		{Labels: labels.FromStrings("__name__", "demo_a"), Samples: []SelectSample{
			{Timestamp: -24, Value: 12}, {Timestamp: -20, Value: negativeZero},
			{Timestamp: -10, Value: nan}, {Timestamp: -7, Value: stale},
			{Timestamp: -2, Value: 12}, {Timestamp: 4, Value: 4}, {Timestamp: 11, Value: 7},
			{Timestamp: 38, Value: 5}, {Timestamp: 39, Value: 6},
		}},
		{Labels: labels.FromStrings("__name__", "demo_b"), Samples: []SelectSample{{Timestamp: 1, Value: stale}}},
	}
	for fn, oracle := range map[string]func([]SelectSample) float64{
		"first_over_time":   func(p []SelectSample) float64 { return p[0].Value },
		"last_over_time":    func(p []SelectSample) float64 { return p[len(p)-1].Value },
		"count_over_time":   func(p []SelectSample) float64 { return float64(len(p)) },
		"present_over_time": func([]SelectSample) float64 { return 1 },
	} {
		t.Run(fn, func(t *testing.T) {
			req.Func = fn
			got, signed, err := EvaluateSelectRange(t.Context(), req, rows)
			if err != nil || signed == nil || signed.Series != 2 || signed.Samples != 10 || len(got) != 2 {
				t.Fatalf("rows=%+v signed=%+v err=%v", got, signed, err)
			}
			for i, row := range rows {
				var want []SelectSample
				for at := req.EvalStart; at <= req.EvalEnd; at += req.Step {
					var interval []SelectSample
					for _, p := range row.Samples {
						if p.Timestamp > at-req.Range && p.Timestamp <= at && math.Float64bits(p.Value) != value.StaleNaN {
							interval = append(interval, p)
						}
					}
					if len(interval) != 0 {
						want = append(want, SelectSample{Timestamp: at, Value: oracle(interval)})
					}
				}
				if !labels.Equal(row.Labels, got[i].Labels) || !slices.EqualFunc(want, got[i].Samples, sameRangePoint) {
					t.Fatalf("row %d: evaluated %+v, want %+v", i, got[i], want)
				}
			}
		})
	}
}

func sameRangePoint(a, b SelectSample) bool {
	return a.Timestamp == b.Timestamp && math.Float64bits(a.Value) == math.Float64bits(b.Value)
}

func TestRangeResultSignature(t *testing.T) {
	req := SelectRequest{Tenant: "demo", Start: -10, End: 30, Mode: SelectWindow,
		EvalStart: 0, EvalEnd: 30, Range: 10, Step: 7, Func: "last_over_time"}
	raw := []SelectSeries{{Labels: labels.FromStrings("region", "west"), Samples: []SelectSample{
		{Timestamp: -8, Value: math.Copysign(0, -1)}, {Timestamp: -1, Value: 3}, {Timestamp: 8, Value: 7},
	}}}
	rows, signature, err := EvaluateSelectRange(t.Context(), req, raw)
	if err != nil || signature == nil {
		t.Fatalf("range result = %+v, err %v", signature, err)
	}
	key := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	pub := hex.EncodeToString(key.Public().(ed25519.PublicKey))
	signature.Signature, err = SignSelectRangeResult(t.Context(), req, rows, *signature, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := ValidateSelectRangeResult(t.Context(), req, rows, *signature, pub); err != nil {
		t.Fatal(err)
	}
	badKey := ed25519.NewKeyFromSeed(bytes.Repeat([]byte{1}, ed25519.SeedSize))
	if err := ValidateSelectRangeResult(t.Context(), req, rows, *signature, hex.EncodeToString(badKey.Public().(ed25519.PublicKey))); !errors.Is(err, ErrSelectRangeSignature) {
		t.Fatalf("validation with another backend key: %v", err)
	}
	for _, tc := range []struct {
		name string
		edit func(*SelectRequest, *SelectSeries, *RangeResult)
	}{
		{"window", func(r *SelectRequest, _ *SelectSeries, _ *RangeResult) { r.Range++ }},
		{"grid", func(_ *SelectRequest, s *SelectSeries, _ *RangeResult) { s.Samples[0].Timestamp++ }},
		{"bits", func(_ *SelectRequest, s *SelectSeries, _ *RangeResult) { s.Samples[0].Value = -4 }},
		{"labels", func(_ *SelectRequest, s *SelectSeries, _ *RangeResult) {
			s.Labels = labels.FromStrings("region", "east")
		}},
		{"counts", func(_ *SelectRequest, _ *SelectSeries, r *RangeResult) { r.Samples++ }},
		{"signature", func(_ *SelectRequest, _ *SelectSeries, r *RangeResult) { r.Signature = r.Signature[1:] }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			changed, stamp := rows[0], *signature
			changed.Samples = slices.Clone(changed.Samples)
			check := req
			tc.edit(&check, &changed, &stamp)
			if err := ValidateSelectRangeResult(t.Context(), check, []SelectSeries{changed}, stamp, pub); !errors.Is(err, ErrSelectRangeSignature) {
				t.Fatalf("validation err = %v", err)
			}
		})
	}
}

func TestRangeBatchDeclinesWithoutPartialRows(t *testing.T) {
	req := SelectRequest{Tenant: "demo", Start: -100, End: 20000, Mode: SelectWindow,
		EvalStart: 2, EvalEnd: 9, Range: 10, Step: 2, Func: "sum_over_time"}
	raw := []SelectSeries{
		{Labels: labels.FromStrings("region", "east"), Samples: []SelectSample{{Timestamp: 0, Value: 3}}},
		{Labels: labels.FromStrings("region", "west"), Samples: []SelectSample{{Timestamp: 0, Histogram: &histogramwire.Histogram{}}}},
	}
	for _, requested := range []SelectRequest{
		req,
		{Mode: SelectWindow, Start: -100, End: 20000, EvalStart: 2, EvalEnd: 20000, Range: 10, Step: 1, Func: "sum_over_time"},
		{Mode: SelectWindow, Start: -100, End: 20000, EvalStart: 2, EvalEnd: 9, Range: 10, Step: 2, Func: "quantile_over_time"},
	} {
		out, signed, err := EvaluateSelectRange(t.Context(), requested, raw)
		if out != nil || signed != nil || err != nil || raw[0].Samples[0].Value != 3 || raw[1].Samples[0].Histogram == nil {
			t.Fatalf("decline returned partial rows or modified fallback: %+v %+v %v", out, signed, err)
		}
	}
}

// spec: Evaluating 32 Prometheus sum ranges in one group takes at most 32 heap allocations.
func TestPerfGroupedRangeAllocations(t *testing.T) {
	req := SelectRequest{Start: 0, End: 32, Mode: SelectWindow, EvalStart: 1, EvalEnd: 32,
		Range: 1, Step: 1, Func: "sum_over_time", Aggregate: AggregateRequest{Op: AggregateSum, Start: 1, End: 32, Step: 1}}
	row := SelectSeries{Labels: labels.FromStrings("__name__", "metric")}
	for index := range 32 {
		row.Samples = append(row.Samples, SelectSample{Timestamp: int64(index + 1), Value: 2})
	}
	raw := []SelectSeries{row}
	out, _, err := EvaluateSelectRangeInProcess(t.Context(), req, raw)
	if err != nil || len(out) != 1 || len(out[0].Samples) != 32 {
		t.Fatalf("grouped range = %+v, error %v", out, err)
	}
	if allocs := testing.AllocsPerRun(30, func() { _, _, _ = EvaluateSelectRangeInProcess(t.Context(), req, raw) }); allocs > 32 {
		t.Fatalf("grouped ranges took %.0f allocations, want at most 32", allocs)
	}
}

func TestRangeBatchFloatOperations(t *testing.T) {
	negativeZero := math.Copysign(0, -1)
	nanA := math.Float64frombits(0x7ff800000000003a)
	nanB := math.Float64frombits(0x7ff800000000003b)
	for _, tc := range []struct {
		fn     string
		values []float64
		want   float64
	}{
		{"min_over_time", []float64{nanA, negativeZero, 0, 3}, negativeZero},
		{"max_over_time", []float64{nanA, negativeZero, 0, -3}, negativeZero},
		{"max_over_time", []float64{nanA, nanB}, nanB},
		{"sum_over_time", []float64{1e16, 1, -1e16}, 1},
		{"sum_over_time", []float64{1, math.Inf(1), 2}, math.Inf(1)},
		{"changes", []float64{nanA, nanB, negativeZero, 0, 2, 1}, 3},
		{"resets", []float64{nanA, 2, 1, 0, negativeZero, nanB, -1}, 2},
	} {
		t.Run(tc.fn, func(t *testing.T) {
			req := SelectRequest{Start: 0, End: 10, EvalStart: 10, EvalEnd: 10,
				Mode: SelectWindow, Range: 11, Func: tc.fn}
			var row SelectSeries
			for i, v := range tc.values {
				row.Samples = append(row.Samples, SelectSample{Timestamp: int64(i), Value: v})
			}
			out, result, err := EvaluateSelectRange(t.Context(), req, []SelectSeries{row})
			if err != nil || result == nil || result.Samples != int64(len(tc.values)) || len(out) != 1 ||
				len(out[0].Samples) != 1 || !sameRangePoint(out[0].Samples[0], SelectSample{Timestamp: 10, Value: tc.want}) {
				t.Fatalf("out = %+v, result = %+v, err = %v, want float bits %016x", out, result, err, math.Float64bits(tc.want))
			}
		})
	}
}
