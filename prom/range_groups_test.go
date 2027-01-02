package prom

import (
	"bytes"
	"crypto/ed25519"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

func TestRangeGroupsDifferential(t *testing.T) {
	negZero := math.Copysign(0, -1)
	nan := math.Float64frombits(0x7ff800000000003a)
	stale := math.Float64frombits(value.StaleNaN)
	input := func(id, room string, points ...SelectSample) SelectSeries {
		return SelectSeries{Labels: labels.FromStrings("__name__", "demo_total", "id", id, "room", room), Samples: points}
	}
	raw := []SelectSeries{
		input("a", "west", SelectSample{Timestamp: 0, Value: 12}, SelectSample{Timestamp: 3, Value: negZero},
			SelectSample{Timestamp: 7, Value: stale}, SelectSample{Timestamp: 12, Value: 4}),
		input("b", "east", SelectSample{Timestamp: 1, Value: nan}, SelectSample{Timestamp: 14, Value: negZero}),
		input("c", "west", SelectSample{Timestamp: 8, Value: 2}, SelectSample{Timestamp: 11, Value: 3}),
		input("d", "south", SelectSample{Timestamp: 8, Value: stale}),
	}
	for _, spec := range []AggregateRequest{
		{Op: AggregateMin, Grouping: []string{"room"}},
		{Op: AggregateMax, Without: true, Grouping: []string{"id"}},
		{Op: AggregateSum, Grouping: []string{"room"}},
		{Op: AggregateCount, Grouping: []string{"room"}},
	} {
		// Query evaluation uses offset 10 ms. The wire grid is shifted
		// into selector time. An unrelated lookback cannot fill empty steps.
		const offset = 10
		spec.Start, spec.End, spec.Step, spec.Lookback = 3, 18, 3, 5000
		req := SelectRequest{Tenant: "demo", Start: -2, End: 18, Mode: SelectWindow,
			EvalStart: 3, EvalEnd: 18, Step: 3, Range: 5, Func: "last_over_time", Aggregate: spec}
		got, result, err := EvaluateSelectRange(t.Context(), req, raw)
		if err != nil || result == nil || result.Series != 4 || result.Samples != 9 || len(got) != 3 {
			t.Fatalf("op %d: rows=%+v counts=%+v err=%v", spec.Op, got, result, err)
		}
		for rowIndex, room := range []string{"east", "west", "south"} {
			row := got[rowIndex]
			if row.Labels.Get("room") != room || row.Labels.Len() != 1 {
				t.Fatalf("op %d: group order or labels: %+v", spec.Op, got)
			}
			var want []SelectSample
			var lastSources []uint32
			for at := req.EvalStart + offset; at <= req.EvalEnd+offset; at += req.Step {
				var selected []float64
				var last uint32
				for i, input := range raw {
					if input.Labels.Get("room") != room {
						continue
					}
					// This is the local last_over_time model. Search backwards
					// independently on each step and use (at-offset-range, at-offset].
					for j := len(input.Samples) - 1; j >= 0; j-- {
						p := input.Samples[j]
						if p.Timestamp > at-offset || value.IsStaleNaN(p.Value) {
							continue
						}
						if p.Timestamp > at-offset-req.Range {
							selected = append(selected, p.Value)
							last = uint32(i + 1)
						}
						break
					}
				}
				if len(selected) == 0 {
					continue
				}
				f := selected[0]
				switch spec.Op {
				case AggregateCount:
					f = float64(len(selected))
				case AggregateSum:
					f = 0
					for _, v := range selected {
						f += v
					}
				default:
					for _, v := range selected[1:] {
						if math.IsNaN(f) || spec.Op == AggregateMin && v < f || spec.Op == AggregateMax && v > f {
							f = v
						}
					}
				}
				want = append(want, SelectSample{Timestamp: at - offset, Value: f})
				lastSources = append(lastSources, last)
			}
			if !slices.EqualFunc(want, row.Samples, sameRangePoint) {
				t.Fatalf("op %d, group %s: points %+v, want %+v", spec.Op, room, row.Samples, want)
			}
			var expanded []uint32
			for i := 0; i < len(row.RangeOrder); i += 2 {
				for range row.RangeOrder[i+1] {
					expanded = append(expanded, row.RangeOrder[i])
				}
			}
			if !slices.Equal(expanded, lastSources) ||
				!validRangeOrder(row.RangeOrder, true, len(row.Samples), result.Series) {
				t.Fatalf("op %d, group %s: order %v expands to %v, want %v", spec.Op, room, row.RangeOrder, expanded, lastSources)
			}
		}

		// Change an ordinal that is still in bounds. Verification must
		// reject it, as well as a swap of two distinct valid group frames.
		key := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
		pub := hex.EncodeToString(key.Public().(ed25519.PublicKey))
		result.Signature, err = SignSelectRangeResult(t.Context(), req, got, *result, key)
		if err != nil {
			t.Fatal(err)
		}
		if err = ValidateSelectRangeResult(t.Context(), req, got, *result, pub); err != nil {
			t.Fatal(err)
		}
		order := got[0].RangeOrder
		got[0].RangeOrder = slices.Clone(order)
		got[0].RangeOrder[0] = 3
		if err = ValidateSelectRangeResult(t.Context(), req, got, *result, pub); !errors.Is(err, ErrSelectRangeSignature) {
			t.Fatalf("modified contributor passed signature verification: %v", err)
		}
		got[0].RangeOrder = order
		got[0], got[1] = got[1], got[0]
		if err = ValidateSelectRangeResult(t.Context(), req, got, *result, pub); !errors.Is(err, ErrSelectRangeSignature) {
			t.Fatalf("modified group order passed signature verification: %v", err)
		}
	}
}

func TestRangeGroupsDeclineDuplicateOutputs(t *testing.T) {
	req := SelectRequest{Tenant: "demo", Start: 0, End: 100, Mode: SelectWindow,
		EvalStart: 50, EvalEnd: 100, Step: 50, Range: 25, Func: "max_over_time",
		Aggregate: AggregateRequest{Op: AggregateCount, Start: 50, End: 100, Step: 50}}
	rows := []SelectSeries{
		{Labels: labels.FromStrings("__name__", "demo_a", "room", "west"), Samples: []SelectSample{{Timestamp: 50, Value: 1}}},
		{Labels: labels.FromStrings("__name__", "demo_b", "room", "west"), Samples: []SelectSample{{Timestamp: 100, Value: 2}}},
	}
	got, counts, err := EvaluateSelectRange(t.Context(), req, rows)
	if got != nil || counts != nil || err != nil {
		t.Fatalf("duplicate range labels should fall back, got %+v %+v %v", got, counts, err)
	}
}

// spec: A flat grouped extrema Select returns each compact group in 1 XOR chunk with no dense sample slice.
func TestPerfRangeGroupsCompactExtremaMatchesDense(t *testing.T) {
	makeRow := func(id, room string, samples ...SelectSample) SelectSeries {
		return SelectSeries{Labels: labels.FromStrings("__name__", "demo", "id", id, "room", room), Samples: samples}
	}
	points := func(first, last, step int64, f float64) []SelectSample {
		var result []SelectSample
		for ts := first; ts <= last; ts += step {
			result = append(result, SelectSample{Timestamp: ts, Value: f})
		}
		return result
	}
	negZero := math.Copysign(0, -1)
	nan := math.Float64frombits(0x7ff800000000003a)
	stale := math.Float64frombits(value.StaleNaN)
	raw := []SelectSeries{
		makeRow("a", "solo", points(-7, 77, 12, negZero)...),
		makeRow("b", "overlap", points(102, 150, 12, 1)...),
		makeRow("c", "overlap", points(117, 153, 12, 2)...),
		makeRow("d", "mixed", points(1, 25, 12, math.Inf(1))...),
		makeRow("e", "mixed", SelectSample{Timestamp: 4, Value: 3}, SelectSample{Timestamp: 7, Value: -3}),
		makeRow("f", "gaps", SelectSample{Timestamp: 15, Value: 7}, SelectSample{Timestamp: 24, Value: stale},
			SelectSample{Timestamp: 48, Value: 7}),
		makeRow("g", "nan", points(20, 44, 12, nan)...),
		makeRow("h", "empty", SelectSample{Timestamp: 26, Value: stale}),
		makeRow("i", "solo", SelectSample{Timestamp: 30, Value: stale}), // Moves the group without contributing.
		makeRow("j", "full", points(-7, 155, 12, 4)...),
	}
	ctx := t.Context()
	for _, fn := range []string{"min_over_time", "max_over_time"} {
		t.Run(fn, func(t *testing.T) {
			spec := AggregateRequest{Op: AggregateSum, Start: 2, End: 155, Step: 2,
				Grouping: []string{"room"}, Lookback: 1}
			req := SelectRequest{Tenant: "demo", Start: -9, End: 155, Mode: SelectWindow,
				EvalStart: 2, EvalEnd: 155, Step: 2, Range: 12, Func: fn, Aggregate: spec}
			windows, ok := rangeWindows(req)
			if !ok {
				t.Fatal("invalid fixture window")
			}
			req.Aggregate.End = windows.end
			spec.End = windows.end
			agg, err := NewAggregator(spec)
			if err != nil {
				t.Fatal(err)
			}
			dense := rangeGroups{agg: agg, builder: labels.NewScratchBuilder(0)}
			eval := rangeEvaluator{windows: windows, fn: fn, simple: rangeFunction(fn)}
			var rawSamples int64
			for i, row := range raw {
				rawSamples += int64(len(row.Samples))
				samples, ok := eval.add(ctx, row.Labels, row.Samples, nil)
				if !ok || !dense.add(row.Labels, samples, constantRangeSpan{}, uint32(i+1)) {
					t.Fatalf("dense path declined row %d", i)
				}
			}
			want, ok := dense.result(ctx)
			if !ok {
				t.Fatal("dense result declined")
			}
			got, counts, err := EvaluateSelectRange(ctx, req, raw)
			if err != nil || counts == nil || counts.Series != int64(len(raw)) || counts.Samples != rawSamples {
				t.Fatalf("compact path returned counts %+v, error %v", counts, err)
			}
			if len(got) != len(want) {
				t.Fatalf("got %d groups, want %d", len(got), len(want))
			}
			for i, row := range want {
				if !labels.Equal(got[i].Labels, row.Labels) || !slices.Equal(got[i].RangeOrder, row.RangeOrder) ||
					!slices.EqualFunc(got[i].Samples, row.Samples, sameRangePoint) {
					t.Fatalf("group %d: compact %+v, dense %+v", i, got[i], row)
				}
			}
			typed, typedCounts, err := EvaluateSelectRangeInProcess(ctx, req, raw)
			if err != nil || typedCounts == nil || typedCounts.Series != counts.Series || typedCounts.Samples != counts.Samples || len(typed) != len(want) {
				t.Fatalf("typed path returned %d groups, counts %+v, error %v", len(typed), typedCounts, err)
			}
			for i, row := range typed {
				ref := want[i]
				if !labels.Equal(row.Labels, ref.Labels) || !slices.Equal(row.RangeOrder, ref.RangeOrder) {
					t.Fatalf("group %d: typed labels or runs differ from dense result", i)
				}
				if row.Labels.Get("room") != "full" {
					if len(row.XORChunks) != 0 || !slices.EqualFunc(row.Samples, ref.Samples, sameRangePoint) {
						t.Fatalf("group %d: expected the ordinary samples", i)
					}
					continue
				}
				if len(row.Samples) != 0 {
					t.Fatal("full group contains both sample representations")
				}
				chunk := chunkenc.NewXORChunk()
				app, err := chunk.Appender()
				if err != nil {
					t.Fatal(err)
				}
				for _, sample := range ref.Samples {
					app.Append(0, sample.Timestamp, sample.Value)
				}
				size, n := binary.Uvarint(row.XORChunks)
				if n <= 0 || size != uint64(len(row.XORChunks)-n) || !bytes.Equal(row.XORChunks[n:], chunk.Bytes()) {
					t.Fatal("constant frame differs from encoding every reference point")
				}
			}
			eval.compactExtrema = true
			for i, row := range raw {
				_, ok := eval.add(ctx, row.Labels, row.Samples, nil)
				span := eval.constant
				if !ok || (span.start < span.end) != (i < 4 || i == len(raw)-1) {
					t.Fatalf("row %d: compact span %+v, accepted %t", i, span, ok)
				}
			}
		})
	}
}

// spec: A flat grouped increase Select returns its 80 evaluation points in 1 XOR chunk instead of a dense sample slice.
func TestPerfRangeGroupsCompactIncreaseMatchesDense(t *testing.T) {
	row := func(id, room string, points ...SelectSample) SelectSeries {
		return SelectSeries{Labels: labels.FromStrings(labels.MetricName, "requests", "id", id, "room", room),
			Samples: points}
	}
	flat := func(first, last, step int64, v float64) []SelectSample {
		var points []SelectSample
		for at := first; at <= last; at += step {
			points = append(points, SelectSample{Timestamp: at, Value: v})
		}
		return points
	}
	negativeZero := math.Copysign(0, -1)
	raw := []SelectSeries{
		row("a", "full", flat(-4, 160, 4, 12)...),
		row("b", "full", flat(-8, 160, 4, negativeZero)...),
		row("c", "mixed", flat(12, 72, 4, 5)...),
		row("d", "mixed", flat(20, 84, 4, 7)...),
		row("e", "mixed", SelectSample{Timestamp: 6, Value: 12}, SelectSample{Timestamp: 8, Value: 1}),
		row("f", "gaps", SelectSample{Timestamp: 6, Value: 8}, SelectSample{Timestamp: 8, Value: 8},
			SelectSample{Timestamp: 27, Value: math.Float64frombits(value.StaleNaN)},
			SelectSample{Timestamp: 42, Value: 8}, SelectSample{Timestamp: 46, Value: 8}),
		row("g", "empty", SelectSample{Timestamp: 20, Value: 6}),
		row("h", "clipped", flat(-8, 36, 4, 9)...),
	}
	req := SelectRequest{
		Tenant: "demo", Start: -9, End: 160, Mode: SelectWindow,
		EvalStart: 2, EvalEnd: 160, Step: 2, Range: 12, Func: "increase", RangeRateInfo: true,
		Matchers:  []Matcher{{Name: labels.MetricName, Value: "requests", Type: "="}},
		Aggregate: AggregateRequest{Op: AggregateSum, Start: 2, End: 160, Step: 2, Grouping: []string{"room"}},
	}
	ctx := t.Context()
	want, wantCounts, err := EvaluateSelectRange(ctx, req, raw)
	if err != nil || wantCounts == nil || !slices.Equal(wantCounts.RateInfoNames, []string{"requests"}) {
		t.Fatalf("dense result returned counts %+v, error %v", wantCounts, err)
	}
	got, counts, err := EvaluateSelectRangeInProcess(ctx, req, raw)
	if err != nil || counts == nil || len(got) != len(want) ||
		counts.Series != wantCounts.Series || counts.Samples != wantCounts.Samples ||
		!slices.Equal(counts.RateInfoNames, wantCounts.RateInfoNames) {
		t.Fatalf("typed result returned %d groups, counts %+v, error %v", len(got), counts, err)
	}
	for i, ref := range want {
		if !labels.Equal(ref.Labels, got[i].Labels) || !slices.Equal(ref.RangeOrder, got[i].RangeOrder) {
			t.Fatalf("row %d: different labels or contributor runs", i)
		}
		if ref.Labels.Get("room") != "full" {
			if len(got[i].XORChunks) != 0 || !slices.EqualFunc(ref.Samples, got[i].Samples, sameRangePoint) {
				t.Fatalf("row %d: different ordinary samples", i)
			}
			continue
		}
		xor := chunkenc.NewXORChunk()
		app, err := xor.Appender()
		if err != nil {
			t.Fatal(err)
		}
		for _, point := range ref.Samples {
			app.Append(0, point.Timestamp, point.Value)
		}
		size, n := binary.Uvarint(got[i].XORChunks)
		if len(got[i].Samples) != 0 || n <= 0 || size != uint64(len(got[i].XORChunks)-n) ||
			!bytes.Equal(got[i].XORChunks[n:], xor.Bytes()) {
			t.Fatal("full group must use the same XOR frame as the dense values")
		}
	}
	windows, ok := rangeWindows(req)
	if !ok {
		t.Fatal("invalid fixture window")
	}
	dense := rangeEvaluator{windows: windows, fn: req.Func, rateInfo: true}
	compact := rangeEvaluator{windows: windows, fn: req.Func, rateInfo: true, compactIncrease: true}
	for i, input := range raw {
		want, denseOK := dense.add(ctx, input.Labels, input.Samples, nil)
		got, compactOK := compact.add(ctx, input.Labels, input.Samples, nil)
		span := compact.constant
		if !denseOK || !compactOK || dense.work != compact.work {
			t.Fatalf("series %d: accepted %t/%t, work %d/%d", i, denseOK, compactOK, dense.work, compact.work)
		}
		if i == 4 || i == 5 || i == 6 {
			if span.start != span.end || !slices.EqualFunc(want, got, sameRangePoint) {
				t.Fatalf("series %d: changing, gapped, or singleton input must use the dense result", i)
			}
			continue
		}
		if len(got) != 0 || span.end-span.start != uint32(len(want)) {
			t.Fatalf("series %d: expected span %+v to cover %d samples", i, span, len(want))
		}
		for j, point := range want {
			at := windows.start + int64(span.start+uint32(j))*windows.step
			if point.Timestamp != at || math.Float64bits(point.Value) != math.Float64bits(span.value) {
				t.Fatalf("series %d step %d: different constant value or timestamp", i, j)
			}
		}
	}
}

// spec: Two overlapping zero-increase runs covering 100 evaluation cells keep 0 dense group cells before encoding.
func TestPerfRangeGroupsOverlayZeroRuns(t *testing.T) {
	spec := AggregateRequest{Op: AggregateSum, Start: 0, End: 99, Step: 1, Lookback: 1, Grouping: []string{"room"}}
	agg, err := NewAggregator(spec)
	if err != nil {
		t.Fatal(err)
	}
	defer agg.Release()
	groups := rangeGroups{agg: agg, builder: labels.NewScratchBuilder(2), compact: true, compactIncrease: true}
	for ordinal, span := range []constantRangeSpan{{start: 0, end: 100}, {start: 30, end: 65}} {
		if !groups.add(labels.FromStrings("id", string(rune('a'+ordinal)), "room", "shared"), nil, span, uint32(ordinal+1)) {
			t.Fatalf("declined contributor %d", ordinal)
		}
	}
	if len(agg.groups) != 1 || agg.cells != 100 || len(agg.groups[0].cells) != 0 {
		t.Fatalf("groups=%d charged cells=%d, want 1 group and 100 charged but no dense cells", len(agg.groups), agg.cells)
	}
}

// spec: A constant 256-point in-process extrema group retains at most 128 encoded bytes and no typed sample backing array.
func TestPerfInProcessConstantExtremaBytes(t *testing.T) {
	const steps = 256
	const start = 1
	raw := []SelectSeries{{Labels: labels.FromStrings("__name__", "metric"), Samples: []SelectSample{{Timestamp: start, Value: 5}}}}
	request := SelectRequest{Tenant: "one", Start: 0, End: steps, Mode: SelectWindow,
		EvalStart: start, EvalEnd: steps, Range: steps + 1, Step: 1, Func: "max_over_time",
		Aggregate: AggregateRequest{Op: AggregateSum, Start: start, End: steps, Step: 1}}
	rows, result, err := EvaluateSelectRangeInProcess(t.Context(), request, raw)
	if err != nil || result == nil || len(rows) != 1 {
		t.Fatalf("in-process extrema result = %v, counts = %v, error = %v", rows, result, err)
	}
	row := rows[0]
	if cap(row.Samples) != 0 || len(row.XORChunks) == 0 || len(row.XORChunks) > 128 {
		t.Fatalf("sample slots = %d, encoded bytes = %d", cap(row.Samples), len(row.XORChunks))
	}
	_, offset := binary.Uvarint(row.XORChunks)
	if offset <= 0 {
		t.Fatal("missing XOR chunk length")
	}
	chunk, err := chunkenc.FromData(chunkenc.EncXOR, row.XORChunks[offset:])
	if err != nil || chunk.NumSamples() != steps {
		t.Fatalf("expected %d encoded points: %v", steps, err)
	}
}

func TestRangeGroupsOverlayZeroRunsMatchesDense(t *testing.T) {
	cases := []struct {
		name  string
		spans [][2]uint32
		xor   bool
		dense bool
	}{
		{name: "overlap", spans: [][2]uint32{{0, 100}, {30, 65}}, xor: true},
		{name: "extends", spans: [][2]uint32{{20, 100}, {0, 80}}, xor: true},
		{name: "disjoint", spans: [][2]uint32{{0, 30}, {45, 100}}},
		{name: "fills gap", spans: [][2]uint32{{0, 30}, {45, 100}, {20, 55}}, xor: true},
		{name: "dense fallback", spans: [][2]uint32{{0, 100}, {20, 30}, {50, 60}}, xor: true, dense: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := AggregateRequest{
				Op: AggregateSum, Start: -20, End: 178, Step: 2, Lookback: 1,
				Grouping: []string{"room"},
			}
			reference, err := NewAggregator(spec)
			if err != nil {
				t.Fatal(err)
			}
			defer reference.Release()
			candidate, err := NewAggregator(spec)
			if err != nil {
				t.Fatal(err)
			}
			defer candidate.Release()
			dense := rangeGroups{agg: reference, builder: labels.NewScratchBuilder(2)}
			compact := rangeGroups{agg: candidate, builder: labels.NewScratchBuilder(2), compact: true, compactIncrease: true}
			for i, span := range tc.spans {
				ls := labels.FromStrings("id", string(rune('a'+i)), "room", "shared")
				samples := make([]SelectSample, span[1]-span[0])
				for j := range samples {
					samples[j].Timestamp = spec.Start + (int64(span[0])+int64(j))*spec.Step
				}
				source := uint32(i + 1)
				if !dense.add(ls, samples, constantRangeSpan{}, source) ||
					!compact.add(ls, nil, constantRangeSpan{start: span[0], end: span[1]}, source) {
					t.Fatalf("declined contributor %d", i)
				}
			}
			if got := candidate.groups[0].cells != nil; got != tc.dense || candidate.cells != reference.cells {
				t.Fatalf("dense %t, want %t; charged %d, want %d", got, tc.dense, candidate.cells, reference.cells)
			}
			want, wantOK := dense.result(t.Context())
			got, gotOK := compact.result(t.Context())
			if !wantOK || !gotOK || len(want) != 1 || len(got) != 1 {
				t.Fatalf("dense/compact result %d/%d ok %t/%t", len(want), len(got), wantOK, gotOK)
			}
			ref, row := want[0], got[0]
			if !labels.Equal(ref.Labels, row.Labels) || !slices.Equal(ref.RangeOrder, row.RangeOrder) {
				t.Fatalf("group or contributor order changed: want %v, got %v", ref.RangeOrder, row.RangeOrder)
			}
			if !tc.xor {
				if len(row.XORChunks) != 0 || !slices.EqualFunc(ref.Samples, row.Samples, sameRangePoint) {
					t.Fatal("dense result differs")
				}
				return
			}
			chunk := chunkenc.NewXORChunk()
			app, err := chunk.Appender()
			if err != nil {
				t.Fatal(err)
			}
			for _, point := range ref.Samples {
				app.Append(0, point.Timestamp, point.Value)
			}
			size, n := binary.Uvarint(row.XORChunks)
			if len(row.Samples) != 0 || n <= 0 || size != uint64(len(row.XORChunks)-n) ||
				!bytes.Equal(row.XORChunks[n:], chunk.Bytes()) {
				t.Fatal("compact result differs")
			}
		})
	}
}
