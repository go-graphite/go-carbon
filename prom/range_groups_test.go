package prom

import (
	"crypto/ed25519"
	"encoding/hex"
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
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
