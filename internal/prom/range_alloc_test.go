package prom_test

import (
	"crypto/ed25519"
	"crypto/sha256"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
)

func TestRangeWireDifferential(t *testing.T) {
	// Pin the old evaluator's wire bytes, source counts and signatures with
	// a fixed key. Hash the bytes so NaN payloads, signed zero, ordering and
	// contributor runs are checked without a large binary fixture.
	const want = "ae99dad7c05ad66bf0f0000b1511d8d2404a959a081bcc9bd7a8c3bb1716cf04"
	rng := rand.New(rand.NewPCG(1234, 5678))
	key := ed25519.NewKeyFromSeed(make([]byte, ed25519.SeedSize))
	h := sha256.New()
	funcs := []string{"rate", "increase", "irate", "min_over_time", "max_over_time", "first_over_time", "last_over_time", "mad_over_time", "sum_over_time"}
	values := []float64{
		0, math.Copysign(0, -1), 0.1, 120, 1, 0.001, -2,
		math.Float64frombits(0x7ff800000000003a),
		math.Float64frombits(0x7ff800000000005f),
		math.Float64frombits(value.StaleNaN),
		math.Inf(1), math.Inf(-1),
	}
	var accepted, declined int
	for trial := range 180 {
		step, width := int64(rng.IntN(34)+1), int64(rng.IntN(37)+1)
		offset := int64(rng.IntN(800) - 400)
		first := 100 - offset
		last := first + int64(rng.IntN(30))*step
		end := last + int64(rng.IntN(int(step)))
		fn := funcs[trial%len(funcs)]
		op := publicprom.AggregateOp(trial % 5)
		req := publicprom.SelectRequest{Tenant: "demo", Start: first - width + 1, End: end,
			Mode: publicprom.SelectWindow, EvalStart: first, EvalEnd: end, Step: step, Range: width, Func: fn}
		if op != publicprom.AggregateNone {
			groupBy := []string{"rack", "__type__", "unused"}
			without := trial%2 == 0
			if without {
				groupBy = []string{"id", "__unit__"}
			}
			req.Aggregate = publicprom.AggregateRequest{Op: op, Start: first, End: last, Step: step, Grouping: groupBy, Without: without}
		}

		var input []publicprom.SelectSeries
		for i := range rng.IntN(35) + 2 {
			metric, id := "reads_total", fmt.Sprint(i)
			if i != 0 && trial%17 == 0 {
				// For non-metadata-preserving functions, these labels can
				// collapse to identical range outputs and force fallback.
				metric, id = fmt.Sprintf("other%d_total", i), "0"
			}
			row := publicprom.SelectSeries{Labels: labels.FromStrings(
				"__name__", metric, "__type__", "counter", "__unit__", "requests",
				"id", id, "rack", fmt.Sprint(rng.IntN(4)), "unused", "",
			)}
			for ts := first - width + 1; ts <= end; ts += int64(rng.IntN(7) + 1) {
				row.Samples = append(row.Samples, publicprom.SelectSample{Timestamp: ts, Value: values[rng.IntN(len(values))]})
			}
			if trial%13 == 0 && i == 0 {
				// Only stale points leave a group with metadata and no grid.
				for j := range row.Samples {
					row.Samples[j].Value = math.Float64frombits(value.StaleNaN)
				}
			}
			if trial%23 == 0 && i == 0 {
				row.Samples[0].StartTimestamp = 42
			}
			input = append(input, row)
		}
		slices.SortFunc(input, func(a, b publicprom.SelectSeries) int { return labels.Compare(a.Labels, b.Labels) })
		rows, counts, err := publicprom.EvaluateSelectRange(t.Context(), req, input)
		if err != nil {
			t.Fatal(err)
		}
		if counts == nil {
			if rows != nil {
				t.Fatalf("trial %d returned rows on decline", trial)
			}
			declined++
			fmt.Fprintf(h, "%d decline\n", trial)
			continue
		}
		accepted++
		sig, err := publicprom.SignSelectRangeResult(t.Context(), req, rows, *counts, key)
		if err != nil {
			t.Fatal(err)
		}
		if op != publicprom.AggregateNone {
			rows, err = prompart.SelectRangeXOR(t.Context(), rows)
			if err != nil {
				t.Fatal(err)
			}
		}
		version, err := promwire.ValidateSelectEncoding(t.Context(), rows, false)
		if err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(h, "%d %d %d %s\n", trial, counts.Series, counts.Samples, sig)
		if err := promwire.WriteSelectEncoding(t.Context(), h, rows, version); err != nil {
			t.Fatal(err)
		}
	}
	if accepted < 100 || declined == 0 {
		t.Fatalf("accepted %d and declined %d grids", accepted, declined)
	}
	if got := fmt.Sprintf("%x", h.Sum(nil)); got != want {
		t.Fatalf("range encoding and signature digest %s, want %s (%d accepted, %d declined)", got, want, accepted, declined)
	}
}
