package prompart

import (
	"math"
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/value"
)

func TestFloatProbeMatchesPointSelect(t *testing.T) {
	const tenant = "tenant"
	name := prom.Name(tenant, []prom.Label{{Name: "__name__", Value: "request_count"}, {Name: "zone", Value: "a / b"}})
	superset := prom.Name(tenant, []prom.Label{{Name: "__name__", Value: "request_count"}, {Name: "extra", Value: "matchers also select this"}, {Name: "zone", Value: "a / b"}})
	stale := math.Float64frombits(value.StaleNaN)
	nan := math.Float64frombits(0x7ff8000000000034)
	negativeZero := math.Copysign(0, -1)

	for _, test := range []struct {
		name    string
		indexed bool
	}{{"unindexed", false}, {"indexed", true}} {
		t.Run(test.name, func(t *testing.T) {
			var opts ReaderOptions
			if test.indexed {
				opts = ReaderOptions{BlocksCacheBytes: 2 << 20, PostingsCacheBytes: 2 << 20}
			}
			r := NewFloatReader(opts)
			t.Cleanup(func() { _ = r.Close() })
			head := func(series ...prom.WriteSeries) FloatHead {
				t.Helper()
				h, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{tenant: series})
				if err != nil {
					t.Fatal(err)
				}
				return h
			}
			dir := filepath.Join(t.TempDir(), "seal")
			seal, err := PublishFloatSeal(t.Context(), dir, v2part.PartID{1}, 1, 1, head(
				prom.WriteSeries{Name: name, Data: []points.Point{
					{Timestamp: 10, Value: 7}, {Timestamp: 20, Value: stale}, {Timestamp: 30, Value: negativeZero},
					{Timestamp: 40, Value: nan}, {Timestamp: 50, Value: -3},
				}},
				prom.WriteSeries{Name: superset, Data: []points.Point{{Timestamp: 32, Value: 99}}},
			), test.indexed)
			if err != nil {
				t.Fatal(err)
			}
			r.InstallFloatSeal(seal, 0)
			r.AppendFloatHead(head(
				prom.WriteSeries{Name: name, Data: []points.Point{
					{Timestamp: 10, Value: 9}, {Timestamp: 20, Value: 11}, {Timestamp: 30, Value: 0},
					{Timestamp: 40, Value: stale}, {Timestamp: 60, Value: negativeZero},
				}},
			))
			r.AppendFloatHead(head(prom.WriteSeries{Name: name, Samples: []prom.SelectSample{
				{Timestamp: 50, Histogram: &histogramwire.Histogram{Timestamp: 50, Int: &histogram.Histogram{Count: 1, ZeroCount: 1}}},
				{Timestamp: 70, Value: nan},
			}}))

			times := []int64{9, 10, 20, 30, 32, 40, 50, 60, 65, 70, 71}
			var scratch FloatProbeScratch
			for _, name := range []string{name, superset, name} {
				hits, err := r.ProbeFloatSamples(t.Context(), tenant, name, times, false, &scratch)
				if err != nil {
					t.Fatal(err)
				}
				_, ls, err := prom.Parse(name)
				if err != nil {
					t.Fatal(err)
				}
				req := prom.SelectRequest{Tenant: tenant}
				for _, label := range ls {
					req.Matchers = append(req.Matchers, prom.Matcher{Name: label.Name, Value: label.Value, Type: "="})
				}
				for i, ts := range times {
					req.Start, req.End = ts, ts
					rows, err := r.Select(t.Context(), req)
					if err != nil {
						t.Fatal(err)
					}
					var want FloatProbeHit
					for _, row := range rows {
						if row.Labels.Len() == len(ls) && len(row.Samples) != 0 {
							point := row.Samples[0]
							want = FloatProbeHit{Value: point.Value, Present: true, Histogram: point.Histogram != nil}
							break
						}
					}
					got := hits[i]
					if got.Present != want.Present || got.Histogram != want.Histogram ||
						math.Float64bits(got.Value) != math.Float64bits(want.Value) {
						t.Errorf("%s at %d: probe=%+v (%x), Select=%+v (%x)", name, ts, got, math.Float64bits(got.Value), want, math.Float64bits(want.Value))
					}
				}
			}
		})
	}
}
