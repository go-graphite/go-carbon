package v2daemon

import (
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
)

func TestPrometheusHeadLabelsMatchCanonicalReplay(t *testing.T) {
	for _, test := range []struct {
		name      string
		validated bool
	}{
		{name: "parse"},
		{name: "validated", validated: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			const tenant = "one.two"
			const tag = "a#:%/雪"
			const stale = 0x7ff0000000000002
			const negativeZero = 1 << 63
			const nan = 0x7ff800000000003a
			ctx := t.Context()
			checkpoint, resume := make(chan struct{}), make(chan struct{})
			var first, release sync.Once
			unblock := func() { release.Do(func() { close(resume) }) }

			cfg := PrometheusConfig{
				Path: t.TempDir(), SealInterval: time.Hour, SealMaxRows: 4, OutOfOrderWindow: time.Minute,
				checkpointStage: func(stage string) {
					if stage == "before-checkpoint" {
						first.Do(func() {
							close(checkpoint)
							<-resume
						})
					}
				},
			}
			open := func() *PrometheusStore {
				t.Helper()
				store, err := OpenPrometheusStore(ctx, cfg)
				require(t, err)
				t.Cleanup(func() {
					unblock()
					require(t, store.Close())
				})
				return store
			}

			key := labels.FromStrings("A", "first", "__name__", "_", "z", tag)
			name := prom.Name(tenant, []prom.Label{
				{Name: "z", Value: tag}, {Name: "A", Value: "first"}, {Name: "__name__", Value: "_"},
			})
			hint := prom.WriteLabels{}
			if test.validated {
				hint.Labels = key
			}
			point := func(ts int64, bits uint64) points.Point {
				return points.Point{Timestamp: ts, Value: math.Float64frombits(bits)}
			}
			write := func(store *PrometheusStore, rows ...prom.WriteSeries) {
				t.Helper()
				rejected, err := store.AppendPrometheus(ctx, tenant, rows)
				require(t, err)
				require(t, rejected)
			}
			query := func(store *PrometheusStore, metric string) []prom.SelectSeries {
				t.Helper()
				rows, err := store.Reader().Select(ctx, prom.SelectRequest{Tenant: tenant, Start: 0, End: 150,
					Matchers: []prom.Matcher{{Name: "__name__", Type: "=", Value: metric}}})
				require(t, err)
				return rows
			}
			check := func(store *PrometheusStore, want []points.Point, typed bool) {
				t.Helper()
				rows := query(store, "_")
				labelSets := []labels.Labels{key, labels.FromStrings("A", "second", "__name__", "_")}
				samples := [][]points.Point{want, {point(100, negativeZero)}}
				if typed {
					labelSets = append(labelSets, labels.FromStrings("A", "third", "__name__", "_"))
					samples = append(samples, []points.Point{point(150, stale)})
				}
				if len(rows) != len(labelSets) {
					t.Fatalf("float rows = %+v, want labels %v", rows, labelSets)
				}
				for i, row := range rows {
					if !labels.Equal(row.Labels, labelSets[i]) ||
						!slices.EqualFunc(row.Samples, samples[i], func(got prom.SelectSample, want points.Point) bool {
							return got.Timestamp == want.Timestamp && math.Float64bits(got.Value) == math.Float64bits(want.Value)
						}) {
						t.Fatalf("row %d = %+v, want %v with %v", i, row, labelSets[i], samples[i])
					}
				}
				if typed {
					rows = query(store, "duration")
					if len(rows) != 1 || !labels.Equal(rows[0].Labels, labels.FromStrings("__name__", "duration")) ||
						len(rows[0].Samples) != 1 || rows[0].Samples[0].Timestamp != 130 {
						t.Fatalf("typed rows = %+v", rows)
					}
					h := rows[0].Samples[0].Histogram
					if h == nil || h.Int == nil || h.Int.Count != 3 || math.Float64bits(h.Int.Sum) != negativeZero {
						t.Fatalf("typed sample = %+v", h)
					}
				}
			}

			store := open()
			write(store,
				prom.WriteSeries{Name: name, Data: []points.Point{point(100, negativeZero), point(120, stale)}},
				prom.WriteSeries{Name: name, HeadLabels: hint, Data: []points.Point{point(120, stale), point(140, nan)}},
				prom.WriteSeries{Name: prom.Name(tenant, []prom.Label{
					{Name: "__name__", Value: "_"}, {Name: "A", Value: "second"},
				}), Data: []points.Point{point(100, negativeZero)}},
			)
			firstRows := []points.Point{point(100, negativeZero), point(120, stale), point(140, nan)}
			check(store, firstRows, false)
			select {
			case <-checkpoint:
			case <-time.After(time.Second):
				t.Fatal("seal did not reach its checkpoint")
			}
			// A legacy alias still decodes a lower-case escape in the metric.
			alias := strings.Replace(prom.Name(tenant, []prom.Label{
				{Name: "__name__", Value: "_"}, {Name: "A", Value: "third"},
			}), "%5F", "%5f", 1)
			write(store,
				prom.WriteSeries{Name: name, HeadLabels: hint, Data: []points.Point{point(110, negativeZero), point(110, nan)}},
				prom.WriteSeries{Name: alias, Data: []points.Point{point(150, stale)}},
				prom.WriteSeries{
					Name: string(prom.AppendValidatedName(nil, tenant, "duration", nil)),
					Samples: []prom.SelectSample{{Timestamp: 130, Histogram: &histogramwire.Histogram{
						Timestamp: 130, Int: &histogram.Histogram{Count: 3, ZeroCount: 3, Sum: math.Float64frombits(negativeZero)},
					}}},
				},
			)
			want := []points.Point{point(100, negativeZero), point(110, negativeZero), point(120, stale), point(140, nan)}
			check(store, want, true)
			unblock()
			require(t, store.Close())

			cfg.checkpointStage = nil
			store = open()
			check(store, want, true)
			require(t, store.Close())
			require(t, os.RemoveAll(store.parts))
			check(open(), want, true)
		})
	}
}
