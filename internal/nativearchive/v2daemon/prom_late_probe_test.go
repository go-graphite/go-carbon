package v2daemon

import (
	"fmt"
	"math"
	"path/filepath"
	"reflect"
	"slices"
	"strings"

	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/value"
)

func TestPromLateProbeMatchesPointAdmission(t *testing.T) {
	const tenant = "tenant"
	name := prom.Name(tenant, []prom.Label{{Name: "__name__", Value: "metric"}})
	nan := math.Float64frombits(0x7ff8000000000004)
	stale := math.Float64frombits(value.StaleNaN)
	minusZero := math.Copysign(0, -1)
	type exactPoint struct {
		time int64
		bits uint64
	}
	type result struct {
		reject      string
		ingested    int
		late        []int64
		admitted    []exactPoint
		readback    []exactPoint
		headChanges []byte
		latest      exactPoint
	}
	for _, archive := range []bool{false, true} {
		t.Run(fmt.Sprintf("archive=%t", archive), func(t *testing.T) {
			for _, test := range []struct {
				name    string
				minimum int64
				input   []points.Point
				wantErr string
			}{
				{"latest bits and conflicting zero", 0, []points.Point{
					{Timestamp: 100, Value: minusZero}, {Timestamp: 100}, {Timestamp: 29, Value: nan}, {Timestamp: 30, Value: stale},
				}, "sample-duplicate-timestamp"},
				{"out of window before late and in order", 60, []points.Point{
					{Timestamp: 4, Value: 11}, {Timestamp: 39, Value: 4}, {Timestamp: 101, Value: stale},
					{Timestamp: 101, Value: stale}, {Timestamp: 20, Value: 4}, {Timestamp: 35, Value: nan},
					{Timestamp: 35, Value: 5}, {Timestamp: 25, Value: 5}, {Timestamp: 5, Value: 2},
				}, "sample-timestamp-too-old"},
				{"above the series max below the floor", 140, []points.Point{
					{Timestamp: 110, Value: nan}, {Timestamp: 110, Value: 9}, {Timestamp: 115, Value: minusZero},
					{Timestamp: 145, Value: 3}, {Timestamp: 130, Value: 7}, {Timestamp: 144, Value: 6},
				}, ""},
			} {
				t.Run(test.name, func(t *testing.T) {
					run := func(batched bool) result {
						t.Helper()
						p := &PrometheusStore{
							reader: prompart.NewFloatReader(prompart.ReaderOptions{}),
							window: time.Minute,
							latest: promLatest{tokens: make(map[string]uint64), points: make(map[string]promLatestPoint)},
						}
						t.Cleanup(func() { _ = p.reader.Close() })
						if archive {
							p.archive.policy, p.archive.format = new(PrometheusArchivePolicy), true
						}
						head := func(data []points.Point) prompart.FloatHead {
							t.Helper()
							h, _, err := p.preparePrometheusHead(map[string][]prom.WriteSeries{tenant: {{Name: name, Data: data}}})
							if err != nil {
								t.Fatal(err)
							}
							return h
						}
						h := head([]points.Point{{Timestamp: 20, Value: 3}, {Timestamp: 25, Value: 7}, {Timestamp: 30, Value: stale}})
						seal, err := prompart.PublishFloatSeal(t.Context(), filepath.Join(t.TempDir(), "seal"), v2part.PartID{1}, 1, 1, h, false)
						if err != nil {
							t.Fatal(err)
						}
						p.reader.InstallFloatSeal(seal, 0)
						p.reader.AppendFloatHead(head([]points.Point{
							{Timestamp: 20, Value: 2}, {Timestamp: 30, Value: nan}, {Timestamp: 39, Value: 3}, {Timestamp: 100, Value: minusZero},
						}))
						key := p.latest.encode(name)
						p.latest.setPoint(key, promLatestPoint{Point: points.Point{Timestamp: 100, Value: minusZero}})
						previous := p.latest.points[string(key)]
						a := promHeadAdmission{
							tenant: tenant, minimum: test.minimum, cutoff: 5, head: &promHeadCensus{},
							receipt:  p.latest.receiptBatch(tenant, 1),
							accepted: &promAcceptedPoints{points: map[string][]points.Point{name: {{Timestamp: 35, Value: stale}}}},
						}
						if batched {
							a.lateProbe = new(promLateProbe)
						}
						err = p.appendPromSeries(&a, prom.WriteSeries{Name: name, Data: slices.Clone(test.input)}, key, previous, true)
						if err != nil {
							t.Fatal(err)
						}
						got := result{ingested: a.ingested, headChanges: a.headChanges}
						if a.rejected != nil {
							got.reject = a.rejected.Error()
						}
						last := p.latest.points[string(key)]
						got.latest = exactPoint{last.Timestamp, math.Float64bits(last.Value)}
						if len(a.batch) != 0 {
							got.late = slices.Collect(a.batch[0].Late.Timestamps())
							for _, pt := range a.batch[0].Data {
								got.admitted = append(got.admitted, exactPoint{pt.Timestamp, math.Float64bits(pt.Value)})
							}
							updated, _, err := p.preparePrometheusHead(map[string][]prom.WriteSeries{tenant: a.batch})
							if err != nil {
								t.Fatal(err)
							}
							p.reader.AppendFloatHead(updated)
						}
						rows, err := p.reader.Select(t.Context(), prom.SelectRequest{
							Tenant: tenant, Start: 0, End: 150,
							Matchers: []prom.Matcher{{Name: "__name__", Value: "metric", Type: "="}},
						})
						if err != nil || len(rows) != 1 {
							t.Fatalf("readback = %v, %v", rows, err)
						}
						for _, pt := range rows[0].Samples {
							got.readback = append(got.readback, exactPoint{pt.Timestamp, math.Float64bits(pt.Value)})
						}
						return got
					}
					legacy, batched := run(false), run(true)
					if (test.wantErr == "" && legacy.reject != "") ||
						(test.wantErr != "" && !strings.Contains(legacy.reject, test.wantErr)) {
						t.Fatalf("legacy rejection %q, want %q", legacy.reject, test.wantErr)
					}
					if !reflect.DeepEqual(batched, legacy) {
						t.Fatalf("batch = %+v\npoint = %+v", batched, legacy)
					}
				})
			}
		})
	}
}
