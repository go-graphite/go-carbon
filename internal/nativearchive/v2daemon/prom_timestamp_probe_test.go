package v2daemon

import (
	"cmp"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/value"
)

func TestPromTimestampAdmissionMatchesScan(t *testing.T) {
	const tenant = "tenant"
	names := [3]string{
		string(prom.AppendValidatedName(nil, tenant, "first", nil)),
		string(prom.AppendValidatedName(nil, tenant, "second", nil)),
		string(prom.AppendValidatedName(nil, tenant, "third", nil)),
	}
	reader := prompart.NewFloatReader(prompart.ReaderOptions{})
	t.Cleanup(func() { _ = reader.Close() })
	for _, window := range []time.Duration{0, time.Minute} {
		for seed := range int64(32) {
			random := rand.New(rand.NewSource(seed))
			p := &PrometheusStore{
				reader: reader, window: window,
				latest: promLatest{tokens: make(map[string]uint64), points: make(map[string]promLatestPoint)},
			}
			accepted := promAcceptedPoints{points: make(map[string][]points.Point)}
			scanned := make(map[string][]int64)
			last := make(map[string]prom.SelectSample)
			head := &promHeadCensus{}
			for request := range 3 {
				a := promHeadAdmission{
					tenant: tenant, minimum: int64(220 + 15*request), cutoff: int64(100 + request),
					head: head, lateProbe: new(promLateProbe), accepted: &accepted,
				}
				var wantRejected error
				for entry := range 12 {
					name := names[entry%len(names)]
					typed := (request+entry+int(seed))%2 == 0
					input := make([]prom.SelectSample, 70)
					for i := range input {
						var ts int64
						switch entry % 4 {
						case 0:
							ts = a.cutoff + int64(i)
						case 1:
							ts = a.minimum + 20 - int64(i)
						case 2:
							ts = a.minimum + int64(i/2)
						default:
							ts = a.cutoff - 1 + random.Int63n(230)
						}
						bits := [...]uint64{0, 1 << 63, 0x7ff8000000000004, value.StaleNaN, math.Float64bits(2)}
						input[i] = prom.SelectSample{Timestamp: ts, Value: math.Float64frombits(bits[random.Intn(len(bits))])}
						if typed && i%5 == 0 {
							input[i].Histogram = &histogramwire.Histogram{
								Timestamp: ts, Int: &histogram.Histogram{Count: 1, ZeroCount: 1},
							}
						}
					}
					// Hit an earlier entry under the same name, after larger
					// timestamps in intervening entries. Also exercise both
					// edges of the window in arrival order.
					if entry >= len(names) {
						input[0].Timestamp = a.cutoff - 1
						input[1].Timestamp = a.cutoff
						input[2].Timestamp = a.minimum
						if previous, ok := last[name]; ok {
							input[3] = previous
							if !typed {
								input[3].Histogram = nil
							}
						}
					}
					series := prom.WriteSeries{Name: name, Samples: slices.Clone(input)}
					if !typed {
						series.Samples = nil
						for _, sample := range input {
							series.Data = append(series.Data, points.Point{Timestamp: sample.Timestamp, Value: sample.Value})
						}
					}
					key := p.latest.encode(name)
					previous, found := p.latest.points[string(key)]
					beforeBatch, beforeIngested := len(a.batch), a.ingested
					if err := p.appendPromSeries(&a, series, key, previous, found); err != nil {
						t.Fatal(err)
					}

					wantLast, wantFound := last[name]
					want, wantLate, wantIngested, wantLast, wantFound, rejected := scanPromTimestampAdmission(
						p, &a, name, input, scanned[name], wantLast, wantFound, typed,
					)
					if wantRejected == nil {
						wantRejected = rejected
					}
					for _, sample := range want {
						scanned[name] = append(scanned[name], sample.Timestamp)
					}
					if wantFound {
						last[name] = wantLast
					}
					var got []prom.SelectSample
					var gotLate []int64
					if len(a.batch) > beforeBatch {
						admitted := a.batch[beforeBatch]
						got, gotLate = admitted.Samples, slices.Collect(admitted.Late.Timestamps())
						for _, pt := range admitted.Data {
							got = append(got, prom.SelectSample{Timestamp: pt.Timestamp, Value: pt.Value})
						}
					}
					gotLast, gotFound := p.latest.points[string(key)]
					gotLatest := prom.SelectSample{Timestamp: gotLast.Timestamp, Value: gotLast.Value, Histogram: p.latest.histograms[string(key)]}
					if !slices.EqualFunc(got, want, samePromProbeTestSample) || !slices.Equal(gotLate, wantLate) ||
						a.ingested-beforeIngested != wantIngested || fmt.Sprint(a.rejected) != fmt.Sprint(wantRejected) ||
						gotFound != wantFound || gotFound && !samePromProbeTestSample(gotLatest, wantLast) {
						t.Fatalf("window=%v seed=%d request=%d entry=%d typed=%t: kept=%d/%d late=%v/%v ingested=%d/%d rejection=%v/%v latest=%+v/%+v",
							window, seed, request, entry, typed, len(got), len(want), gotLate, wantLate,
							a.ingested-beforeIngested, wantIngested, a.rejected, wantRejected, gotLatest, wantLast)
					}
				}
			}
		}
	}
}

// scanPromTimestampAdmission uses the old linear probes over the current
// entry and the points kept by earlier entries of this commit. Its reader is
// empty, so a late timestamp misses committed storage.
func scanPromTimestampAdmission(p *PrometheusStore, a *promHeadAdmission, name string, input []prom.SelectSample, prior []int64,
	latest prom.SelectSample, found, typed bool,
) ([]prom.SelectSample, []int64, int, prom.SelectSample, bool, error) {
	var kept []prom.SelectSample
	var late []int64
	var rejected error
	duplicates := 0
	for _, sample := range input {
		ts := sample.Timestamp
		switch {
		case found && ts == latest.Timestamp && ts >= a.minimum:
			if sameTypedSample(sample, points.Point{Timestamp: latest.Timestamp, Value: latest.Value}, latest.Histogram) {
				duplicates++
			} else if rejected == nil {
				message := fmt.Sprintf("duplicate sample for timestamp %d; overrides not allowed", ts)
				if !typed {
					if latest.Histogram != nil {
						message = "duplicate sample for timestamp: overrides not allowed"
					} else {
						message += fmt.Sprintf(": existing %g, new value %g", latest.Value, sample.Value)
					}
				}
				rejected = promWriteError(a.tenant, name, ts, message, "sample-duplicate-timestamp")
			}
			continue
		case (ts < a.minimum || found && ts < latest.Timestamp) && (p.window == 0 || ts < a.cutoff):
			if rejected == nil {
				rejected = p.promOutOfOrderError(a.tenant, name, ts, a.minimum, a.otlp)
			}
			continue
		case ts >= a.minimum && (!found || ts > latest.Timestamp):
		default:
			if p.window == 0 || ts < a.cutoff || found && ts == latest.Timestamp ||
				slices.ContainsFunc(kept, func(s prom.SelectSample) bool { return s.Timestamp == ts }) || slices.Contains(prior, ts) {
				continue
			}
			late = append(late, ts)
		}
		kept = append(kept, sample)
		if !found || ts > latest.Timestamp {
			latest, found = sample, true
		}
	}
	slices.SortFunc(kept, func(a, b prom.SelectSample) int { return cmp.Compare(a.Timestamp, b.Timestamp) })
	return kept, late, len(kept) + duplicates, latest, found, rejected
}

func samePromProbeTestSample(a, b prom.SelectSample) bool {
	return a.Timestamp == b.Timestamp && math.Float64bits(a.Value) == math.Float64bits(b.Value) &&
		reflect.DeepEqual(a.Histogram, b.Histogram)
}
