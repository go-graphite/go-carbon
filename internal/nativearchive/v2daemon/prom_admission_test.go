package v2daemon

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
)

func TestPrometheusSeriesAdmissionConcurrentAndRecovery(t *testing.T) {
	limits, err := prom.NewWriteLimitPolicy(prom.WriteLimits{MaxSeriesPerUser: 3, MaxSeriesPerMetric: 2}, "")
	if err != nil {
		t.Fatal(err)
	}
	cfg := PrometheusConfig{Path: t.TempDir(), Limits: limits, SealInterval: time.Hour}
	open := func() *PrometheusStore {
		t.Helper()
		p, err := OpenPrometheusStore(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = p.Close() })
		return p
	}
	p := open()
	now := time.Now()
	series := func(metric string, id int, offset int64) prom.WriteSeries {
		name := string(prom.AppendValidatedName(nil, "one", metric, []prom.Label{{Name: "id", Value: fmt.Sprint(id)}}))
		return prom.WriteSeries{Name: name, Data: []points.Point{{Timestamp: now.UnixMilli() + offset, Value: 1.25}}}
	}
	var wg sync.WaitGroup
	results := make(chan error, 12)
	for i := 0; i < cap(results); i++ {
		wg.Go(func() {
			rejected, err := p.AppendPrometheus(t.Context(), "one", []prom.WriteSeries{series("m", i, 0)})
			if err != nil {
				t.Error(err)
			}
			results <- rejected
		})
	}
	wg.Wait()
	close(results)
	count := 0
	for err := range results {
		if err == nil {
			count++
		} else if !strings.Contains(err.Error(), "per-metric series limit of 2 exceeded") {
			t.Fatal(err)
		}
	}
	if count != 2 {
		t.Fatalf("accepted %d concurrent series", count)
	}
	if reject, err := p.AppendPrometheus(t.Context(), "one", []prom.WriteSeries{series("n", 0, 0), series("p", 0, 0)}); err != nil ||
		reject == nil || !strings.Contains(reject.Error(), "per-user series limit of 3 exceeded") {
		t.Fatalf("partial request: rejected=%v err=%v", reject, err)
	}
	for i := range 2 {
		stats, err := p.ReadPromUserStats(t.Context(), "one")
		if err != nil || stats.NumSeries != 3 {
			t.Fatalf("phase %d: stats=%+v err=%v", i, stats, err)
		}
		rejected, err := p.AppendPrometheusTyped(t.Context(), "one", []prom.WriteSeries{series("n", 0, int64(i+1))}, publicprom.AuxiliaryBatch{}, now)
		if rejected != nil || err != nil {
			t.Fatalf("existing series at the limit: rejected=%v err=%v", rejected, err)
		}
		active := 0
		err = p.ReadPromCardinality(t.Context(), "one", publicprom.CardinalityActive, func(publicprom.CardinalitySeries) error {
			active++
			return nil
		})
		if err != nil || i == 0 && active != 3 || i == 1 && active != 1 {
			t.Fatalf("phase %d: active=%d err=%v", i, active, err)
		}
		if err := p.Close(); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			p = open()
		}
	}
}

func TestPrometheusSeriesAdmissionFailedGroup(t *testing.T) {
	limits, err := prom.NewWriteLimitPolicy(prom.WriteLimits{MaxSeriesPerUser: 1}, "")
	if err != nil {
		t.Fatal(err)
	}
	cfg := PrometheusConfig{Path: t.TempDir(), Limits: limits, SealInterval: time.Hour}
	open := func() *PrometheusStore {
		t.Helper()
		p, err := OpenPrometheusStore(t.Context(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	appendSeries := func(p *PrometheusStore, metric string) (error, error) {
		return p.AppendPrometheus(t.Context(), "one", []prom.WriteSeries{{
			Name: string(prom.AppendValidatedName(nil, "one", metric, nil)),
			Data: []points.Point{{Timestamp: time.Now().UnixMilli(), Value: 1}},
		}})
	}
	p := open()
	// An unrelated path blocks creation before publishing a journal group.
	block := filepath.Join(p.journal, promSequence("request", 1)+".tmp")
	if err := os.Mkdir(block, 0700); err != nil {
		_ = p.Close()
		t.Fatal(err)
	}
	_, failed := appendSeries(p, "first")
	closeErr := p.Close()
	if failed == nil || closeErr == nil {
		t.Fatalf("expected durability failure: append=%v close=%v", failed, closeErr)
	}
	if err := os.Remove(block); err != nil {
		t.Fatal(err)
	}
	p = open()
	t.Cleanup(func() { _ = p.Close() })
	if reject, err := appendSeries(p, "second"); reject != nil || err != nil {
		t.Fatalf("unpublished group consumed a limit slot: reject=%v err=%v", reject, err)
	}
}

func TestPrometheusMetadataAdmission(t *testing.T) {
	one := publicprom.MetricMetadata{MetricFamilyName: "m", Help: "first"}
	two := publicprom.MetricMetadata{MetricFamilyName: "m", Help: "second"}
	other := publicprom.MetricMetadata{MetricFamilyName: "n"}
	limits := prom.WriteLimits{MaxMetadataPerUser: 1, MaxMetadataPerMetric: 2}
	var a promMetadataAdmission
	batch := a.admit(nil, "one", []publicprom.MetricMetadata{one, one, two, other}, 10000, limits)
	if len(batch) != 3 || batch[2] != two {
		t.Fatalf("metadata admission = %+v", batch)
	}
	if admitted := a.admit(nil, "one", []publicprom.MetricMetadata{two, other}, 10000, limits); len(admitted) != 0 {
		t.Fatalf("later writes bypassed stage counts: %+v", admitted)
	}
}

func TestPrometheusUserStatsSeparatesRuleAndAPIRates(t *testing.T) {
	start := time.Now().Add(-promRatePeriod)
	p := &PrometheusStore{rateStart: start, rates: make(map[string]promTenantIngestionRates)}
	p.recordPromIngestion("one", start, 31, false)
	p.recordPromIngestion("one", start, 41, true)
	stats, err := p.ReadPromUserStats(t.Context(), "one")
	if err != nil || *stats.IngestionRate != 5 || *stats.APIIngestionRate != 2 || *stats.RuleIngestionRate != 3 {
		t.Fatalf("unexpected stats %+v, error %v", stats, err)
	}
}

func TestPrometheusUnsetLimitsDoNotAllocatePerSample(t *testing.T) {
	policy, err := prom.NewWriteLimitPolicy(prom.WriteLimits{}, "")
	if err != nil {
		t.Fatal(err)
	}
	const tenant = "unlimited"
	for _, typed := range []bool{false, true} {
		allocations := func(policy *prom.WriteLimitPolicy, size int) float64 {
			p := &PrometheusStore{
				limits: policy,
				latest: promLatest{tokens: make(map[string]uint64), points: make(map[string]promLatestPoint)},
				heads:  make(map[string]*promHeadCensus), tenantMax: make(map[string]int64),
			}
			p.latest.updates = make([]byte, 0, 64)
			name := string(prom.AppendValidatedName(nil, tenant, "metric", nil))
			batch := []prom.WriteSeries{{Name: name}}
			if typed {
				batch[0].Samples = make([]prom.SelectSample, size)
			} else {
				batch[0].Data = make([]points.Point, size)
			}
			accepted := promAcceptedPoints{points: make(map[string][]points.Point)}
			if typed {
				accepted.points[name] = make([]points.Point, 0, size)
			}
			var timestamp int64
			return testing.AllocsPerRun(40, func() {
				for i := range size {
					timestamp++
					if typed {
						batch[0].Samples[i] = prom.SelectSample{Timestamp: timestamp, Value: 1}
					} else {
						batch[0].Data[i] = points.Point{Timestamp: timestamp, Value: 1}
					}
				}
				if typed {
					accepted.points[name] = accepted.points[name][:0]
				} else {
					clear(accepted.points)
				}
				p.latest.updates = p.latest.updates[:0]
				limits := p.writeLimits(tenant)
				req := promRequest{tenant: tenant, batch: batch}
				if _, rejected, err := p.admitPrometheus(req, &accepted, limits, nil); rejected != nil || err != nil {
					t.Fatalf("admission rejected=%v err=%v", rejected, err)
				}
				if len(p.seriesLimits) != 0 || len(p.rateBuckets) != 0 {
					t.Fatal("unlimited intake allocated quota state")
				}
			})
		}
		baseline := allocations(nil, 64)
		one, many := allocations(policy, 1), allocations(policy, 64)
		if one != many || many != baseline {
			t.Fatalf("typed=%v: %.1f allocation(s) for one sample, %.1f for 64, baseline %.1f", typed, one, many, baseline)
		}
	}
}

func TestPrometheusUserStatsStartsBothSourcesAtFirstTenantTick(t *testing.T) {
	start := time.Now().Add(-2 * promRatePeriod)
	p := &PrometheusStore{rateStart: start, rates: make(map[string]promTenantIngestionRates)}
	p.recordPromIngestion("one", start, 150, false)
	p.recordPromIngestion("one", start.Add(promRatePeriod), 150, true)
	stats, err := p.ReadPromUserStats(t.Context(), "one")
	if err != nil || *stats.IngestionRate != 10 || *stats.APIIngestionRate != 8 || *stats.RuleIngestionRate != 2 {
		t.Fatalf("unexpected stats %+v, error %v", stats, err)
	}
}
