package ruler

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/prompb"

	"github.com/go-graphite/go-carbon/internal/promruler/rulesapi"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestate"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

func TestRestoreAlertLifecycle(t *testing.T) {
	const (
		interval = 10 * time.Second
		outage   = 5 * time.Minute
		grace    = 20 * time.Second
		hold     = time.Minute
	)
	restoreAt := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	last := restoreAt.Add(-30 * time.Second)
	firstTick := restoreAt.Add(-interval)
	tests := []struct {
		name, state, configuredLabel string
		hold                         time.Duration
		samples                      []prompb.Sample
		activeAt                     time.Time
		httpStatus                   int
		reads                        int32
	}{
		{
			name: "firing at inclusive outage boundary", state: "firing", hold: hold, reads: 1,
			samples:  []prompb.Sample{savedState(restoreAt.Add(-outage), restoreAt.Add(-outage-hold))},
			activeAt: restoreAt.Add(-outage - hold),
		},
		{
			name: "firing beyond outage boundary", state: "pending", hold: hold, reads: 1,
			samples:  []prompb.Sample{savedState(restoreAt.Add(-outage-time.Millisecond), restoreAt.Add(-outage-hold))},
			activeAt: firstTick,
		},
		{
			name: "pending keeps earned time", state: "pending", hold: hold, reads: 1,
			samples: []prompb.Sample{savedState(last, last.Add(-10*time.Second))}, activeAt: restoreAt.Add(-10 * time.Second),
		},
		{
			name: "pending at exact grace", state: "pending", hold: hold, reads: 1,
			samples: []prompb.Sample{savedState(last, last.Add(-hold+grace))}, activeAt: restoreAt.Add(-hold + grace),
		},
		{
			name: "pending inside grace", state: "pending", hold: hold, reads: 1,
			samples: []prompb.Sample{savedState(last, last.Add(-hold+time.Second))}, activeAt: restoreAt.Add(-hold + grace),
		},
		{
			name: "hold below grace", state: "firing", hold: grace - time.Millisecond,
			samples: []prompb.Sample{savedState(last, last.Add(-hold))}, activeAt: firstTick,
		},
		{
			name: "hold equal to grace", state: "firing", hold: grace, reads: 1,
			samples: []prompb.Sample{savedState(last, last.Add(-hold))}, activeAt: last.Add(-hold),
		},
		{
			name: "resolved stale tail", state: "pending", hold: hold, reads: 1,
			samples: []prompb.Sample{savedState(last.Add(-interval), last.Add(-hold-interval)), {
				Timestamp: last.UnixMilli(), Value: math.Float64frombits(value.StaleNaN),
			}}, activeAt: firstTick,
		},
		{
			name: "empty history", state: "pending", hold: hold, reads: 1, activeAt: firstTick,
		},
		{
			name: "read error", state: "pending", hold: hold, reads: 1, httpStatus: http.StatusServiceUnavailable,
			activeAt: firstTick,
		},
		{
			name: "template selector matches literal configuration", state: "pending", hold: hold, reads: 1,
			configuredLabel: "{{ $labels.instance }}",
			samples:         []prompb.Sample{savedState(last, last.Add(-hold))}, activeAt: firstTick,
		},
		{
			name: "materialized selector restores", state: "firing", hold: hold, reads: 1,
			configuredLabel: "node", samples: []prompb.Sample{savedState(last, last.Add(-hold))}, activeAt: last.Add(-hold),
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var reads atomic.Int32
			read := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				reads.Add(1)
				q := parsedRead(t, req)
				if q == nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if q.StartTimestampMs != restoreAt.Add(-outage).UnixMilli() || q.EndTimestampMs != restoreAt.UnixMilli() {
					t.Errorf("restore window = [%d, %d]", q.StartTimestampMs, q.EndTimestampMs)
				}
				want := map[string]string{labels.MetricName: "ALERTS_FOR_STATE", labels.AlertName: "Probe"}
				if tt.configuredLabel != "" {
					want["route"] = tt.configuredLabel
				}
				for _, m := range q.Matchers {
					if v, ok := want[m.Name]; !ok || v != m.Value || m.Type != prompb.LabelMatcher_EQ {
						t.Errorf("unexpected restore matcher %v", m)
					}
					delete(want, m.Name)
				}
				if len(want) != 0 {
					t.Errorf("missing restore matchers %v", want)
				}
				if tt.httpStatus != 0 {
					w.WriteHeader(tt.httpStatus)
					return
				}
				var rows []*prompb.TimeSeries
				if len(tt.samples) != 0 {
					lb := labels.NewBuilder(labels.FromStrings(labels.MetricName, "ALERTS_FOR_STATE", labels.AlertName, "Probe", "instance", "node"))
					if tt.configuredLabel != "" {
						lb.Set("route", "node")
					}
					rows = append(rows, &prompb.TimeSeries{Labels: prompb.FromLabels(lb.Labels(), nil), Samples: tt.samples})
				}
				wire, err := (&prompb.ReadResponse{Results: []*prompb.QueryResult{{Timeseries: rows}}}).Marshal()
				if err != nil {
					t.Error(err)
				}
				_, _ = w.Write(snappy.Encode(nil, wire))
			}))
			defer read.Close()

			var source atomic.Bool
			source.Store(true)
			query := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				result := "[]"
				if source.Load() {
					result = `[{"metric":{"__name__":"up","instance":"node"},"value":[5,"7"]}]`
				}
				fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":%s}}`, result)
			})
			var mu sync.Mutex
			var writes []prompb.TimeSeries
			write := http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				data := parsedWrite(t, req)
				mu.Lock()
				writes = append(writes, data.Timeseries...)
				mu.Unlock()
				w.WriteHeader(http.StatusNoContent)
			})
			e := newTestEvaluator(t, query, write)
			e.state = rulestate.NewReader(read.URL, testTenant, time.Second)
			e.opts.ForGracePeriod, e.opts.ForOutageTolerance = grace, outage
			e.now = func() time.Time { return restoreAt }
			key := rulestore.Key{Tenant: testTenant, Namespace: "recovery", Group: "alerts"}
			rule := rulestore.Rule{Alert: "Probe", Expr: "up", For: tt.hold, KeepFiringFor: 2 * interval}
			if tt.configuredLabel != "" {
				rule.Labels = []rulestore.Label{{Name: "route", Value: tt.configuredLabel}}
			}
			put(t, e, key, rulestore.Group{Interval: interval, Rules: []rulestore.Rule{rule}})
			refresh(t, e)
			w := find(t, e, key)
			e.evaluateTick(t.Context(), w, firstTick)
			if reads.Load() != 0 {
				t.Fatal("read happened before the second evaluation")
			}
			e.evaluateTick(t.Context(), w, restoreAt)
			mu.Lock()
			warmupWrites := len(writes)
			mu.Unlock()
			if warmupWrites != 0 || reads.Load() != tt.reads {
				t.Fatalf("warmup wrote %d samples and made %d reads", warmupWrites, reads.Load())
			}
			tick := restoreAt.Add(interval)
			e.evaluateTick(t.Context(), w, tick)
			assertRuntimeAlert(t, e, tt.state, tt.activeAt)
			mu.Lock()
			got := append([]prompb.TimeSeries(nil), writes...)
			mu.Unlock()
			checkAlertSamples(t, got, tick.Add(-e.opts.QueryOffset), tt.state, tt.activeAt, false)
			if reads.Load() != tt.reads {
				t.Fatal("ordinary tick repeated the state read")
			}
			if tt.state == "firing" {
				source.Store(false)
				e.evaluateTick(t.Context(), w, tick.Add(interval))
				assertRuntimeAlert(t, e, "firing", tt.activeAt)
				e.evaluateTick(t.Context(), w, tick.Add(2*interval))
				assertRuntimeAlert(t, e, "firing", tt.activeAt)
				e.evaluateTick(t.Context(), w, tick.Add(3*interval))
				assertRuntimeAlert(t, e, "", time.Time{})
				mu.Lock()
				got := append([]prompb.TimeSeries(nil), writes[len(writes)-2:]...)
				mu.Unlock()
				checkAlertSamples(t, got, tick.Add(3*interval-e.opts.QueryOffset), "firing", tt.activeAt, true)
			}
		})
	}
}

func savedState(last, start time.Time) prompb.Sample {
	return prompb.Sample{Timestamp: last.UnixMilli(), Value: float64(start.Unix())}
}

func parsedRead(t *testing.T, r *http.Request) *prompb.Query {
	t.Helper()
	if r.Method != http.MethodPost || r.Header.Get(rulesapi.TenantHeader) != testTenant ||
		r.Header.Get("Content-Encoding") != "snappy" || r.Header.Get("X-Prometheus-Remote-Read-Version") != "0.1.0" {
		t.Errorf("unexpected remote read request: %s %v", r.Method, r.Header)
	}
	compressed, err := io.ReadAll(r.Body)
	if err != nil {
		t.Error(err)
		return nil
	}
	wire, err := snappy.Decode(nil, compressed)
	if err != nil {
		t.Error(err)
		return nil
	}
	var req prompb.ReadRequest
	if err := req.Unmarshal(wire); err != nil || len(req.Queries) != 1 || len(req.AcceptedResponseTypes) != 1 ||
		req.AcceptedResponseTypes[0] != prompb.ReadRequest_SAMPLES {
		t.Errorf("invalid raw read request: %+v %v", req, err)
		return nil
	}
	return req.Queries[0]
}

func assertRuntimeAlert(t *testing.T, e *Evaluator, state string, activeAt time.Time) {
	t.Helper()
	out := apiGet(e, AlertsPath, testTenant)
	var decoded struct{ Data alertsView }
	if err := json.Unmarshal(out.Body.Bytes(), &decoded); err != nil || out.Code != http.StatusOK {
		t.Fatalf("decode alert API %d %s: %v", out.Code, out.Body, err)
	}
	alerts := decoded.Data.Alerts
	if state == "" && len(alerts) == 0 {
		return
	}
	if len(alerts) != 1 || alerts[0].State != state || !alerts[0].ActiveAt.Equal(activeAt) {
		t.Fatalf("want %s since %s, got %s", state, activeAt, out.Body)
	}
}

func checkAlertSamples(t *testing.T, got []prompb.TimeSeries, tick time.Time, state string, activeAt time.Time, stale bool) {
	t.Helper()
	want := map[string]uint64{"ALERTS": math.Float64bits(1), "ALERTS_FOR_STATE": math.Float64bits(float64(activeAt.Unix()))}
	var builder labels.ScratchBuilder
	for _, ts := range got {
		ls := ts.ToLabels(&builder, nil)
		metric := ls.Get(labels.MetricName)
		bits, ok := want[metric]
		if stale {
			bits = value.StaleNaN
		}
		if !ok || ls.Get(labels.AlertName) != "Probe" ||
			(metric == "ALERTS" && ls.Get("alertstate") != state) ||
			len(ts.Samples) != 1 || ts.Samples[0].Timestamp != tick.UnixMilli() ||
			math.Float64bits(ts.Samples[0].Value) != bits {
			t.Errorf("unexpected raw alert series %v", ts)
		}
		delete(want, metric)
	}
	if len(want) != 0 {
		t.Fatalf("missing points for %v", want)
	}
}

func TestRestoreReadErrorIsLogged(t *testing.T) {
	var logs bytes.Buffer
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadGateway)
	}))
	defer server.Close()
	e := newTestEvaluator(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"status":"success","data":{"resultType":"scalar","result":[5,"7"]}}`)
	}), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	e.state = rulestate.NewReader(server.URL, testTenant, time.Second)
	e.prom.Logger = slog.New(slog.NewTextHandler(&logs, nil))
	e.opts.ForGracePeriod, e.opts.ForOutageTolerance = time.Minute, time.Hour
	key := rulestore.Key{Tenant: testTenant, Namespace: "ns", Group: "alert"}
	put(t, e, key, rulestore.Group{Rules: []rulestore.Rule{{Alert: "Probe", Expr: "up", For: time.Hour}}})
	refresh(t, e)
	tick := time.Unix(1790000000, 0)
	e.now = func() time.Time { return tick }
	w := find(t, e, key)
	for i := 0; i < 3; i++ {
		e.evaluateTick(t.Context(), w, tick.Add(time.Duration(i)*time.Minute))
	}
	assertRuntimeAlert(t, e, "pending", tick)
	if !strings.Contains(logs.String(), "remote read HTTP 502") {
		t.Fatalf("missing restore failure in %s", &logs)
	}
}

func TestRestoreAfterRuleEdit(t *testing.T) {
	tick := time.Unix(1790000000, 0).UTC()
	originalStart := tick.Add(-10 * time.Minute)
	var reads atomic.Int32
	previous := prompb.TimeSeries{
		Labels: prompb.FromLabels(labels.FromStrings(labels.MetricName, "ALERTS_FOR_STATE",
			labels.AlertName, "Probe", "class", "old"), nil),
		Samples: []prompb.Sample{savedState(tick.Add(-time.Minute), originalStart)},
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		reads.Add(1)
		if parsedRead(t, req) == nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		raw, err := (&prompb.ReadResponse{Results: []*prompb.QueryResult{{Timeseries: []*prompb.TimeSeries{&previous}}}}).Marshal()
		if err != nil {
			t.Error(err)
		}
		_, _ = w.Write(snappy.Encode(nil, raw))
	}))
	defer server.Close()
	e := newTestEvaluator(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		fmt.Fprint(w, `{"status":"success","data":{"resultType":"scalar","result":[5,"7"]}}`)
	}), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }))
	e.state = rulestate.NewReader(server.URL, testTenant, time.Second)
	e.opts.ForGracePeriod, e.opts.ForOutageTolerance = time.Minute, time.Hour
	key := rulestore.Key{Tenant: testTenant, Namespace: "recovery", Group: "edit"}
	cfg := rulestore.Group{Rules: []rulestore.Rule{{Alert: "Probe", Expr: "up", For: 2 * time.Minute,
		Labels: []rulestore.Label{{Name: "class", Value: "old"}},
	}}}
	evaluate := func(first time.Time) *worker {
		t.Helper()
		w := find(t, e, key)
		e.now = func() time.Time { return first.Add(time.Minute) }
		for i := 0; i < 3; i++ {
			e.evaluateTick(t.Context(), w, first.Add(time.Duration(i)*time.Minute))
		}
		return w
	}
	put(t, e, key, cfg)
	refresh(t, e)
	old := evaluate(tick)
	assertRuntimeAlert(t, e, "firing", originalStart)

	refresh(t, e)
	if find(t, e, key) != old || reads.Load() != 1 {
		t.Fatal("an unchanged refresh restarted recovery")
	}
	cfg.Rules[0].Expr = "up > 0"
	cfg.Rules[0].For = 7 * time.Minute
	put(t, e, key, cfg)
	refresh(t, e)
	evaluate(tick.Add(3 * time.Minute))
	assertRuntimeAlert(t, e, "firing", originalStart)

	cfg.Rules[0].Labels[0].Value = "new"
	put(t, e, key, cfg)
	refresh(t, e)
	fresh := tick.Add(6 * time.Minute)
	evaluate(fresh)
	assertRuntimeAlert(t, e, "pending", fresh)
	if reads.Load() != 3 {
		t.Fatalf("want one read per new worker, got %d", reads.Load())
	}
}
