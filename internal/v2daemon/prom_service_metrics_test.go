package v2daemon

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

func TestPrometheusOwnerServiceMetrics(t *testing.T) {
	objects, cfg := journalStoreTest(t)
	reg := prometheus.NewPedanticRegistry()
	var err error
	cfg.Metrics, err = prommetrics.NewOwner(reg)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Limits, err = prom.NewWriteLimitPolicy(prom.WriteLimits{MaxSeriesPerUser: 1}, "")
	if err != nil {
		t.Fatal(err)
	}
	owner := openJournalTestStore(t, cfg)
	name := func(metric string) string { return string(prom.AppendValidatedName(nil, "one", metric, nil)) }
	now := time.Now()
	req := func(metric string, data ...points.Point) []prom.WriteSeries {
		return []prom.WriteSeries{{Name: name(metric), Data: data}}
	}
	appendRW := func(metric string, data ...points.Point) (error, error) {
		return owner.AppendPrometheusTyped(prommetrics.WithArrival(t.Context(), time.Now()),
			"one", req(metric, data...), publicprom.AuxiliaryBatch{}, now)
	}
	ts := now.UnixMilli()
	if rejected, err := appendRW("metric", points.Point{Timestamp: ts, Value: 1}); rejected != nil || err != nil {
		t.Fatalf("first write: rejection=%v error=%v", rejected, err)
	}
	if rejected, err := appendRW("metric", points.Point{Timestamp: ts, Value: 1}); rejected != nil || err != nil {
		t.Fatalf("identical retry: rejection=%v error=%v", rejected, err)
	}
	if rejected, err := appendRW("metric", points.Point{Timestamp: ts, Value: 2}); rejected == nil || err != nil {
		t.Fatalf("conflicting duplicate: rejection=%v error=%v", rejected, err)
	}
	if rejected, err := appendRW("limited", points.Point{Timestamp: ts, Value: 1}, points.Point{Timestamp: ts + 1, Value: 1}); rejected == nil || err != nil {
		t.Fatalf("series limit: rejection=%v error=%v", rejected, err)
	}
	// The older point takes the OTLP partial rejection path. The other
	// point contributes to freshness only after its journal is durable.
	rejected, err := owner.AppendPrometheusOTLP(prommetrics.WithArrival(t.Context(), time.Now()),
		"one", req("metric", points.Point{Timestamp: ts - 1, Value: 3}, points.Point{Timestamp: ts + 1, Value: 4}),
		publicprom.AuxiliaryBatch{}, now)
	if rejected == nil || err != nil {
		t.Fatalf("OTLP partial: rejection=%v error=%v", rejected, err)
	}
	objects.setPut(func(w http.ResponseWriter, _ *http.Request, _ func()) {
		journalObjectError(w, 403, "AccessDenied")
	})
	if _, err := appendRW("metric", points.Point{Timestamp: ts + 2, Value: 5}); err == nil {
		t.Fatal("object failure returned a successful journal receipt")
	}
	// Allow cleanup to retry the pending journal.
	t.Cleanup(func() { objects.setPut(nil) })

	w := httptest.NewRecorder()
	promhttp.HandlerFor(reg, promhttp.HandlerOpts{}).ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	got := w.Body.String()
	for _, metric := range []string{
		`prom_write_rejected_points_total{reason="duplicate_timestamp",route="remote_write"} 1`,
		`prom_write_rejected_points_total{reason="series_limit",route="remote_write"} 2`,
		`prom_write_rejected_points_total{reason="out_of_order",route="otlp"} 1`,
		`prom_write_s3_journal_receipt_duration_seconds_count{outcome="success"} 2`,
		`prom_write_s3_journal_receipt_duration_seconds_count{outcome="error"} 1`,
		`prom_s3_operation_attempts_total{method="put",operation="journal",outcome="success"} 2`,
		`prom_s3_operation_attempts_total{method="put",operation="journal",outcome="error"} 1`,
		`prom_s3_operation_attempts_total{method="get",operation="journal_lease",outcome="not_found"} 1`,
		`prom_s3_operation_failures_total{operation="journal",outcome="error"} 1`,
		`prom_write_arrival_to_visible_seconds_count{route="remote_write"} 1`,
		`prom_write_arrival_to_visible_seconds_count{route="otlp"} 1`,
	} {
		if !strings.Contains(got, metric+"\n") {
			t.Errorf("missing %s in exposition\n%s", metric, got)
		}
	}
	const lastSuccess = `prom_s3_operation_last_success_timestamp_seconds{operation="journal"} `
	_, value, ok := strings.Cut(got, lastSuccess)
	var stamp float64
	if !ok {
		t.Error("missing journal last success")
	} else if _, err := fmt.Sscan(value, &stamp); err != nil || stamp < float64(now.Unix()) {
		t.Errorf("invalid journal last success %g: %v", stamp, err)
	}
}
