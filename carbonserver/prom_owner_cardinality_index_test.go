package carbonserver

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon"
	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
)

func TestPromOwnerCardinalityIndexedParity(t *testing.T) {
	t.Parallel()
	const tenant = "test.cardinality"
	now := time.Now()
	dir := t.TempDir()
	open := func() *v2daemon.PrometheusStore {
		t.Helper()
		p, err := v2daemon.OpenPrometheusStore(t.Context(), v2daemon.PrometheusConfig{
			Path: dir, ActivityTimeout: 10 * time.Minute,
			OutOfOrderWindow: 2 * time.Hour, SealInterval: time.Hour,
		})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	p := open()
	write := func(org, metric, job, zone string, stamp, received time.Time, hist, rejected bool) {
		t.Helper()
		name := promwire.Name(org, []promwire.Label{
			{Name: labels.MetricName, Value: metric}, {Name: "job", Value: job}, {Name: "zone", Value: zone},
		})
		row := promwire.WriteSeries{Name: name}
		if hist {
			row.Samples = []prom.SelectSample{{
				Timestamp: stamp.UnixMilli(),
				Histogram: &histogramwire.Histogram{Int: &histogram.Histogram{
					Count: 1, PositiveSpans: []histogram.Span{{Length: 1}}, PositiveBuckets: []int64{1},
				}},
			}}
		} else {
			row.Data = []points.Point{{Timestamp: stamp.UnixMilli(), Value: 1}}
		}
		reject, err := p.AppendPrometheusTyped(t.Context(), org, []promwire.WriteSeries{row}, prom.AuxiliaryBatch{}, received)
		if (reject != nil) != rejected || err != nil {
			t.Fatalf("write %s: reject=%v err=%v", metric, reject, err)
		}
	}
	t.Cleanup(func() { _ = p.Close() })

	ts := now.Truncate(2 * time.Hour).Add(-4 * time.Hour)
	write(tenant, "retired", "shared", "gone", ts, now, false, false)
	ts = ts.Add(4 * time.Hour)
	write(tenant, "cpu", "shared", "α<&", ts, now, false, false)
	write(tenant, "cpu", "", "west", ts, now, false, false)
	write(tenant, "cpu", "hist", "", ts, now, true, false)
	write(tenant, "idle", "shared", "west", ts, now.Add(-time.Hour), false, false)
	write(tenant, "empty", "shared", "", ts.Add(-3*time.Hour), now, false, true)
	write("another", "cpu", "outside", "", ts, now, false, false)
	// A duplicate updates the existing activity bucket without adding a ref.
	write(tenant, "cpu", "shared", "α<&", ts, now.Add(time.Second), false, false)
	write(tenant, "cpu", "shared", "α<&", ts, now, false, false)

	check := func() {
		t.Helper()
		indexed, scanned := http.NewServeMux(), http.NewServeMux()
		for _, x := range []struct {
			mux   *http.ServeMux
			store promOwnerAccounting
		}{
			{indexed, p},
			{scanned, struct{ promOwnerAccounting }{p}},
		} {
			listener := NewCarbonserverListener(nil)
			listener.SetPromOwnerAccounting(x.store)
			listener.registerPromOwnerAccounting(x.mux)
		}
		for _, org := range []string{tenant, "another", "absent"} {
			for _, operation := range []string{"label_names", "label_values", "active_series", "active_native_histogram_metrics"} {
				for _, selector := range []string{
					"", "{}", "idle", "empty", "retired", "cpu",
					`{__name__=~"cpu|idle"}`, `{zone=~"w.*"}`, `{job!="hist"}`,
					`{job=""}`, `{job!=""}`, `{job=~"|hist"}`, `{job!~"hist|shared"}`, `{job!~".*"}`,
					`{__name__="cpu",job!="hist",zone=~"west|α<&"}`,
					`{missing=""}`, `{missing!="value"}`, `{job="shared",job!="shared"}`,
					`{__name__=~".+",__query_shard__="1_of_2"}`,
					`{__name__=~".+",__query_shard__="3_of_3"}`,
					`{__name__=~".+",__query_shard__="1_of_128"}`,
					`{__name__="cpu",__query_shard__="2_of_128"}`,
					`{__query_shard__="bad"}`,
				} {
					for _, mode := range []string{"inmemory", "active"} {
						q := url.Values{
							"count_method": {mode}, "limit": {"1"},
							"label_names[]": {"__name__", "job", "job", "missing"},
						}
						if selector != "" {
							q.Set("selector", selector)
						}
						path := promNativeCardinalityPrefix + operation + "?" + q.Encode()
						req := httptest.NewRequest("GET", path, nil)
						req.Header.Set("X-Scope-OrgID", org)
						got, want := httptest.NewRecorder(), httptest.NewRecorder()
						indexed.ServeHTTP(got, req.Clone(req.Context()))
						scanned.ServeHTTP(want, req)
						if got.Code != want.Code || !bytes.Equal(got.Body.Bytes(), want.Body.Bytes()) ||
							got.Header().Get("Content-Length") != want.Header().Get("Content-Length") {
							t.Fatalf("%s %s: postings %d %q, scan %d %q", org, path, got.Code, got.Body, want.Code, want.Body)
						}
					}
				}
			}
		}
	}
	check()
	if err := p.Close(); err != nil {
		t.Fatal(err)
	}
	p = open()
	check()

	// The witness for an idle selection can be an active series outside
	// the selector, including on the recovered head.
	write(tenant, "cpu", "shared", "α<&", ts, now, false, false)
	check()
}

func TestPromActiveSeriesJSONMatchesMapEncoding(t *testing.T) {
	rows := []labels.Labels{
		labels.EmptyLabels(),
		labels.FromStrings("__name__", "cpu", "job", "<>&", "escaped", "x\"\\\n\x00\x7f", "other", "α\u2028\u2029"),
		labels.FromStrings("invalid\xff", "invalid\xff", "metric", "VALUE"),
	}
	var want bytes.Buffer
	encoder := json.NewEncoder(&want)
	encoder.SetEscapeHTML(false)
	want.WriteString(`{"data":[`)
	for i, row := range rows {
		if i != 0 {
			want.WriteByte(',')
		}
		if err := encoder.Encode(row.Map()); err != nil {
			t.Fatal(err)
		}
		want.Truncate(want.Len() - 1)
	}
	want.WriteString("]}")
	got, err := marshalPromActiveSeries(rows)
	if err != nil || !bytes.Equal(got, want.Bytes()) {
		t.Fatalf("got %s, %v, want %s", got, err, strings.TrimSpace(want.String()))
	}
}
