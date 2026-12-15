package carbonserver

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
)

type promOwnerTestAccounting []prom.CardinalitySeries

func (a promOwnerTestAccounting) ReadPromCardinality(_ context.Context, tenant string, mode prom.CardinalityMode, visit func(prom.CardinalitySeries) error) error {
	if tenant != selectFixtureTenant {
		return nil
	}
	for _, row := range a {
		if mode == prom.CardinalityActive && !row.Active || mode != prom.CardinalityActive && row.Compacted {
			continue
		}
		if err := visit(row); err != nil {
			return err
		}
	}
	return nil
}

func (a promOwnerTestAccounting) ReadPromUserStats(context.Context, string) (prom.UserStats, error) {
	total, api, rules := 5.0, 3.0, 2.0
	return prom.UserStats{NumSeries: 2, IngestionRate: &total, APIIngestionRate: &api, RuleIngestionRate: &rules}, nil
}

func TestPromOwnerCardinalityHTTP(t *testing.T) {
	const tenant = selectFixtureTenant
	listener := NewCarbonserverListener(nil)
	one, zero := 1, 0
	listener.SetPromOwnerAccounting(promOwnerTestAccounting{
		{Labels: labels.FromStrings("__name__", "recent", "job", "a<"), Active: true, HistogramBuckets: &one},
		{Labels: labels.FromStrings("__name__", "idle", "job", "a<")},
		{Labels: labels.FromStrings("__name__", "recent", "job", "old"), Active: true, Compacted: true, HistogramBuckets: &zero},
	})
	mux := http.NewServeMux()
	listener.registerPromAuxiliary(mux)
	listener.registerPromOwnerAccounting(mux)
	for _, tc := range []struct {
		op, query, method, tenant, body string
		status                          int
	}{
		{"label_names", "count_method=active&selector=idle", "GET", tenant,
			`{"label_values_count_total":1,"label_names_count":1,"cardinality":[{"label_name":"job","label_values_count":1}]}`, 200},
		{"label_values", "count_method=active&label_names%5B%5D=job&label_names%5B%5D=job&limit=1", "POST", tenant,
			`{"series_count_total":2,"labels":[{"label_name":"job","label_values_count":1,"series_count":2,"cardinality":[{"label_value":"a\u003c","series_count":2}]}]}`, 200},
		{"label_values", "label_names%5B%5D=__name__&limit=0", "GET", tenant,
			`{"series_count_total":2,"labels":[{"label_name":"__name__","label_values_count":2,"series_count":2,"cardinality":[]}]}`, 200},
		{"active_series", "selector=recent&count_method=ignored&limit=bad", "GET", tenant,
			`{"data":[{"__name__":"recent","job":"a<"}]}`, 200},
		{"active_series", "selector=" + url.QueryEscape("{}"), "GET", tenant, `{"data":[]}`, 200},
		{"active_series", "selector=%zz", "GET", tenant,
			`{"status":"error","errorType":"bad_data","error":"invalid URL escape \"%zz\""}`, 400},
		{"active_series", "selector=" + url.QueryEscape(`{__name__="recent",__query_shard__="1_of_1"}`), "GET", tenant,
			`{"data":[{"__name__":"recent","job":"a<"}]}`, 200},
		{"active_series", "selector=" + url.QueryEscape(`{__query_shard__="0_of_2"}`), "GET", tenant,
			"rpc error: code = Internal desc = error listing active series: error removing shard matcher: invalid shard ID: \"0_of_2\"\n", 500},
		{"active_series", "selector=" + url.QueryEscape(`{__query_shard__="0_of_2"}`), "GET", "absent", `{"data":[]}`, 200},
		{"active_native_histogram_metrics", "selector=recent", "GET", tenant,
			`{"data":[{"metric":"recent","series_count":1,"bucket_count":1,"avg_bucket_count":1,"min_bucket_count":1,"max_bucket_count":1}]}`, 200},
		{"label_names", "limit=501", "GET", tenant,
			`{"status":"error","errorType":"bad_data","error":"'limit' param cannot be greater than '500'"}`, 400},
		{"label_values", strings.Repeat("label_names%5B%5D=job&", 101), "GET", tenant,
			"label values cardinality request label names limit (limit: 100 actual: 101) exceeded", 400},
		{"label_names", "", "GET", tenant + "|other", "too many tenant IDs present in the request. max: 1 actual: 2\n", 422},
		{"label_names", "", "DELETE", tenant, "", 405},
	} {
		t.Run(tc.op+"/"+tc.query, func(t *testing.T) {
			path, body := promNativeCardinalityPrefix+tc.op+"?"+tc.query, ""
			if tc.method == "POST" {
				path, body = promNativeCardinalityPrefix+tc.op, tc.query
			}
			req := httptest.NewRequest(tc.method, path, strings.NewReader(body))
			req.Header.Set("X-Scope-OrgID", tc.tenant)
			if tc.method == "POST" {
				req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
			}
			res := httptest.NewRecorder()
			mux.ServeHTTP(res, req)
			if got := res.Body.String(); res.Code != tc.status || got != tc.body {
				t.Fatalf("got %d %q, want %d %q", res.Code, got, tc.status, tc.body)
			}
		})
	}
	const stats = `{"ingestionRate":5,"numSeries":2,"APIIngestionRate":3,"RuleIngestionRate":2}`
	for _, path := range []string{"/api/v1/user_stats", promUserStatsPath} {
		if code, _, body := auxiliaryRequest(mux, "GET", path, tenant, ""); code != 200 || body != stats {
			t.Errorf("%s = %d %q", path, code, body)
		}
	}
}

func TestPromOwnerCardinalityFrontendLimit(t *testing.T) {
	for _, tc := range []struct {
		bodyBytes int
		errorBody string
	}{
		{104857490, ""},
		{104857491, "response larger than the max message size (104857600 vs 104857600)"},
		{284596047, "response larger than the max message size (284596157 vs 104857600)"},
	} {
		res := httptest.NewRecorder()
		if got := rejectOversizePromCardinalityResponse(res, tc.bodyBytes); got != (tc.errorBody != "") {
			t.Fatalf("body of %d bytes: rejected = %t", tc.bodyBytes, got)
		}
		if tc.errorBody != "" && (res.Code != http.StatusRequestEntityTooLarge || res.Body.String() != tc.errorBody) {
			t.Fatalf("body of %d bytes: got %d %q", tc.bodyBytes, res.Code, res.Body.String())
		}
	}
}
