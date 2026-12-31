package carbonserver

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
)

func TestPromAuxiliaryRoutes(t *testing.T) {
	listener, _, _, _ := newSelectFixtureSources(t, promwire.QueryLimits{})
	post := `{"version":1,"tenant":"` + selectFixtureTenant + `","Start":10,"End":20,"Limit":1}`
	paths := map[string]string{
		promExemplarsPath: http.MethodPost, promMetadataPath: http.MethodPost,
		promCardinalityPath: http.MethodGet, promUserStatsPath: http.MethodGet,
	}
	classic := NewCarbonserverListener(nil)
	classic.SetPromAuxiliaryEnabled(true)
	for name, h := range map[string]http.Handler{
		"classic":               classic.newHTTPMux(),
		"sealed without opt-in": listener.newHTTPMux(),
	} {
		for path, method := range paths {
			code, _, _ := auxiliaryRequest(h, method, path, selectFixtureTenant, post)
			if code != http.StatusNotFound {
				t.Errorf("%s %s = %d, want 404", name, path, code)
			}
		}
	}
	listener.SetPromAuxiliaryEnabled(true)
	h := listener.newHTTPMux()
	for _, path := range []string{promMetadataPath, promExemplarsPath} {
		for _, tc := range []struct {
			tenant, body string
			want         int
		}{
			{selectFixtureTenant, post, 200},
			{"example.other", `{"version":1,"tenant":"example.other","Limit":0}`, 200},
			{"example.other", post, 400},
			{selectFixtureTenant, `{"version":1,"tenant":""}`, 400},
			{selectFixtureTenant, `{"version":2,"tenant":"example.other"}`, 400},
			{selectFixtureTenant, `{"version":1,"tenant":"example.other","Start":2,"End":1}`, 400},
			{selectFixtureTenant, strings.Repeat("x", 1<<20+1), 400},
		} {
			code, contentType, body := auxiliaryRequest(h, "POST", path, tc.tenant, tc.body)
			if code != tc.want || tc.want == 200 && (contentType != "application/x-protobuf" || body != "") {
				t.Errorf("%s = %d %q %q, want %d", path, code, contentType, body, tc.want)
			}
		}
		if code, _, _ := auxiliaryRequest(h, "GET", path, selectFixtureTenant, ""); code != 405 {
			t.Errorf("GET %s = %d, want 405", path, code)
		}
	}
	for _, path := range []string{promCardinalityPath, promUserStatsPath} {
		if code, _, _ := auxiliaryRequest(h, "GET", path, "", ""); code != 401 {
			t.Errorf("%s with no tenant = %d, want 401", path, code)
		}
		if code, _, _ := auxiliaryRequest(h, "GET", path, "example.one|example.two", ""); code != 400 {
			t.Errorf("%s with multiple tenants = %d, want 400", path, code)
		}
	}
	if code, ct, body := auxiliaryRequest(h, "GET", promUserStatsPath, selectFixtureTenant, ""); code != 200 || ct != "application/json" || body != "{\"numSeries\":0}\n" {
		t.Errorf("user stats = %d %q %q", code, ct, body)
	}
	for _, mode := range []string{"", "inmemory", "active", "combined"} {
		if code, ct, body := auxiliaryRequest(h, "GET", promCardinalityPath+"?mode="+mode, selectFixtureTenant, ""); code != 200 || ct != "application/json" || body != "[]" {
			t.Errorf("head cardinality %q = %d %q %q", mode, code, ct, body)
		}
	}
	if code, _, _ := auxiliaryRequest(h, "GET", promCardinalityPath+"?mode=sealed", selectFixtureTenant, ""); code != 400 {
		t.Errorf("sealed cardinality without budgets = %d, want 400", code)
	}
}

func TestPromSealedCardinalityHTTP(t *testing.T) {
	listener, _, _, bucket := newSelectFixtureSources(t, promwire.QueryLimits{MaxFetchedSeries: 2})
	const fileTenant = "example.history"
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{fileTenant: bucket, "example.empty": t.TempDir()})
	selectMust(t, err)
	listener.SetPromHistory(history)
	listener.SetRequestTimeout(time.Second)
	listener.SetPromAuxiliaryEnabled(true)
	h := listener.newHTTPMux()
	const route = promCardinalityPath + "?mode=sealed"
	match := func(metric string) string {
		return "&match=" + url.QueryEscape(`[{"Name":"__name__","Type":"=","Value":"`+metric+`"}]`)
	}
	const want = "[{\"labels\":{\"__name__\":\"demo_native\",\"region\":\"west\"}}\n," +
		"{\"labels\":{\"__name__\":\"demo_scalar\",\"region\":\"west\"}}\n]"
	for _, tenant := range []string{selectFixtureTenant, fileTenant} {
		t.Run(tenant, func(t *testing.T) {
			t.Parallel()
			for _, tc := range []struct {
				suffix, body string
				want         int
			}{
				{"", want, 200},
				{match("demo_scalar") + "&limit=1", "[{\"labels\":{\"__name__\":\"demo_scalar\",\"region\":\"west\"}}\n]", 200},
				{match("missing"), "[]", 200},
				{"&limit=1", "per-tenant limit exceeded: max_fetched_series_per_query (limit: 1)\n", 400},
				{"&start=101", "[]", 200},
				{"&match=invalid", "invalid cardinality matchers\n", 400},
				{"&start=invalid", "cardinality bounds must be millisecond timestamps\n", 400},
				{"&limit=-1", "cardinality limit must be a positive integer\n", 400},
				{"&limit=1&limit=2", "duplicate cardinality parameter\n", 400},
			} {
				code, ct, body := auxiliaryRequest(h, "GET", route+tc.suffix, tenant, "")
				expectType := "application/json"
				if tc.want == 400 {
					expectType = "text/plain; charset=utf-8"
				}
				if code != tc.want || ct != expectType || body != tc.body {
					t.Errorf("%s: got %d %q %q, want %d %q %q", tc.suffix, code, ct, body, tc.want, expectType, tc.body)
				}
			}
			// Share the handler and both readers across concurrent requests.
			var requests sync.WaitGroup
			for range 4 {
				requests.Go(func() {
					if code, _, body := auxiliaryRequest(h, "GET", route, tenant, ""); code != 200 || body != want {
						t.Errorf("concurrent read = %d %q", code, body)
					}
				})
			}
			requests.Wait()
		})
	}
	for _, tenant := range []string{"example.empty", "example.absent"} {
		if code, _, body := auxiliaryRequest(h, "GET", route, tenant, ""); code != 200 || body != "[]" {
			t.Errorf("%s = %d %q, want empty", tenant, code, body)
		}
	}
	ctx, cancel := context.WithDeadline(t.Context(), time.Unix(1, 0))
	defer cancel()
	req := httptest.NewRequestWithContext(ctx, http.MethodGet, route, nil)
	req.Header.Set("X-Scope-OrgID", selectFixtureTenant)
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)
	if res.Code != http.StatusGatewayTimeout || res.Body.String() != "per-tenant limit exceeded: query_timeout (limit: request deadline)\n" {
		t.Errorf("expired deadline = %d %q", res.Code, res.Body)
	}
	if code, _, _ := auxiliaryRequest(h, "HEAD", route, selectFixtureTenant, ""); code != 405 {
		t.Errorf("HEAD = %d, want 405", code)
	}
	if code, _, body := auxiliaryRequest(h, "GET", promCardinalityPath+"?mode=unknown", selectFixtureTenant, ""); code != 400 || body != "invalid cardinality mode\n" {
		t.Errorf("invalid mode = %d %q", code, body)
	}
}

func auxiliaryRequest(h http.Handler, method, path, tenant, body string) (int, string, string) {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	if tenant != "" {
		req.Header.Set("X-Scope-OrgID", tenant)
	}
	res := httptest.NewRecorder()
	h.ServeHTTP(res, req)
	return res.Code, res.Header().Get("Content-Type"), res.Body.String()
}
