package carbonserver

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/prom"
)

func TestPromHistoryMountedTenant(t *testing.T) {
	listener, scalars, histograms, bucket := newSelectFixtureSources(t)
	const historical, unrelated = "example.history", "example.other"
	baseline := NewCarbonserverListener(nil)
	baseline.SetPromParts(listener.promParts)
	baseline.SetPromQueryLimits(listener.promQueryLimits)
	without := baseline.newHTTPMux()
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{historical: bucket})
	selectMust(t, err)
	listener.SetPromHistory(history)
	with := listener.newHTTPMux()

	for _, tc := range []struct {
		path, metric, label string
		series              bool
		samples             []prom.SelectSample
		values              []string
	}{
		{path: prom.SelectPath, metric: "demo_scalar", samples: scalars},
		{path: prom.SelectPath, metric: "demo_native", samples: histograms},
		{path: prom.SelectPath, metric: "demo_scalar", series: true},
		{path: promLabelsPath, metric: "demo_native", values: []string{"__name__", "region"}},
		{path: promLabelValuesPath, metric: "demo_native", label: "region", values: []string{"west"}},
	} {
		t.Run(tc.path+"/"+tc.metric, func(t *testing.T) {
			request := func(tenant string) *http.Request {
				body := selectField([]byte{8, 1}, 2, []byte(tenant))
				matcher := selectField(nil, 1, []byte("__name__"))
				matcher = selectField(matcher, 2, []byte(tc.metric))
				matcher = selectField(matcher, 3, []byte("="))
				body = selectField(body, 3, matcher)
				body = append(body, 0x20, 1, 0x28, 100)
				if tc.series {
					body = append(body, 0x38, 1)
				}
				if tc.label != "" {
					body = selectField(body, 8, []byte(tc.label))
				}
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, tc.path, bytes.NewReader(body))
				req.Header.Set("X-Scope-OrgID", tenant)
				req.Header.Set(prom.SelectHistogramsHeader, "1")
				return req
			}
			var want, empty bytes.Buffer
			if tc.path == prom.SelectPath {
				rows := []prom.SelectSeries{{Labels: selectFixtureLabels(tc.metric), Samples: tc.samples}}
				version, err := promwire.ValidateSelectEncoding(t.Context(), rows, true)
				selectMust(t, err)
				selectMust(t, promwire.WriteSelectEncoding(t.Context(), &want, rows, version))
				selectMust(t, promwire.WriteSelectResponse(t.Context(), &empty, nil))
			} else {
				selectMust(t, promwire.WriteLabelResponse(t.Context(), &want, tc.values))
				selectMust(t, promwire.WriteLabelResponse(t.Context(), &empty, nil))
			}
			for _, arm := range []struct {
				tenant string
				mux    *http.ServeMux
				body   []byte
			}{
				{selectFixtureTenant, without, want.Bytes()},
				{selectFixtureTenant, with, want.Bytes()},
				{historical, with, want.Bytes()},
				{unrelated, with, empty.Bytes()},
			} {
				res := httptest.NewRecorder()
				arm.mux.ServeHTTP(res, request(arm.tenant))
				if res.Code != http.StatusOK || !bytes.Equal(res.Body.Bytes(), arm.body) {
					t.Fatalf("tenant %q response = %d %x, want 200 %x", arm.tenant, res.Code, res.Body.Bytes(), arm.body)
				}
			}
		})
	}
}
