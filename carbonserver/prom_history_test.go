package carbonserver

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/prom"
)

func TestPromHistoryMountedTenant(t *testing.T) {
	listener, scalars, histograms, bucket := newSelectFixtureSources(t, promwire.QueryLimits{MaxSamples: 4})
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

func TestPromHistorySelectWindow(t *testing.T) {
	source, _, _ := newSelectFixtureBlock(t)
	const tenant = "example.history"
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{tenant: filepath.Dir(source)})
	selectMust(t, err)
	listener := NewCarbonserverListener(nil)
	listener.SetPromHistory(history)
	t.Cleanup(func() { selectMust(t, listener.Stop()) })
	selectMust(t, listener.Listen("127.0.0.1:0"))

	caps := listener.SelectCapabilities()
	if !caps.ReadWindows || !caps.RangePushdown || caps.RangeGroups {
		t.Fatalf("history listener capabilities: %+v", caps)
	}
	req := prom.SelectRequest{
		Tenant: tenant, Start: 1, End: 100,
		Matchers: []prom.Matcher{{Name: "__name__", Value: "demo_scalar", Type: "="}},
	}
	raw := httptest.NewRecorder()
	original, limit := listener.SelectInProcess(raw, windowSelectRequest(t.Context(), req, nil))
	if raw.Code != http.StatusOK || limit != nil || original == nil || len(original.Series) != 1 || len(original.Series[0].Samples) != 3 {
		t.Fatalf("raw history response: %d %+v %v", raw.Code, original, limit)
	}
	row := original.Series[0]
	req.Mode, req.EvalStart, req.EvalEnd, req.Range, req.Step = prom.SelectWindow, 10, 89, 6, 25
	req.Func = "last_over_time"

	// Only the first and last samples fall within the requested grid.
	var want bytes.Buffer
	samples := []prom.SelectSample{row.Samples[0], row.Samples[2]}
	selectMust(t, promwire.WriteSelectResponse(t.Context(), &want, []prom.SelectSeries{{Labels: row.Labels, Samples: samples}}))
	wire := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(wire, windowSelectRequest(t.Context(), req, nil))
	if wire.Code != http.StatusOK || !bytes.Equal(wire.Body.Bytes(), want.Bytes()) {
		t.Fatalf("windowed history response: %d %x, want %x", wire.Code, wire.Body.Bytes(), want.Bytes())
	}

	headers := http.Header{}
	headers.Set(prom.SelectSamplesHeader, "packed")
	local := httptest.NewRecorder()
	packed, limit := listener.SelectInProcess(local, windowSelectRequest(t.Context(), req, headers))
	if local.Code != http.StatusOK || limit != nil || packed == nil || len(packed.Series) != 1 || packed.Series[0].Packed == nil {
		t.Fatalf("packed history response: %d %+v %v", local.Code, packed, limit)
	}
	var encoded bytes.Buffer
	selectMust(t, promwire.WriteSelectResponse(t.Context(), &encoded, packed.Series))
	if !bytes.Equal(encoded.Bytes(), want.Bytes()) {
		t.Fatalf("packed history response: %x, want %x", encoded.Bytes(), want.Bytes())
	}

	headers.Set(prom.SelectAggregateHeader, prom.SelectRangePushdownMode)
	local = httptest.NewRecorder()
	pushed, limit := listener.SelectInProcess(local, windowSelectRequest(t.Context(), req, headers))
	if local.Code != http.StatusOK || limit != nil || pushed == nil || len(pushed.Series) != 1 || pushed.Range == nil {
		t.Fatalf("pushed history response: %d %+v %v", local.Code, pushed, limit)
	}
	checkSelectSamples(t, pushed.Series[0].Samples, []prom.SelectSample{
		{Timestamp: 10, Value: samples[0].Value},
		{Timestamp: 85, Value: samples[1].Value},
	})
	if pushed.Range.Series != 1 || pushed.Range.Samples != 3 {
		t.Fatalf("range pushdown source counts: %+v", pushed.Range)
	}
	selectMust(t, prom.ValidateSelectRangeResult(t.Context(), req, pushed.Series, *pushed.Range, caps.RangePublicKey))

	req.Aggregate = prom.AggregateRequest{Op: prom.AggregateSum, Start: 10, End: 85, Step: 25}
	headers.Del(prom.SelectSamplesHeader)
	wire = httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(wire, windowSelectRequest(t.Context(), req, headers))
	var rawWire bytes.Buffer
	selectMust(t, promwire.WriteSelectResponse(t.Context(), &rawWire, original.Series))
	if wire.Code != http.StatusOK || wire.Header().Get(prom.SelectAggregateHeader) != "" ||
		wire.Header().Get(prom.SelectRangeSignatureHeader) != "" ||
		wire.Header().Get(prom.SelectDemandCapabilitiesHeader) != "range-pushdown, range-rate-info" ||
		wire.Header().Get(prom.SelectRangePublicKeyHeader) != caps.RangePublicKey ||
		wire.Header().Get(prom.SelectRangeRateInfoHeader) != "" ||
		!bytes.Equal(wire.Body.Bytes(), rawWire.Bytes()) {
		t.Fatalf("history grouped decline: %d %v %x, want %x", wire.Code, wire.Header(), wire.Body.Bytes(), rawWire.Bytes())
	}
}

func TestPromHistoryCutoverWire(t *testing.T) {
	listener, _, _, bucket := newSelectFixtureSources(t, promwire.QueryLimits{})
	// Keep a native-only baseline against the same immutable parts.
	original := NewCarbonserverListener(nil)
	original.SetPromParts(listener.promParts)
	baseline := original.newHTTPMux()
	cutover := int64(50)
	history, err := prompart.OpenHistorySources(t.Context(), map[string]prompart.HistorySource{
		selectFixtureTenant: {FileBucket: bucket, CutoverMS: &cutover},
	})
	selectMust(t, err)
	listener.SetPromHistory(history)
	with := listener.newHTTPMux()
	for _, metric := range []string{"demo_scalar", "demo_native"} {
		t.Run(metric, func(t *testing.T) {
			fetch := func(mux *http.ServeMux) *httptest.ResponseRecorder {
				res := httptest.NewRecorder()
				req := prom.SelectRequest{Tenant: selectFixtureTenant, Start: 1, End: 100,
					Matchers: []prom.Matcher{{Name: promwire.NameLabel, Value: metric, Type: "="}}}
				headers := http.Header{}
				headers.Set(prom.SelectHistogramsHeader, "1")
				headers.Set(promCacheReadHeader, "1")
				mux.ServeHTTP(res, windowSelectRequest(t.Context(), req, headers))
				return res
			}
			want, got := fetch(baseline), fetch(with)
			if want.Code != http.StatusOK || got.Code != want.Code || !bytes.Equal(got.Body.Bytes(), want.Body.Bytes()) {
				t.Fatalf("cutover response %d %x differs from baseline %d %x", got.Code, got.Body.Bytes(), want.Code, want.Body.Bytes())
			}
			if want.Header().Get(promCacheVersionHeader) == "" || got.Header().Get(promCacheVersionHeader) != "" {
				t.Fatalf("inventory cache versions: baseline=%q cutover=%q", want.Header().Get(promCacheVersionHeader), got.Header().Get(promCacheVersionHeader))
			}
		})
	}
}
