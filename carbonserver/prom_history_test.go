package carbonserver

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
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
	if pushed.Range.Signature != "" {
		t.Fatalf("typed history result was signed: %+v", pushed.Range)
	}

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
			native, combined := want.Header().Get(promCacheVersionHeader), got.Header().Get(promCacheVersionHeader)
			if native == "" || combined == native || !strings.Contains(combined, promCacheLayout+"~") {
				t.Fatalf("inventory cache versions: baseline=%q cutover=%q", native, combined)
			}
			checkCacheStatus(t, with, http.MethodPost, selectFixtureTenant, cacheFixtureBody(t, combined), http.StatusNoContent)
			checkCacheStatus(t, with, http.MethodPost, selectFixtureTenant, cacheFixtureBody(t, native), http.StatusConflict)
		})
	}
	previous, _ := cacheFixtureToken(t, with, selectFixtureTenant, "1")
	moved := cutover + 1
	updated, err := prompart.OpenHistorySources(t.Context(), map[string]prompart.HistorySource{
		selectFixtureTenant: {FileBucket: bucket, CutoverMS: &moved},
	})
	selectMust(t, err)
	t.Cleanup(func() { selectMust(t, updated.Close()) })
	listener.SetPromHistory(updated)
	checkCacheStatus(t, with, http.MethodPost, selectFixtureTenant, cacheFixtureBody(t, previous), http.StatusConflict)

}

func TestPromHistoryCacheSelectLimits(t *testing.T) {
	block, _, _ := newSelectFixtureBlock(t)
	const first, second = "history.first", "history.second"
	bucket := filepath.Dir(block)
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{first: bucket, second: bucket})
	selectMust(t, err)
	t.Cleanup(func() { selectMust(t, history.Close()) })
	listener := NewCarbonserverListener(nil)
	listener.SetPromHistory(history)
	mux := listener.newHTTPMux()

	_, uncached := cacheFixtureToken(t, mux, first, "")
	version, cached := cacheFixtureToken(t, mux, first, "1")
	if !strings.HasSuffix(version, "/layout~0/0") || !bytes.Equal(uncached, cached) {
		t.Fatalf("versioned Select differs: %q, %x vs %x", version, cached, uncached)
	}
	read := cacheFixtureBody(t, version)
	checkCacheStatus(t, mux, http.MethodPost, first, read, http.StatusNoContent)
	checkCacheStatus(t, mux, http.MethodPost, second, read, http.StatusConflict)
	plain := strings.Replace(version, promCacheLayout, "", 1)
	checkCacheStatus(t, mux, http.MethodPost, first, cacheFixtureBody(t, plain), http.StatusConflict)

	policy, err := promwire.LoadQueryLimitPolicy(promwire.QueryLimits{MaxFetchedChunks: 1}, "")
	selectMust(t, err)
	listener.SetPromQueryLimits(policy)
	checkCacheStatus(t, mux, http.MethodPost, first, read, http.StatusConflict)
	limited := func(mode string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		req := prom.SelectRequest{Tenant: first, Start: 1, End: 100,
			Matchers: []prom.Matcher{{Name: promwire.NameLabel, Value: "demo_native", Type: "="}}}
		headers := http.Header{}
		headers.Set(prom.SelectHistogramsHeader, "1")
		headers.Set(promCacheReadHeader, mode)
		mux.ServeHTTP(w, windowSelectRequest(t.Context(), req, headers))
		return w
	}
	before, after := limited(""), limited("1")
	if before.Code != http.StatusBadRequest || after.Code != before.Code ||
		!bytes.Equal(before.Body.Bytes(), after.Body.Bytes()) || after.Header().Get(promCacheVersionHeader) != "" ||
		before.Header().Get("X-History-Rejected-Chunk-Series-Index") != "" ||
		after.Header().Get("X-History-Rejected-Chunk-Series-Index") != "" {
		t.Fatalf("versioned Select bypassed the fetch limit: %d %q vs %d %q", before.Code, before.Body, after.Code, after.Body)
	}
}

// spec: A primed Prometheus history cache accepts 1 immutable read before cutover and accepts 0 reads crossing cutover.
func TestPerfHistoryCacheBeforeMutableCutover(t *testing.T) {
	block, _, _ := newSelectFixtureBlock(t)
	cutover := int64(50)
	history, err := prompart.OpenHistorySources(t.Context(), map[string]prompart.HistorySource{
		selectFixtureTenant: {FileBucket: filepath.Dir(block), CutoverMS: &cutover},
	})
	selectMust(t, err)
	t.Cleanup(func() { selectMust(t, history.Close()) })
	listener := NewCarbonserverListener(nil)
	listener.SetPromParts(new(prompart.Reader))
	listener.SetPromHistory(history)
	mux := listener.newHTTPMux()
	req := prom.SelectRequest{Tenant: selectFixtureTenant, Start: 1, End: cutover - 1,
		Matchers: []prom.Matcher{cacheFixtureMatcher}}
	headers := http.Header{}
	headers.Set(promCacheReadHeader, "1")
	w := httptest.NewRecorder()
	mux.ServeHTTP(w, windowSelectRequest(t.Context(), req, headers))
	version := w.Header().Get(promCacheVersionHeader)
	if w.Code != http.StatusOK || version == "" {
		t.Fatalf("historical Select returned %d and version %q", w.Code, version)
	}
	read := cacheFixtureRead{Start: req.Start, End: req.End, Matchers: req.Matchers, Version: version}
	body, err := json.Marshal([]cacheFixtureRead{read})
	selectMust(t, err)
	checkCacheStatus(t, mux, http.MethodPost, selectFixtureTenant, body, http.StatusNoContent)
	crosses := read
	crosses.End = cutover
	body, err = json.Marshal([]cacheFixtureRead{read, crosses})
	selectMust(t, err)
	checkCacheStatus(t, mux, http.MethodPost, selectFixtureTenant, body, http.StatusConflict)

	// A Select that reaches the mutable native side cannot advertise a version.
	req.End = cutover
	w = httptest.NewRecorder()
	mux.ServeHTTP(w, windowSelectRequest(t.Context(), req, headers))
	if got := w.Header().Get(promCacheVersionHeader); got != "" {
		t.Fatalf("Select crossing into a mutable reader returned version %q", got)
	}
}

func TestPromHistoryEncodedSelectIsInProcessOnly(t *testing.T) {
	source, _, _ := newSelectFixtureBlock(t)
	const tenant = "example.history"
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{tenant: filepath.Dir(source)})
	selectMust(t, err)
	listener := NewCarbonserverListener(nil)
	listener.SetPromHistory(history)
	t.Cleanup(func() { selectMust(t, listener.Stop()) })
	selectMust(t, listener.Listen("127.0.0.1:0"))

	req := prom.SelectRequest{Tenant: tenant, Start: 1, End: 100,
		Matchers: []prom.Matcher{{Name: "__name__", Value: "demo_native", Type: "="}}}
	headers := http.Header{}
	headers.Set(prom.SelectSamplesHeader, prom.SelectHistoryChunksMode)
	headers.Set(prom.SelectHistogramsHeader, "1")
	local := httptest.NewRecorder()
	response, limit := listener.SelectInProcess(local, windowSelectRequest(t.Context(), req, headers))
	if local.Code != http.StatusOK || limit != nil || response == nil || len(response.Series) != 1 {
		t.Fatalf("local history: status=%d response=%+v limit=%v", local.Code, response, limit)
	}
	row := response.Series[0]
	if row.Encoded == nil || row.Samples != nil {
		t.Fatalf("expected encoded local row: %+v", row)
	}
	defaultHeaders := headers.Clone()
	defaultHeaders.Del(prom.SelectSamplesHeader)
	wire := func(headers http.Header) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		listener.InProcessHandler().ServeHTTP(w, windowSelectRequest(t.Context(), req, headers))
		return w
	}
	got, want := wire(headers), wire(defaultHeaders)
	if got.Code != http.StatusOK || want.Code != got.Code || !bytes.Equal(got.Body.Bytes(), want.Body.Bytes()) {
		t.Fatalf("wire request with local offer changed reply: %d %x vs %d %x", got.Code, got.Body.Bytes(), want.Code, want.Body.Bytes())
	}
}
