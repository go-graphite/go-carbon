package carbonserver

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
)

func aggregateDemandRequest(tenant, metric string) prom.SelectRequest {
	return prom.SelectRequest{
		Tenant: tenant, Start: 1, End: 100,
		Matchers:  []prom.Matcher{{Name: "__name__", Value: metric, Type: "="}},
		Aggregate: prom.AggregateRequest{Op: prom.AggregateCount, Start: 20, End: 20, Lookback: 20, Grouping: []string{"region"}, MQEOrder: true},
	}
}

func TestPromSelectDemandAggregate(t *testing.T) {
	listener, _, _ := newSelectFixtureWithLimits(t, promwire.QueryLimits{})
	caps := listener.SelectCapabilities()
	if !caps.AggregateDemand || !caps.JoinKeyDemand {
		t.Fatalf("imported capabilities: %+v", caps)
	}
	req := aggregateDemandRequest(selectFixtureTenant, "demo_scalar")
	headers := http.Header{}
	headers.Set(prom.SelectAggregateHeader, prom.SelectAggregateMode)
	typed := httptest.NewRecorder()
	out, limit := listener.SelectInProcess(typed, windowSelectRequest(t.Context(), req, headers))
	if typed.Code != http.StatusOK || limit != nil || out == nil || out.Aggregate == nil ||
		*out.Aggregate != (prom.AggregateResult{Series: 1, Samples: 3}) || len(out.Series) != 1 {
		t.Fatalf("typed aggregate: %d %+v %v", typed.Code, out, limit)
	}
	row := out.Series[0]
	if !labels.Equal(row.Labels, labels.FromStrings("region", "west")) {
		t.Fatalf("aggregate labels: %s", row.Labels)
	}
	checkSelectSamples(t, row.Samples, []prom.SelectSample{{Timestamp: 20, Value: 1}})
	wire := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(wire, windowSelectRequest(t.Context(), req, headers))
	var expected bytes.Buffer
	selectMust(t, promwire.WriteSelectResponse(t.Context(), &expected, out.Series))
	if wire.Code != typed.Code || !bytes.Equal(wire.Body.Bytes(), expected.Bytes()) ||
		wire.Header().Get(prom.SelectAggregateHeader) != "1" || wire.Header().Get(prom.SelectAggregateCountsHeader) != "1 3" {
		t.Fatalf("HTTP aggregate: %d %v %x", wire.Code, wire.Header(), wire.Body.Bytes())
	}
}

func checkSelectDemandFallback(t *testing.T, listener *CarbonserverListener, req prom.SelectRequest, headers, baselineHeaders http.Header) {
	t.Helper()
	baseline := req
	baseline.Aggregate = prom.AggregateRequest{}
	baseline.JoinPeer = false
	raw := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(raw, windowSelectRequest(t.Context(), baseline, baselineHeaders))
	offered := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(offered, windowSelectRequest(t.Context(), req, headers))
	typed := httptest.NewRecorder()
	out, _ := listener.SelectInProcess(typed, windowSelectRequest(t.Context(), req, headers))
	if raw.Code != offered.Code || offered.Code != typed.Code || !bytes.Equal(raw.Body.Bytes(), offered.Body.Bytes()) ||
		offered.Header().Get(prom.SelectAggregateHeader) != "" || offered.Header().Get(prom.SelectJoinPeerHeader) != "" ||
		out != nil && (out.Aggregate != nil || out.Join != (prom.SelectJoinStats{})) {
		t.Fatalf("fallback changed: raw %d %x, offered %d %v %x, typed %d %+v", raw.Code, raw.Body.Bytes(), offered.Code, offered.Header(), offered.Body.Bytes(), typed.Code, out)
	}
}

func TestPromSelectDemandFallback(t *testing.T) {
	listener, _, _ := newSelectFixtureWithLimits(t, promwire.QueryLimits{})
	headers := http.Header{}
	headers.Set(prom.SelectAggregateHeader, prom.SelectAggregateMode)
	scalar := aggregateDemandRequest(selectFixtureTenant, "demo_scalar")
	t.Run("no offer", func(t *testing.T) {
		checkSelectDemandFallback(t, listener, scalar, nil, nil)
	})
	t.Run("unsupported operator", func(t *testing.T) {
		req := scalar
		req.Aggregate.Op = 5
		checkSelectDemandFallback(t, listener, req, headers, nil)
	})
	t.Run("finite limit", func(t *testing.T) {
		limited, _, _ := newSelectFixtureWithLimits(t, promwire.QueryLimits{MaxSamples: 2})
		checkSelectDemandFallback(t, limited, scalar, headers, nil)
		w := httptest.NewRecorder()
		response, limit := limited.SelectInProcess(w, windowSelectRequest(t.Context(), scalar, headers))
		if w.Code != http.StatusBadRequest || response != nil || limit == nil || limit.Limit != 2 {
			t.Fatalf("original samples not charged: %d %+v %+v", w.Code, response, limit)
		}
	})
	t.Run("histogram", func(t *testing.T) {
		req := aggregateDemandRequest(selectFixtureTenant, "demo_native")
		raw := http.Header{}
		raw.Set(prom.SelectHistogramsHeader, "1")
		withDemand := headers.Clone()
		withDemand.Set(prom.SelectHistogramsHeader, "1")
		checkSelectDemandFallback(t, listener, req, withDemand, raw)
	})
	for _, metric := range []string{"demo_scalar", "demo_native"} {
		t.Run("xor "+metric, func(t *testing.T) {
			raw := http.Header{}
			raw.Set(prom.SelectChunksHeader, "xor")
			raw.Set(prom.SelectHistogramsHeader, "1")
			withDemand := raw.Clone()
			withDemand.Set(prom.SelectAggregateHeader, prom.SelectAggregateMode)
			checkSelectDemandFallback(t, listener, aggregateDemandRequest(selectFixtureTenant, metric), withDemand, raw)
		})
	}
}

func TestPromSelectDemandJoinAndHistory(t *testing.T) {
	listener, _, _, bucket := newSelectFixtureSources(t, promwire.QueryLimits{})
	const historyTenant = "example.history"
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{historyTenant: filepath.Clean(bucket)})
	selectMust(t, err)
	listener.SetPromHistory(history)
	selectMust(t, listener.Listen("127.0.0.1:0"))
	legacy := aggregateDemandRequest(selectFixtureTenant, "demo_scalar")
	legacy.Aggregate = prom.AggregateRequest{}
	legacy.JoinPeer = true
	headers := http.Header{}
	headers.Set(prom.SelectMetadataHeader, "chunks")
	typed := httptest.NewRecorder()
	out, limit := listener.SelectInProcess(typed, windowSelectRequest(t.Context(), legacy, headers))
	if typed.Code != http.StatusOK || limit != nil || out == nil || !out.Join.Peer ||
		typed.Header().Get(prom.SelectDemandCapabilitiesHeader) != "source-series, range-pushdown, range-groups, range-rate-info" ||
		typed.Header().Get(prom.SelectJoinPeerHeader) != "1" || len(out.Series) != 1 || len(out.Series[0].Samples) != 3 {
		t.Fatalf("typed peer: %d %v %+v %v", typed.Code, typed.Header(), out, limit)
	}
	legacy.JoinPeer = false
	legacy.JoinLabels = []string{"region"}
	legacy.JoinKeys = []string{"\x04east"}
	legacy.JoinSeriesLimit = 1
	wire := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(wire, windowSelectRequest(t.Context(), legacy, headers))
	var expected bytes.Buffer
	selectMust(t, promwire.WriteSelectResponse(t.Context(), &expected, []prom.SelectSeries{{Labels: out.Series[0].Labels}}))
	if wire.Code != http.StatusOK || !bytes.Equal(wire.Body.Bytes(), expected.Bytes()) ||
		wire.Header().Get(prom.SelectJoinMatchedHeader) != "0" || wire.Header().Get(prom.SelectJoinSkippedHeader) != "1" ||
		wire.Header().Get(prom.SelectJoinSourceSamplesHeader) != "3" {
		t.Fatalf("HTTP key demand: %d %v %x", wire.Code, wire.Header(), wire.Body.Bytes())
	}
	req := aggregateDemandRequest(historyTenant, "demo_scalar")
	headers.Set(prom.SelectAggregateHeader, prom.SelectAggregateMode)
	checkSelectDemandFallback(t, listener, req, headers, nil)
	req.Aggregate = prom.AggregateRequest{}
	req.JoinPeer = true
	checkSelectDemandFallback(t, listener, req, headers, nil)
}

func TestPromSelectDemandBackendLimitBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name   string
		count  int
		policy func(int64) promwire.QueryLimits
	}{
		{"series", 2, func(n int64) promwire.QueryLimits { return promwire.QueryLimits{MaxFetchedSeries: n} }},
		{"chunks", 3, func(n int64) promwire.QueryLimits { return promwire.QueryLimits{MaxFetchedChunks: n} }},
		{"samples", 5, func(n int64) promwire.QueryLimits { return promwire.QueryLimits{MaxSamples: n} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener, _, _ := newSelectFixtureWithLimits(t, tc.policy(int64(tc.count)))
			for _, n := range []int{tc.count - 1, tc.count, tc.count + 1} {
				t.Run(strconv.Itoa(n), func(t *testing.T) {
					policy, err := promwire.LoadQueryLimitPolicy(tc.policy(int64(n)), "")
					selectMust(t, err)
					listener.SetPromQueryLimits(policy)
					base := prom.SelectRequest{Tenant: selectFixtureTenant, Start: 1, End: 100}
					baseHeaders := http.Header{prom.SelectHistogramsHeader: {"1"}, prom.SelectMetadataHeader: {"chunks"}}
					raw := httptest.NewRecorder()
					listener.InProcessHandler().ServeHTTP(raw, windowSelectRequest(t.Context(), base, baseHeaders))
					if (raw.Code == http.StatusOK) != (n >= tc.count) {
						t.Fatalf("ordinary Select at %d: %d %q", n, raw.Code, raw.Body.Bytes())
					}
					for _, mode := range []string{prom.SelectAggregateMode, prom.SelectRangePushdownMode, "join"} {
						req := base
						headers := baseHeaders.Clone()
						switch mode {
						case prom.SelectAggregateMode:
							req.Aggregate = aggregateDemandRequest(selectFixtureTenant, "demo_scalar").Aggregate
							headers.Set(prom.SelectAggregateHeader, mode)
						case prom.SelectRangePushdownMode:
							req.Mode, req.Func, req.Range = prom.SelectWindow, "last_over_time", 100
							req.EvalStart, req.EvalEnd, req.Step = 10, 90, 1
							headers.Set(prom.SelectAggregateHeader, mode)
						case "join":
							req.JoinLabels, req.JoinKeys, req.JoinSeriesLimit = []string{"region"}, []string{"\x04east"}, 2
						}
						offer := httptest.NewRecorder()
						listener.InProcessHandler().ServeHTTP(offer, windowSelectRequest(t.Context(), req, headers))
						if offer.Code != raw.Code || !bytes.Equal(offer.Body.Bytes(), raw.Body.Bytes()) ||
							!reflect.DeepEqual(offer.Header(), raw.Header()) {
							t.Fatalf("%s changed HTTP response: %d %v %x vs %d %v %x",
								mode, offer.Code, offer.Header(), offer.Body.Bytes(), raw.Code, raw.Header(), raw.Body.Bytes())
						}
					}
				})
			}
		})
	}
}
