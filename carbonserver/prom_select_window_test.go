package carbonserver

import (
	"bytes"
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"testing"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"google.golang.org/protobuf/encoding/protowire"
)

func windowSelectRequest(ctx context.Context, req prom.SelectRequest, headers http.Header) *http.Request {
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, prom.SelectPath, bytes.NewReader(prom.EncodeSelectRequest(req)))
	if headers != nil {
		r.Header = headers.Clone()
	}
	r.Header.Set("X-Scope-OrgID", req.Tenant)
	return r
}

func TestPromSelectWindowWireAndFallback(t *testing.T) {
	listener, scalar, _ := newSelectFixtureWithLimits(t, promwire.QueryLimits{})
	caps := listener.SelectCapabilities()
	if !caps.ReadWindows || !caps.RangePushdown || len(caps.RangePublicKey) != 64 {
		t.Fatalf("missing range negotiation: %+v", caps)
	}
	req := prom.SelectRequest{
		Tenant: selectFixtureTenant, Start: 1, End: 100, Mode: prom.SelectWindow,
		EvalStart: 10, EvalEnd: 89, Range: 16, Step: 25, Func: "last_over_time",
		Matchers: []prom.Matcher{{Name: "__name__", Value: "demo_scalar", Type: "="}},
	}
	headers := http.Header{}
	headers.Set(prom.SelectAggregateHeader, prom.SelectRangePushdownMode)
	local := httptest.NewRecorder()
	out, limit := listener.SelectInProcess(local, windowSelectRequest(t.Context(), req, headers))
	if local.Code != 200 || out == nil || out.Range == nil || len(out.Series) != 1 || limit != nil {
		t.Fatalf("typed range: status %d, response %+v limit %v", local.Code, out, limit)
	}
	checkSelectSamples(t, out.Series[0].Samples, []prom.SelectSample{
		{Timestamp: 10, Value: scalar[0].Value}, {Timestamp: 85, Value: scalar[2].Value},
	})
	if out.Range.Signature != "" || local.Header().Get(prom.SelectRangeSignatureHeader) != "" {
		t.Fatal("typed range result was signed")
	}
	wire := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(wire, windowSelectRequest(t.Context(), req, headers))
	var encoded bytes.Buffer
	selectMust(t, promwire.WriteSelectResponse(t.Context(), &encoded, out.Series))
	if wire.Code != local.Code || !bytes.Equal(wire.Body.Bytes(), encoded.Bytes()) ||
		wire.Header().Get(prom.SelectAggregateCountsHeader) != "1 3" ||
		wire.Header().Get(prom.SelectAggregateHeader) != prom.SelectRangePushdownMode {
		t.Fatalf("wire and typed range differ: %d %v %x", wire.Code, wire.Header(), wire.Body.Bytes())
	}

	stamp := *out.Range
	stamp.Signature = wire.Header().Get(prom.SelectRangeSignatureHeader)
	selectMust(t, prom.ValidateSelectRangeResult(t.Context(), req, out.Series, stamp, caps.RangePublicKey))

	legacy := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(legacy, selectFixtureRequest(t.Context(), "demo_scalar"))
	req.Mode = 0
	off := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(off, windowSelectRequest(t.Context(), req, headers))
	if off.Code != legacy.Code || !bytes.Equal(off.Body.Bytes(), legacy.Body.Bytes()) || off.Header().Get(prom.SelectRangeSignatureHeader) != "" {
		t.Fatalf("legacy fallback changed: %d %x %v", off.Code, off.Body.Bytes(), off.Header())
	}
	// A sample type declined by the range evaluator returns the untouched
	// samples to the caller, which can still evaluate the function.
	req.Mode = prom.SelectWindow
	req.Matchers[0].Value = "demo_native"
	headers.Set(prom.SelectHistogramsHeader, "1")
	native := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(native, selectFixtureRequestWithHeaders(t.Context(), "demo_native", headers))
	fallback := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(fallback, windowSelectRequest(t.Context(), req, headers))
	if fallback.Code != native.Code || !bytes.Equal(fallback.Body.Bytes(), native.Body.Bytes()) ||
		fallback.Header().Get(prom.SelectAggregateHeader) != "" || fallback.Header().Get(prom.SelectRangeSignatureHeader) != "" {
		t.Fatalf("declined range changed native samples: %d %v", fallback.Code, fallback.Header())
	}
}

func TestPromSelectWindowXORHistogramAndLimits(t *testing.T) {
	listener, scalar, native := newSelectFixtureWithLimits(t, promwire.QueryLimits{})
	req := prom.SelectRequest{
		Tenant: selectFixtureTenant, Start: 1, End: 100, Mode: prom.SelectLatest,
		EvalStart: 10, EvalEnd: 86, Lookback: 6, Step: 25,
		Matchers: []prom.Matcher{{Name: "__name__", Value: "demo_scalar", Type: "="}},
	}
	headers := http.Header{}
	headers.Set(prom.SelectChunksHeader, "xor")
	headers.Set(prom.SelectHistogramsHeader, "1")
	for _, tc := range []struct {
		metric  string
		version byte
		want    []prom.SelectSample
	}{
		{"demo_scalar", 5, []prom.SelectSample{scalar[0], scalar[2]}},
		{"demo_native", 3, native[1:]},
	} {
		t.Run(tc.metric, func(t *testing.T) {
			req.Matchers[0].Value = tc.metric
			local := httptest.NewRecorder()
			out, limit := listener.SelectInProcess(local, windowSelectRequest(t.Context(), req, headers))
			if local.Code != 200 || out == nil || len(out.Series) != 1 || limit != nil {
				t.Fatalf("window result: %d %+v %v", local.Code, out, limit)
			}
			row := out.Series[0]
			points := row.Samples
			if tc.version == 5 {
				length, n := protowire.ConsumeVarint(row.XORChunks)
				if n <= 0 || length != uint64(len(row.XORChunks)-n) {
					t.Fatalf("invalid XOR frame: %x", row.XORChunks)
				}
				chunk, err := chunkenc.FromData(chunkenc.EncXOR, row.XORChunks[n:])
				selectMust(t, err)
				iter := chunk.Iterator(nil)
				for iter.Next() == chunkenc.ValFloat {
					ts, value := iter.At()
					points = append(points, prom.SelectSample{Timestamp: ts, Value: value})
				}
				selectMust(t, iter.Err())
			}
			checkSelectSamples(t, points, tc.want)
			if tc.version == 3 && !math.Signbit(points[0].Histogram.Float.Sum) {
				t.Fatal("histogram sum lost its sign bit")
			}
			wire := httptest.NewRecorder()
			listener.InProcessHandler().ServeHTTP(wire, windowSelectRequest(t.Context(), req, headers))
			var encoded bytes.Buffer
			selectMust(t, promwire.WriteSelectEncoding(t.Context(), &encoded, out.Series, tc.version))
			if wire.Code != local.Code || !bytes.Equal(wire.Body.Bytes(), encoded.Bytes()) {
				t.Fatalf("window wire/typed differ: status %d", wire.Code)
			}
		})
	}
}

func TestPromSelectWindowLimitFallback(t *testing.T) {
	listener, _, _ := newSelectFixture(t)
	req := prom.SelectRequest{
		Tenant: selectFixtureTenant, Start: 1, End: 100, Mode: prom.SelectWindow,
		EvalStart: 10, EvalEnd: 86, Range: 6, Step: 25, Func: "count_over_time",
	}
	headers := http.Header{}
	headers.Set(prom.SelectAggregateHeader, prom.SelectRangePushdownMode)
	req.Aggregate = prom.AggregateRequest{Op: prom.AggregateSum, Start: 10, End: 85, Step: 25}
	for _, typed := range []bool{false, true} {
		w := httptest.NewRecorder()
		if typed {
			out, limit := listener.SelectInProcess(w, windowSelectRequest(t.Context(), req, headers))
			if out != nil || limit == nil || limit.Limit != 4 {
				t.Fatalf("typed limit %+v %+v", out, limit)
			}
		} else {
			listener.InProcessHandler().ServeHTTP(w, windowSelectRequest(t.Context(), req, headers))
		}
		legacy := httptest.NewRecorder()
		listener.InProcessHandler().ServeHTTP(legacy, selectFixtureRequest(t.Context(), ""))
		if w.Code != http.StatusBadRequest || w.Code != legacy.Code || !bytes.Equal(w.Body.Bytes(), legacy.Body.Bytes()) {
			t.Fatalf("G17 limit changed: %d %q vs %d %q", w.Code, w.Body.Bytes(), legacy.Code, legacy.Body.Bytes())
		}
	}
}
