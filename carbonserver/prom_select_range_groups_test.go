package carbonserver

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"google.golang.org/protobuf/encoding/protowire"
)

// spec: An in-process grouped range response carries 0 signatures while its wire counterpart is signed.
func TestPerfInProcessRangeSkipsSignature(t *testing.T) {
	listener, scalar, _ := newSelectFixtureWithLimits(t, promwire.QueryLimits{})
	caps := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(caps, httptest.NewRequest(http.MethodGet, prom.SelectCapabilitiesPath, nil))
	var advertised prom.SelectCapabilities
	selectMust(t, json.Unmarshal(caps.Body.Bytes(), &advertised))
	if caps.Code != http.StatusOK || !advertised.RangePushdown || !advertised.RangeGroups {
		t.Fatalf("capabilities %d %s", caps.Code, caps.Body.String())
	}
	raw := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(raw, selectFixtureRequest(t.Context(), "demo_scalar"))
	if raw.Code != http.StatusOK ||
		raw.Header().Get(prom.SelectDemandCapabilitiesHeader) != "range-pushdown, range-groups, range-rate-info" ||
		raw.Header().Get(prom.SelectAggregateHeader) != "" {
		t.Fatalf("ordinary select %d %v", raw.Code, raw.Header())
	}
	req := prom.SelectRequest{Tenant: selectFixtureTenant, Start: 1, End: 100, Mode: prom.SelectWindow,
		EvalStart: 10, EvalEnd: 90, Range: 100, Step: 1, Func: "last_over_time",
		Matchers:  []prom.Matcher{{Name: "__name__", Value: "demo_scalar", Type: "="}},
		Aggregate: prom.AggregateRequest{Op: prom.AggregateMax, Start: 10, End: 90, Step: 1, Lookback: 5},
	}
	headers := http.Header{}
	headers.Set(prom.SelectAggregateHeader, prom.SelectRangePushdownMode)
	local := httptest.NewRecorder()
	typed, limit := listener.SelectInProcess(local, windowSelectRequest(t.Context(), req, headers))
	if local.Code != http.StatusOK || limit != nil || typed == nil || typed.Range == nil || len(typed.Series) != 1 {
		t.Fatalf("typed grouped response %d %+v %v", local.Code, typed, limit)
	}
	stamp, row := typed.Range, typed.Series[0]
	if stamp.Series != 1 || stamp.Samples != int64(len(scalar)) || len(row.Samples) != 81 ||
		!slices.Equal(row.RangeOrder, []uint32{1, 81}) {
		t.Fatalf("source counts or runs: %+v %+v", stamp, row.RangeOrder)
	}
	if stamp.Signature != "" || local.Header().Get(prom.SelectRangeSignatureHeader) != "" {
		t.Fatal("typed grouped result was signed")
	}

	wire := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(wire, windowSelectRequest(t.Context(), req, headers))
	if wire.Code != http.StatusOK || wire.Header().Get(prom.SelectAggregateHeader) != prom.SelectRangePushdownMode ||
		wire.Header().Get(prom.SelectAggregateCountsHeader) != "1 3" || wire.Header().Get(prom.SelectRangeSignatureHeader) == "" {
		t.Fatalf("grouped wire response %d %v", wire.Code, wire.Header())
	}
	payload := wire.Body.Bytes()
	if len(payload) < 6 || !bytes.Equal(payload[:3], []byte{8, 5, 18}) {
		t.Fatalf("expected a v5 series frame: %x", payload)
	}
	frame, n := protowire.ConsumeBytes(payload[3:])
	if n < 0 || !bytes.Equal(payload[n+3:], []byte{32, 1}) {
		t.Fatalf("missing v5 completion: %x", payload)
	}
	var order []uint32
	var points []prom.SelectSample
	for len(frame) != 0 {
		field, kind, n := protowire.ConsumeTag(frame)
		if n < 0 || kind != protowire.BytesType {
			t.Fatalf("invalid range frame field: %x", frame)
		}
		data, size := protowire.ConsumeBytes(frame[n:])
		if size < 0 {
			t.Fatalf("invalid range frame value: %x", frame)
		}
		frame = frame[n+size:]
		switch field {
		case 6:
			chunkBytes, length := protowire.ConsumeBytes(data)
			if length != len(data) {
				t.Fatalf("expected one XOR chunk: %x", data)
			}
			chunk, err := chunkenc.FromData(chunkenc.EncXOR, chunkBytes)
			selectMust(t, err)
			it := chunk.Iterator(nil)
			for it.Next() == chunkenc.ValFloat {
				ts, value := it.At()
				points = append(points, prom.SelectSample{Timestamp: ts, Value: value})
			}
			selectMust(t, it.Err())
		case 8:
			for len(data) != 0 {
				entry, length := protowire.ConsumeVarint(data)
				if length < 0 {
					t.Fatalf("invalid contributor run: %x", data)
				}
				order = append(order, uint32(entry))
				data = data[length:]
			}
		}
	}
	checkSelectSamples(t, points, row.Samples)
	if !slices.Equal(row.RangeOrder, order) {
		t.Fatalf("wire runs %v, typed runs %v", order, row.RangeOrder)
	}
	row.Samples, row.RangeOrder = points, order
	signed := *stamp
	signed.Signature = wire.Header().Get(prom.SelectRangeSignatureHeader)
	selectMust(t, prom.ValidateSelectRangeResult(t.Context(), req, []prom.SelectSeries{row}, signed, advertised.RangePublicKey))
}

func TestPromSelectRangeOffersDecline(t *testing.T) {
	listener, _, _ := newSelectFixtureWithLimits(t, promwire.QueryLimits{})
	req := prom.SelectRequest{Tenant: selectFixtureTenant, Start: 1, End: 100, Mode: prom.SelectWindow,
		EvalStart: 10, EvalEnd: 85, Range: 16, Step: 25, Func: "last_over_time",
		Matchers:  []prom.Matcher{{Name: "__name__", Value: "demo_scalar", Type: "="}},
		Aggregate: prom.AggregateRequest{Op: prom.AggregateMax, Start: 10, End: 85, Step: 25, Lookback: 5},
	}
	raw := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(raw, selectFixtureRequest(t.Context(), "demo_scalar"))
	for _, tc := range []struct {
		name, offer string
		mutate      func(*prom.SelectRequest)
		addField    bool
	}{
		{name: "unknown offer", offer: "42"},
		{name: "unknown window mode", mutate: func(r *prom.SelectRequest) { r.Mode = 9 }},
		{name: "unknown grouping operation", mutate: func(r *prom.SelectRequest) { r.Aggregate.Op = 112 }},
		{name: "unknown function", mutate: func(r *prom.SelectRequest) { r.Func = "unknown_over_time" }},
		{name: "mismatched grids", mutate: func(r *prom.SelectRequest) { r.Aggregate.Step++ }},
		{name: "unknown hint field", addField: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := req
			if tc.mutate != nil {
				tc.mutate(&request)
			}
			encoded := prom.EncodeSelectRequest(request)
			if tc.addField {
				encoded = protowire.AppendFixed64(protowire.AppendTag(encoded, 99, protowire.Fixed64Type), 1)
			}
			handlerRequest := httptest.NewRequestWithContext(t.Context(), http.MethodPost, prom.SelectPath, bytes.NewReader(encoded))
			offer := tc.offer
			if offer == "" {
				offer = prom.SelectRangePushdownMode
			}
			handlerRequest.Header.Set(prom.SelectAggregateHeader, offer)
			w := httptest.NewRecorder()
			listener.InProcessHandler().ServeHTTP(w, handlerRequest)
			if raw.Code != http.StatusOK || w.Code != raw.Code || !bytes.Equal(w.Body.Bytes(), raw.Body.Bytes()) ||
				w.Header().Get(prom.SelectAggregateHeader) != "" || w.Header().Get(prom.SelectRangeSignatureHeader) != "" {
				t.Fatalf("declined offer: %d %v %x, raw %d %x", w.Code, w.Header(), w.Body.Bytes(), raw.Code, raw.Body.Bytes())
			}
		})
	}
}

func TestPromSelectRangeRateInfoWire(t *testing.T) {
	listener, _, _ := newSelectFixtureWithLimits(t, promwire.QueryLimits{})
	req := prom.SelectRequest{Tenant: selectFixtureTenant, Start: 1, End: 100, Mode: prom.SelectWindow,
		EvalStart: 90, EvalEnd: 90, Range: 100, Func: "rate",
		Matchers:  []prom.Matcher{{Name: "__name__", Value: "demo_scalar", Type: "="}},
		Aggregate: prom.AggregateRequest{Op: prom.AggregateMax, Start: 90, End: 90, Lookback: 5},
	}
	headers := http.Header{}
	headers.Set(prom.SelectAggregateHeader, prom.SelectRangePushdownMode)

	raw := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(raw, selectFixtureRequest(t.Context(), "demo_scalar"))
	declined := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(declined, windowSelectRequest(t.Context(), req, headers))
	if declined.Code != raw.Code || !bytes.Equal(declined.Body.Bytes(), raw.Body.Bytes()) ||
		declined.Header().Get(prom.SelectAggregateHeader) != "" ||
		declined.Header().Get(prom.SelectRangeRateInfoHeader) != "" {
		t.Fatalf("unexpected unhinted response: %d %v", declined.Code, declined.Header())
	}
	publicKey := listener.SelectCapabilities().RangePublicKey
	if raw.Header().Get(prom.SelectRangePublicKeyHeader) != publicKey || len(publicKey) != 64 {
		t.Fatalf("ordinary response did not advertise the range key: %v", raw.Header())
	}
	req.RangeRateInfo = true
	w := httptest.NewRecorder()
	typed, limit := listener.SelectInProcess(w, windowSelectRequest(t.Context(), req, headers))
	if w.Code != http.StatusOK || limit != nil || typed == nil || typed.Range == nil ||
		!slices.Equal(typed.Range.RateInfoNames, []string{"demo_scalar"}) ||
		w.Header().Get(prom.SelectRangeRateInfoHeader) != "" {
		t.Fatalf("hinted response: %d %v %+v %v", w.Code, w.Header(), typed, limit)
	}
	if typed.Range.Signature != "" {
		t.Fatalf("typed rate info was signed: %+v", typed.Range)
	}
	wire := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(wire, windowSelectRequest(t.Context(), req, headers))
	if wire.Code != http.StatusOK || wire.Header().Get(prom.SelectRangeRateInfoHeader) != "ZGVtb19zY2FsYXI" {
		t.Fatalf("wire rate info: %d %v", wire.Code, wire.Header())
	}
	stamp := *typed.Range
	stamp.Signature = wire.Header().Get(prom.SelectRangeSignatureHeader)
	selectMust(t, prom.ValidateSelectRangeResult(t.Context(), req, typed.Series, stamp, publicKey))
}
