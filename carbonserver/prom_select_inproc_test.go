package carbonserver

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/klauspost/compress/zstd"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"google.golang.org/protobuf/encoding/protowire"
)

const selectFixtureTenant = "demo"

func selectMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func newSelectFixture(t *testing.T) (*CarbonserverListener, []prom.SelectSample, []prom.SelectSample) {
	t.Helper()
	return newSelectFixtureWithLimits(t, promwire.QueryLimits{MaxSamples: 4})
}

func newSelectFixtureWithLimits(t *testing.T, limits promwire.QueryLimits) (*CarbonserverListener, []prom.SelectSample, []prom.SelectSample) {
	t.Helper()
	listener, scalars, histograms, _ := newSelectFixtureSources(t, limits)
	selectMust(t, listener.Listen("127.0.0.1:0"))
	return listener, scalars, histograms
}

func newSelectFixtureBlock(t *testing.T) (string, []prom.SelectSample, []prom.SelectSample) {
	t.Helper()
	const id = "00000000000000000000000002"
	source := filepath.Join(t.TempDir(), id)
	selectMust(t, os.Mkdir(source, 0700))
	selectMust(t, os.WriteFile(filepath.Join(source, "meta.json"), []byte(`{"ulid":"`+id+`","version":1,"minTime":1,"maxTime":101}`), 0600))
	cw, err := chunks.NewWriter(filepath.Join(source, "chunks"))
	selectMust(t, err)
	t.Cleanup(func() { _ = cw.Close() })
	iw, err := index.NewWriter(t.Context(), filepath.Join(source, "index"))
	selectMust(t, err)
	t.Cleanup(func() { _ = iw.Close() })
	for _, symbol := range []string{"__name__", "demo_native", "demo_scalar", "region", "west"} {
		selectMust(t, iw.AddSymbol(symbol))
	}

	intChunk := chunkenc.NewHistogramChunk()
	intApp, err := intChunk.Appender()
	selectMust(t, err)
	_, _, _, err = intApp.AppendHistogram(nil, 0, 40, &histogram.Histogram{
		CounterResetHint: histogram.GaugeType, Schema: 1, ZeroThreshold: 0.001, ZeroCount: 1, Count: 3, Sum: 1.5,
		PositiveSpans: []histogram.Span{{Offset: 1, Length: 1}}, PositiveBuckets: []int64{2},
	}, true)
	selectMust(t, err)
	floatChunk := chunkenc.NewFloatHistogramChunk()
	floatApp, err := floatChunk.Appender()
	selectMust(t, err)
	_, _, _, err = floatApp.AppendFloatHistogram(nil, 0, 60, &histogram.FloatHistogram{
		CounterResetHint: histogram.GaugeType, Schema: 1, ZeroThreshold: 0.001, ZeroCount: 0.5, Count: 2, Sum: math.Copysign(0, -1),
		NegativeSpans: []histogram.Span{{Offset: -1, Length: 1}}, NegativeBuckets: []float64{1.5},
	}, true)
	selectMust(t, err)
	integer := intChunk.Iterator(nil)
	if integer.Next() != chunkenc.ValHistogram {
		t.Fatal("missing integer histogram fixture")
	}
	it, ih := integer.AtHistogram(nil)
	floating := floatChunk.Iterator(nil)
	if floating.Next() != chunkenc.ValFloatHistogram {
		t.Fatal("missing float histogram fixture")
	}
	ft, fh := floating.AtFloatHistogram(nil)
	histograms := []prom.SelectSample{
		{Timestamp: it, Histogram: &histogramwire.Histogram{Timestamp: it, Int: ih}},
		{Timestamp: ft, Histogram: &histogramwire.Histogram{Timestamp: ft, Float: fh}},
	}
	native := []chunks.Meta{{Chunk: intChunk, MinTime: it, MaxTime: it}, {Chunk: floatChunk, MinTime: ft, MaxTime: ft}}
	selectMust(t, cw.WriteChunks(native...))
	selectMust(t, iw.AddSeries(storage.SeriesRef(1), selectFixtureLabels("demo_native"), native...))

	scalars := []prom.SelectSample{
		{Timestamp: 10, Value: math.Copysign(0, -1)},
		{Timestamp: 25, Value: math.Float64frombits(value.StaleNaN)},
		{Timestamp: 80, Value: math.Float64frombits(0x7ff800000000003a)},
	}
	xor := chunkenc.NewXORChunk()
	app, err := xor.Appender()
	selectMust(t, err)
	for _, p := range scalars {
		app.Append(0, p.Timestamp, p.Value)
	}
	floatMeta := []chunks.Meta{{Chunk: xor, MinTime: 10, MaxTime: 80}}
	selectMust(t, cw.WriteChunks(floatMeta...))
	selectMust(t, iw.AddSeries(storage.SeriesRef(2), selectFixtureLabels("demo_scalar"), floatMeta...))
	selectMust(t, iw.Close())
	selectMust(t, cw.Close())
	return source, scalars, histograms
}

func newSelectFixtureSources(t *testing.T, limits promwire.QueryLimits) (*CarbonserverListener, []prom.SelectSample, []prom.SelectSample, string) {
	t.Helper()
	source, scalars, histograms := newSelectFixtureBlock(t)
	root := t.TempDir()
	_, err := prompart.ImportBatch(t.Context(), prompart.BatchImportOptions{
		Source: source, Tenant: selectFixtureTenant, Root: root,
		BatchSeries: 1, PartBytes: prompart.DefaultPartBytes, PrepareIndexImages: true,
	})
	selectMust(t, err)
	reader, err := prompart.OpenReaderWithOptions(t.Context(), root, prompart.ReaderOptions{
		UseImportedIndexes: true, SelectWorkers: 2, RowReadBytes: 64 << 10,
	})
	selectMust(t, err)
	listener := NewCarbonserverListener(nil)
	listener.SetPromParts(reader)
	t.Cleanup(func() { selectMust(t, listener.Stop()) })
	policy, err := promwire.LoadQueryLimitPolicy(limits, "")
	selectMust(t, err)
	listener.SetPromQueryLimits(policy)
	return listener, scalars, histograms, filepath.Dir(source)
}

func selectFixtureLabels(metric string) labels.Labels {
	return labels.FromStrings("__name__", metric, "region", "west")
}

func selectField(dst []byte, n protowire.Number, b []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(dst, n, protowire.BytesType), b)
}

func selectFixtureRequest(ctx context.Context, metric string) *http.Request {
	body := selectField([]byte{8, 1}, 2, []byte(selectFixtureTenant))
	if metric != "" {
		matcher := selectField(nil, 1, []byte("__name__"))
		matcher = selectField(matcher, 2, []byte(metric))
		matcher = selectField(matcher, 3, []byte("="))
		body = selectField(body, 3, matcher)
	}
	body = append(body, 0x20, 1, 0x28, 100)
	r := httptest.NewRequestWithContext(ctx, http.MethodPost, prom.SelectPath, bytes.NewReader(body))
	r.Header.Set("X-Scope-OrgID", selectFixtureTenant)
	return r
}

func checkSelectSamples(t *testing.T, got, want []prom.SelectSample) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d samples, want %d", len(got), len(want))
	}
	for i, p := range got {
		w := want[i]
		if p.Timestamp != w.Timestamp || p.StartTimestamp != w.StartTimestamp || math.Float64bits(p.Value) != math.Float64bits(w.Value) {
			t.Fatalf("sample %d got %+v, want %+v", i, p, w)
		}
		if (p.Histogram == nil) != (w.Histogram == nil) || p.Histogram != nil && !p.Histogram.Equal(*w.Histogram) {
			t.Fatalf("sample %d histogram got %+v, want %+v", i, p.Histogram, w.Histogram)
		}
	}
}

func TestPromSelectTypedParity(t *testing.T) {
	listener, scalars, _ := newSelectFixture(t)
	var want bytes.Buffer
	selectMust(t, promwire.WriteSelectResponse(t.Context(), &want, []prom.SelectSeries{{Labels: selectFixtureLabels("demo_scalar"), Samples: scalars}}))
	for _, packed := range []bool{false, true} {
		r := selectFixtureRequest(t.Context(), "demo_scalar")
		if packed {
			r.Header.Set(prom.SelectSamplesHeader, "packed")
		}
		raw := httptest.NewRecorder()
		listener.InProcessHandler().ServeHTTP(raw, r)
		if raw.Code != http.StatusOK || !bytes.Equal(raw.Body.Bytes(), want.Bytes()) {
			t.Fatalf("HTTP response %d %x, expected %x", raw.Code, raw.Body.Bytes(), want.Bytes())
		}
		local := httptest.NewRecorder()
		out, limit := listener.SelectInProcess(local, selectFixtureRequestWithHeaders(t.Context(), "demo_scalar", r.Header))
		if local.Code != raw.Code || local.Body.Len() != 0 || limit != nil || out == nil || len(out.Series) != 1 {
			t.Fatalf("typed select status=%d body=%q result=%+v limit=%v", local.Code, local.Body.String(), out, limit)
		}
		row := out.Series[0]
		if !labels.Equal(row.Labels, selectFixtureLabels("demo_scalar")) {
			t.Fatalf("typed labels %s", row.Labels)
		}
		if packed {
			if row.Packed == nil || len(row.Samples) != 0 {
				t.Fatalf("expected packed typed floats, got %+v", row)
			}
			block := row.Packed
			var points []prom.SelectSample
			var previous int64
			for data := block.TimestampDeltas; len(data) != 0; {
				delta, n := binary.Uvarint(data)
				if n <= 0 || 8*len(points)+8 > len(block.Values) {
					t.Fatal("invalid packed sample columns")
				}
				previous += protowire.DecodeZigZag(delta)
				v := math.Float64frombits(binary.LittleEndian.Uint64(block.Values[8*len(points):]))
				points = append(points, prom.SelectSample{Timestamp: previous, Value: v})
				data = data[n:]
			}
			checkSelectSamples(t, points, scalars)
		} else {
			checkSelectSamples(t, row.Samples, scalars)
		}
		var encoded bytes.Buffer
		selectMust(t, promwire.WriteSelectResponse(t.Context(), &encoded, out.Series))
		if !bytes.Equal(encoded.Bytes(), raw.Body.Bytes()) {
			t.Fatal("typed response encoded to different v1 bytes")
		}
	}
	out, _ := listener.SelectInProcess(httptest.NewRecorder(), selectFixtureRequest(t.Context(), "demo_scalar"))
	if out == nil {
		t.Fatal("missing typed result before close")
	}
	selectMust(t, listener.Stop())
	if !labels.Equal(out.Series[0].Labels, selectFixtureLabels("demo_scalar")) {
		t.Fatal("typed labels did not survive reader close")
	}
	checkSelectSamples(t, out.Series[0].Samples, scalars)
}

func TestPromSelectChunkMetadataWithoutSamples(t *testing.T) {
	listener, _, _ := newSelectFixtureWithLimits(t, promwire.QueryLimits{})
	for _, tc := range []struct {
		name       string
		start, end byte
		metadata   bool
		wantRows   int
	}{
		{"legacy", 30, 35, false, 0},
		{"overlapping chunk", 30, 35, true, 1},
		{"outside chunk", 90, 100, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := func() *http.Request {
				r := selectFixtureRequest(t.Context(), "demo_scalar")
				body, err := io.ReadAll(r.Body)
				selectMust(t, err)
				body[len(body)-3], body[len(body)-1] = tc.start, tc.end
				r.Body = io.NopCloser(bytes.NewReader(body))
				if tc.metadata {
					r.Header.Set(prom.SelectMetadataHeader, "chunks")
				}
				return r
			}
			typed := httptest.NewRecorder()
			out, limit := listener.SelectInProcess(typed, request())
			if typed.Code != http.StatusOK || limit != nil || out == nil || len(out.Series) != tc.wantRows {
				t.Fatalf("typed status=%d result=%+v limit=%v, want %d rows", typed.Code, out, limit, tc.wantRows)
			}
			if tc.wantRows == 1 {
				row := out.Series[0]
				if !labels.Equal(row.Labels, selectFixtureLabels("demo_scalar")) || len(row.Samples) != 0 || row.Packed != nil {
					t.Fatalf("unexpected metadata row: %+v", row)
				}
			}
			wire := httptest.NewRecorder()
			listener.InProcessHandler().ServeHTTP(wire, request())
			var want bytes.Buffer
			selectMust(t, promwire.WriteSelectResponse(t.Context(), &want, out.Series))
			if wire.Code != http.StatusOK || !bytes.Equal(wire.Body.Bytes(), want.Bytes()) {
				t.Fatalf("wire status=%d body=%x, want %x", wire.Code, wire.Body, want.Bytes())
			}
			for _, reply := range []*httptest.ResponseRecorder{typed, wire} {
				got := reply.Header().Get(prom.SelectDemandCapabilitiesHeader)
				if tc.metadata != slices.Contains(strings.Split(got, ", "), prom.SelectSourceSeriesCapability) {
					t.Fatalf("source-series capability %q, metadata requested=%t", got, tc.metadata)
				}
			}
		})
	}
}

func selectFixtureRequestWithHeaders(ctx context.Context, metric string, headers http.Header) *http.Request {
	r := selectFixtureRequest(ctx, metric)
	r.Header = headers.Clone()
	return r
}

func TestPromSelectXORAndHistogramFallback(t *testing.T) {
	listener, scalars, histograms := newSelectFixture(t)
	headers := http.Header{}
	headers.Set(prom.SelectChunksHeader, "xor")
	headers.Set(prom.SelectHistogramsHeader, "1")
	for _, tc := range []struct {
		metric  string
		version byte
		want    []prom.SelectSample
	}{
		{"demo_scalar", 5, scalars},
		{"demo_native", 3, histograms},
	} {
		t.Run(tc.metric, func(t *testing.T) {
			local := httptest.NewRecorder()
			out, limit := listener.SelectInProcess(local, selectFixtureRequestWithHeaders(t.Context(), tc.metric, headers))
			if local.Code != http.StatusOK || local.Body.Len() != 0 || limit != nil || out == nil || len(out.Series) != 1 {
				t.Fatalf("typed response %d %q %+v %v", local.Code, local.Body.Bytes(), out, limit)
			}
			row := out.Series[0]
			if !labels.Equal(row.Labels, selectFixtureLabels(tc.metric)) {
				t.Fatalf("labels %s", row.Labels)
			}
			if tc.version == 5 {
				size, n := binary.Uvarint(row.XORChunks)
				if n <= 0 || size != uint64(len(row.XORChunks)-n) || len(row.Samples) != 0 {
					t.Fatalf("invalid typed XOR frame %x", row.XORChunks)
				}
				chunk, err := chunkenc.FromData(chunkenc.EncXOR, row.XORChunks[n:])
				selectMust(t, err)
				it := chunk.Iterator(nil)
				var points []prom.SelectSample
				for it.Next() == chunkenc.ValFloat {
					ts, v := it.At()
					points = append(points, prom.SelectSample{Timestamp: ts, Value: v})
				}
				selectMust(t, it.Err())
				checkSelectSamples(t, points, tc.want)
			} else {
				if len(row.XORChunks) != 0 || row.Packed != nil {
					t.Fatal("histograms must fall back to ordinary typed samples")
				}
				checkSelectSamples(t, row.Samples, tc.want)
			}
			raw := httptest.NewRecorder()
			listener.InProcessHandler().ServeHTTP(raw, selectFixtureRequestWithHeaders(t.Context(), tc.metric, headers))
			var encoded bytes.Buffer
			selectMust(t, promwire.WriteSelectEncoding(t.Context(), &encoded, out.Series, tc.version))
			if raw.Code != local.Code || !bytes.HasPrefix(raw.Body.Bytes(), []byte{8, tc.version}) || !bytes.Equal(encoded.Bytes(), raw.Body.Bytes()) {
				t.Fatalf("HTTP version/status/body differ from typed v%d (%d bytes)", tc.version, raw.Body.Len())
			}
			frame, rest := selectTakeField(t, raw.Body.Bytes()[2:], 2)
			for range row.Labels.Len() {
				_, frame = selectTakeField(t, frame, 1)
			}
			if tc.version == 5 {
				var data []byte
				data, frame = selectTakeField(t, frame, 6)
				if !bytes.Equal(data, row.XORChunks) || !bytes.Equal(rest, []byte{0x20, 1}) {
					t.Fatal("missing v5 XOR data or completion marker")
				}
			} else {
				for _, want := range tc.want {
					var data []byte
					data, frame = selectTakeField(t, frame, 5)
					var decoded histogramwire.Histogram
					selectMust(t, decoded.Unmarshal(data))
					if !decoded.Equal(*want.Histogram) {
						t.Fatalf("wire histogram %+v differs from TSDB %+v", decoded, want.Histogram)
					}
				}
				if len(rest) != 0 {
					t.Fatalf("extra v3 response fields: %x", rest)
				}
			}
			if len(frame) != 0 {
				t.Fatalf("extra series fields: %x", frame)
			}
		})
	}
	plain := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(plain, selectFixtureRequest(t.Context(), "demo_native"))
	if plain.Code != http.StatusUnprocessableEntity || plain.Body.String() != "select v1 requires float samples\n" {
		t.Fatalf("legacy histogram handling changed: %d %q", plain.Code, plain.Body.String())
	}
}

func selectTakeField(t *testing.T, data []byte, want protowire.Number) ([]byte, []byte) {
	t.Helper()
	n, typ, prefix := protowire.ConsumeTag(data)
	if prefix <= 0 || n != want || typ != protowire.BytesType {
		t.Fatalf("expected bytes field %d, got %d type %v", want, n, typ)
	}
	value, size := protowire.ConsumeBytes(data[prefix:])
	if size < 0 {
		t.Fatal(protowire.ParseError(size))
	}
	return value, data[prefix+size:]
}

func TestPromSelectTypedErrorsAndCapabilities(t *testing.T) {
	listener, _, _ := newSelectFixture(t)
	caps := listener.SelectCapabilities()
	if !caps.InProcess || !caps.PackedFloats || !caps.NativeHistograms || !caps.XORChunks || !caps.Zstd {
		t.Fatalf("local capabilities: %+v", caps)
	}
	if classic := NewCarbonserverListener(nil).SelectCapabilities(); classic != (prom.SelectCapabilities{}) {
		t.Fatalf("classic listener has capabilities: %+v", classic)
	}
	ctx, cancel := context.WithDeadline(t.Context(), time.Time{})
	defer cancel()
	for _, tc := range []struct {
		name, metric, tenant string
		ctx                  context.Context
		status               int
		limit                bool
	}{
		{"tenant mismatch", "demo_scalar", "invalid", t.Context(), http.StatusBadRequest, false},
		{"tenant limit", "", selectFixtureTenant, t.Context(), http.StatusBadRequest, true},
		{"deadline", "demo_scalar", selectFixtureTenant, ctx, http.StatusGatewayTimeout, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := func() *http.Request {
				r := selectFixtureRequest(tc.ctx, tc.metric)
				r.Header.Set("X-Scope-OrgID", tc.tenant)
				r.Header.Set(prom.SelectChunksHeader, "xor")
				return r
			}
			raw, local := httptest.NewRecorder(), httptest.NewRecorder()
			listener.InProcessHandler().ServeHTTP(raw, request())
			out, limit := listener.SelectInProcess(local, request())
			if out != nil || (limit != nil) != tc.limit || raw.Code != tc.status || raw.Code != local.Code ||
				!bytes.Equal(raw.Body.Bytes(), local.Body.Bytes()) {
				t.Fatalf("HTTP %d %q, typed %d %q result %+v limit %v", raw.Code, raw.Body.Bytes(), local.Code, local.Body.Bytes(), out, limit)
			}
			if limit != nil && (limit.Reason != promwire.FetchedSamplesLimit || limit.Limit != 4) {
				t.Fatalf("wrong typed limit: %+v", limit)
			}
		})
	}
	t.Run("strict evaluator ignores the legacy sample cap", func(t *testing.T) {
		req := selectFixtureRequest(t.Context(), "")
		req.Header.Set("X-Prom-Select-Query-Engine", "mimir")
		req.Header.Set(prom.SelectChunksHeader, "xor")
		req.Header.Set(prom.SelectHistogramsHeader, "1")
		out := httptest.NewRecorder()
		listener.InProcessHandler().ServeHTTP(out, req)
		if out.Code != http.StatusOK {
			t.Fatalf("strict Select = %d %q", out.Code, out.Body)
		}
	})
	old := http.NewServeMux()
	old.Handle(prom.SelectPath, listener.InProcessHandler())
	for _, peer := range []struct {
		name    string
		handler http.Handler
		version byte
	}{{"legacy", old, 1}, {"current", listener.InProcessHandler(), 5}} {
		t.Run(peer.name, func(t *testing.T) {
			probe := httptest.NewRecorder()
			peer.handler.ServeHTTP(probe, httptest.NewRequest(http.MethodGet, prom.SelectCapabilitiesPath, nil))
			var advertised prom.SelectCapabilities
			switch probe.Code {
			case http.StatusOK:
				selectMust(t, json.Unmarshal(probe.Body.Bytes(), &advertised))
			case http.StatusNotFound:
			default:
				t.Fatalf("capabilities status %d", probe.Code)
			}
			if advertised.InProcess || advertised.PackedFloats {
				t.Fatal("HTTP peer advertised local-only features")
			}
			r := selectFixtureRequest(t.Context(), "demo_scalar")
			if advertised.XORChunks {
				r.Header.Set(prom.SelectChunksHeader, "xor")
			}
			out := httptest.NewRecorder()
			peer.handler.ServeHTTP(out, r)
			if out.Code != http.StatusOK || !bytes.HasPrefix(out.Body.Bytes(), []byte{8, peer.version}) {
				t.Fatalf("negotiated HTTP status=%d version=%x", out.Code, out.Body.Bytes())
			}
		})
	}
}

func TestPromSelectZstdWireFallback(t *testing.T) {
	listener, _, _ := newSelectFixture(t)
	plain := httptest.NewRecorder()
	listener.InProcessHandler().ServeHTTP(plain, selectFixtureRequest(t.Context(), "demo_scalar"))
	for _, tc := range []struct{ accept, encoding string }{
		{"zstd", "zstd"}, {"ZSTD; q=0.8, identity;q=0.1", "zstd"}, {"zstd;q=0", ""}, {"zstd;q=0.1, identity;q=1", ""},
	} {
		r := selectFixtureRequest(t.Context(), "demo_scalar")
		r.Header.Set("Accept-Encoding", tc.accept)
		w := httptest.NewRecorder()
		out, limit := listener.SelectInProcess(w, r)
		if w.Code != http.StatusOK || w.Header().Get("Content-Encoding") != tc.encoding || limit != nil || (out == nil) != (tc.encoding != "") {
			t.Fatalf("Accept-Encoding %q status %d returned encoding %q typed=%t limit=%v", tc.accept, w.Code, w.Header().Get("Content-Encoding"), out != nil, limit)
		}
		if tc.encoding == "zstd" {
			dec, err := zstd.NewReader(w.Body)
			selectMust(t, err)
			b, err := io.ReadAll(dec)
			dec.Close()
			selectMust(t, err)
			if !bytes.Equal(b, plain.Body.Bytes()) {
				t.Fatal("compressed fallback changed Select bytes")
			}
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	w := httptest.NewRecorder()
	out, limit := listener.SelectInProcess(w, selectFixtureRequest(ctx, "demo_scalar"))
	if out != nil || limit != nil || w.Body.Len() != 0 {
		t.Fatal("canceled select published a result")
	}
}
