package prompart

import (
	"bytes"
	"math"
	"slices"
	"testing"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart/internal/promcodec"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

func TestScalarSealRunMatchesMixedEncoder(t *testing.T) {
	var floats []points.Point
	for _, start := range []int64{-sampleWindowMS - 2, -1, sampleWindowMS - 1, 2 * sampleWindowMS} {
		for i := range promcodec.MaxSamples + 1 {
			floats = append(floats, points.Point{Timestamp: start + int64(i),
				Value: math.Float64frombits(uint64(i) ^ value.StaleNaN)})
		}
	}
	mixed := make([]sample, len(floats))
	for i, p := range floats {
		mixed[i] = sample{Timestamp: p.Timestamp, Value: p.Value}
	}
	want, err := appendSeriesRun([]byte("prefix"), mixed)
	if err != nil {
		t.Fatal(err)
	}
	got, err := appendScalarSeriesRun([]byte("prefix"), floats)
	if err != nil || !bytes.Equal(got, want) {
		t.Fatalf("scalar frames differ from mixed encoder: error %v", err)
	}
}

// spec: Decoding a compact Prometheus float run into reusable point storage makes 0 heap allocations.
func TestPerfSourceFloatRunMatchesSamples(t *testing.T) {
	chunkA := []sample{
		{Timestamp: 4, Value: 12},
		{Timestamp: 5, Value: math.Copysign(0, -1)},
		{Timestamp: 8, Value: math.Float64frombits(value.StaleNaN)},
		{Timestamp: 10, Value: 14},
	}
	chunkB := []sample{
		{Timestamp: 16, Value: 1}, // Reset between chunks.
		{Timestamp: 21, Value: math.Float64frombits(0x7ff800000000003a)},
		{Timestamp: 24, Value: math.Inf(1)},
		{Timestamp: 30, Value: 3},
	}
	windowRequest := prom.SelectRequest{Start: 5, End: 29, Mode: prom.SelectLatest,
		EvalStart: 9, EvalEnd: 29, Step: 10, Lookback: 5}
	windows, ok := windowRequest.ReadWindows()
	if !ok {
		t.Fatal("invalid fixture window")
	}
	for _, legacy := range []bool{false, true} {
		for _, windows := range []*prom.ReadWindows{nil, &windows} {
			run := sourceRun{deleted: tombstones.Intervals{{Mint: 9, Maxt: 15}, {Mint: 24, Maxt: 24}}}
			plan := sourceChunkPlan{window: sourceWindow{5, 29}, windows: windows}
			for i, in := range [][]sample{chunkA, chunkB} {
				original, err := sourceXOR(in)
				if err != nil {
					t.Fatal(err)
				}
				source := sourceChunk{Meta: chunks.Meta{Ref: chunks.ChunkRef(i + 1), MinTime: in[0].Timestamp, MaxTime: in[len(in)-1].Timestamp}}
				if legacy {
					digest := sourceChunkDigest(chunkenc.EncXOR, original.Bytes())
					source.digest = digest[:]
				}
				// Split each source chunk into two scalar frames.
				first, err := appendSeriesRun(nil, in[:2])
				if err != nil {
					t.Fatal(err)
				}
				payload, err := appendSeriesRun(first, in[2:])
				if err != nil {
					t.Fatal(err)
				}
				plan.chunks = append(plan.chunks, plannedSourceChunk{i, chunkenc.EncXOR, len(in), payload})
				run.chunks = append(run.chunks, source)
			}
			floats, ok := plan.decodeFloatRun(t.Context(), &run, make([]points.Point, 0, 3))
			if !ok {
				t.Fatalf("packed row declined (legacy=%t, windows=%t)", legacy, windows != nil)
			}
			var source sourceChunkReader
			var decoder sampleDecoder
			raw, err := plan.decode(t.Context(), &source, &decoder, &run)
			if err != nil {
				t.Fatal(err)
			}
			raw = plan.window.samples(raw)
			if windows != nil {
				raw = clipReadWindows(raw, *windows)
			}
			if !slices.EqualFunc(floats, raw, func(a points.Point, b sample) bool {
				return a.Timestamp == b.Timestamp && math.Float64bits(a.Value) == math.Float64bits(b.Value)
			}) {
				t.Fatalf("float run = %v, samples = %v (legacy=%t, windows=%t)", floats, raw, legacy, windows != nil)
			}
			if !legacy {
				ctx := t.Context()
				if allocs := testing.AllocsPerRun(10, func() {
					if _, ok := plan.decodeFloatRun(ctx, &run, floats[:0]); !ok {
						t.Fatal("compact row declined")
					}
				}); allocs != 0 {
					t.Fatalf("reused compact float run allocated %v times", allocs)
				}
			}
			if legacy {
				run.chunks[1].digest[0] ^= 1
				if _, ok := plan.decodeFloatRun(t.Context(), &run, floats[:0]); ok {
					t.Fatal("accepted a corrupted legacy digest")
				}
			}
		}
	}
}

// A float-only source run cannot claim more points than it actually decodes.
func TestDecodePackedFloatChunkMalformed(t *testing.T) {
	one, err := promcodec.Encode([]points.Point{{Timestamp: 1, Value: 2}}, promcodec.PromPacked)
	if err != nil {
		t.Fatal(err)
	}
	first := appendRunFrame(nil, floatFrame, one)
	for _, tc := range []struct {
		payload []byte
		count   int
	}{
		{payload: first, count: 2},
		{payload: appendRunFrame(slices.Clone(first), floatFrame, one), count: 2},
		{payload: appendRunFrame(slices.Clone(first), histogramFrame, one), count: 2},
		{payload: first[:len(first)-1], count: 1},
	} {
		if _, ok := decodePackedFloatChunk(tc.payload, make([]points.Point, tc.count)); ok {
			t.Fatalf("accepted malformed float run %x count %d", tc.payload, tc.count)
		}
	}
}

func TestAggregateFloatRunsMatchMergedSelect(t *testing.T) {
	floatChunks := make([]chunks.Meta, 0, 2)
	for _, start := range []int64{5, 150_005} {
		samples := make([]pointBits, 110)
		for i := range samples {
			samples[i] = pointBits{start + int64(i)*1000, math.Float64bits(float64(i) / 10)}
		}
		floatChunks = append(floatChunks, floatChunk(t, chunkenc.NewXORChunk(), samples...))
	}
	src := writeSourceBlock(t, blockBounds{0, 300_000}, []testSeries{
		{labels: []promwire.Label{{Name: promwire.NameLabel, Value: "metric"}, {Name: "room", Value: "east"}}, chunks: floatChunks},
		{labels: []promwire.Label{{Name: promwire.NameLabel, Value: "metric"}, {Name: "room", Value: "west"}}, times: [][]int64{{30_010, 160_010}}},
	}, nil)
	for _, format := range []SourceDataFormat{SourceDataLegacy, SourceDataCompact} {
		report, err := ImportBatch(t.Context(), BatchImportOptions{
			Source: src, Root: t.TempDir(), Tenant: testTenant, BatchSeries: 1, PartBytes: DefaultPartBytes, SourceDataFormat: format,
		})
		if err != nil {
			t.Fatal(err)
		}
		reader := openTestReader(t, report.Inventory, ReaderOptions{BlocksCacheBytes: 1 << 20})
		req := prom.SelectRequest{Tenant: testTenant, Start: 20_001, End: 260_000,
			Aggregate: prom.AggregateRequest{Start: 30_000, End: 260_000, Step: 10_000, Lookback: 10_000},
		}
		for _, op := range []prom.AggregateOp{prom.AggregateSum, prom.AggregateCount, prom.AggregateMin, prom.AggregateMax} {
			req.Aggregate.Op = op
			want, wantCount, err := reader.SelectAggregate(t.Context(), req)
			if err != nil || wantCount == nil || wantCount.Series != 2 || wantCount.Samples < 150 {
				t.Fatalf("reference counts = %+v, error %v", wantCount, err)
			}
			got, gotCount, err := reader.SelectAggregateInProcess(t.Context(), req)
			if err != nil || gotCount == nil || *gotCount != *wantCount {
				t.Fatalf("in-process counts = %+v, want %+v, error %v", gotCount, wantCount, err)
			}
			var wantBody, gotBody bytes.Buffer
			if err := promwire.WriteSelectResponse(t.Context(), &wantBody, want); err != nil {
				t.Fatal(err)
			}
			if err := promwire.WriteSelectResponse(t.Context(), &gotBody, got); err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(gotBody.Bytes(), wantBody.Bytes()) {
				t.Fatalf("in-process aggregate differs for operation %d, format=%d", op, format)
			}
		}
	}
}
