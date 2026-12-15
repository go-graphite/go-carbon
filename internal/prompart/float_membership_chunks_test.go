package prompart

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

func TestOwnerMembershipXORByteCeiling(t *testing.T) {
	// Reuse the archived size test's seeded high-entropy values, with jittered
	// spacing that reaches the byte ceiling before the time-based cut.
	random := rand.New(rand.NewPCG(0, 42))
	const base int64 = 1797235200000
	ts := base
	points := make([]sample, 240)
	for i := range points {
		points[i] = sample{Timestamp: ts, Value: math.Float64frombits(random.Uint64())}
		ts += 900 + random.Int64N(200)
	}
	chunk := chunkenc.NewXORChunk()
	app, err := chunk.Appender()
	if err != nil {
		t.Fatal(err)
	}
	var cut int
	for i, point := range points {
		if len(chunk.Bytes()) > chunkenc.MaxBytesPerXORChunkBeforeAppend {
			cut = i
			break
		}
		app.Append(0, point.Timestamp, point.Value)
	}
	if cut < 30 || cut >= 115 {
		t.Fatalf("fixture did not reach the XOR byte ceiling before the sample-based cut: %d", cut)
	}
	for _, tc := range []struct {
		index int
		want  bool
	}{
		{cut - 1, true},
		{cut, false},
		{cut + 1, true},
	} {
		window := sourceWindow{start: points[tc.index-1].Timestamp + 1, end: points[tc.index].Timestamp - 1}
		member, err := ownerInOrderOverlaps(t.Context(), points, window)
		if err != nil || member != tc.want {
			t.Errorf("gap before sample %d: membership %t, want %t; err=%v", tc.index, member, tc.want, err)
		}
	}
}

func TestOwnerMembershipHistogramChunkTransitions(t *testing.T) {
	integer := &histogramwire.Histogram{Int: &histogram.Histogram{Count: 1, ZeroCount: 1}}
	floating := &histogramwire.Histogram{Float: &histogram.FloatHistogram{Count: 1.5, ZeroCount: 1.5}}
	integerReset := &histogramwire.Histogram{Int: &histogram.Histogram{}}
	floatingReset := &histogramwire.Histogram{Float: &histogram.FloatHistogram{}}
	for _, encodings := range [][]*histogramwire.Histogram{
		{integer, floating, nil, integer},
		{floating, integer, nil, floating},
		{integer, integerReset, floating, floatingReset},
	} {
		var rows []sample
		var want []ownerChunkBounds
		for i, h := range encodings {
			first := int64(i) * 1000
			rows = append(rows, sample{Timestamp: first, Histogram: h}, sample{Timestamp: first + 100, Histogram: h})
			want = append(want, ownerChunkBounds{first, first + 100})
		}
		var got []ownerChunkBounds
		_, err := visitOwnerInOrderChunks(t.Context(), rows, func(meta chunks.Meta) bool {
			first, last := meta.MinTime, meta.MaxTime
			got = append(got, ownerChunkBounds{first, last})
			it := meta.Chunk.Iterator(nil)
			var timestamps []int64
			for typ := it.Next(); typ != chunkenc.ValNone; typ = it.Next() {
				timestamps = append(timestamps, it.AtT())
			}
			if !slices.Equal(timestamps, []int64{first, last}) || it.Err() != nil {
				t.Errorf("chunk with bounds [%d, %d] contains timestamps %v, err=%v", first, last, timestamps, it.Err())
			}
			return false
		})
		if err != nil || !slices.Equal(got, want) {
			t.Fatalf("chunk bounds = %v, want %v, err=%v", got, want, err)
		}
	}
}
