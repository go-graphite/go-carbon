package histogramwire

import (
	"encoding/hex"
	"math"
	"testing"

	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/value"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestHistogramBitsAndShape(t *testing.T) {
	negativeZero := math.Copysign(0, -1)
	for _, want := range []Histogram{
		{Timestamp: 1_728_000_003_001, Int: &histogram.Histogram{
			CounterResetHint: histogram.NotCounterReset, Schema: 1, Count: 7, ZeroCount: 2, Sum: 4.5, ZeroThreshold: 0.001,
			NegativeSpans: []histogram.Span{{Length: 1}}, NegativeBuckets: []int64{1},
			PositiveSpans: []histogram.Span{{Length: 2}}, PositiveBuckets: []int64{1, 2},
		}},
		{Timestamp: -1, Int: &histogram.Histogram{
			CounterResetHint: histogram.CounterReset, Schema: -1, Count: 8, ZeroCount: 1, ZeroThreshold: negativeZero,
			Sum: math.Float64frombits(value.StaleNaN), NegativeSpans: []histogram.Span{{Offset: -1, Length: 2}},
			NegativeBuckets: []int64{7, -6}, PositiveSpans: []histogram.Span{{Offset: 1}},
		}},
		{Timestamp: 0, Float: &histogram.FloatHistogram{
			CounterResetHint: histogram.GaugeType, Schema: histogram.CustomBucketsSchema, Count: 2.5, ZeroCount: negativeZero,
			Sum: math.Float64frombits(0x7ff8000000000042), ZeroThreshold: negativeZero,
			PositiveSpans: []histogram.Span{{Length: 2}}, PositiveBuckets: []float64{2.5, negativeZero},
			CustomValues: []float64{negativeZero},
		}},
	} {
		b, err := want.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		if want.Timestamp == 1_728_000_003_001 {
			const golden = "080730024a010262020204190000000000001240200229fca9f1d24d62503f4204080010015a0408001002700278b997cea6a532"
			if hex.EncodeToString(b) != golden {
				t.Fatalf("production histogram bytes changed: %x", b)
			}
		}
		var got Histogram
		if err := got.Unmarshal(b); err != nil || !want.Equal(got) {
			t.Fatalf("histogram fields changed at %d: %+v, error %v", want.Timestamp, got, err)
		}
	}
}

func TestRejectMalformedHistogram(t *testing.T) {
	h := Histogram{Timestamp: 10, Int: &histogram.Histogram{Count: 1, ZeroCount: 1, Sum: 0.5}}
	b, err := h.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{
		nil, b[:len(b)-1], vint(append([]byte(nil), b...), 14, 4),
		floats(append([]byte(nil), b...), 10, []float64{1}),
		msg(append([]byte(nil), b...), 16, []byte{1}),
		spans(append([]byte(nil), b...), 8, []histogram.Span{{Length: 1}}),
		vint(nil, 4, protowire.EncodeZigZag(1<<32)),
	} {
		got := h
		if err := got.Unmarshal(bad); err == nil || !got.Equal(h) {
			t.Fatalf("invalid histogram %x changed result or passed: %v", bad, err)
		}
	}
}
