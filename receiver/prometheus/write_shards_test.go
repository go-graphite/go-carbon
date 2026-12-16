package prometheus

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/prompb"
	"google.golang.org/protobuf/encoding/protowire"
)

func TestWriteShardsMatchSerial(t *testing.T) {
	now := time.Unix(10000, 0)
	stale := math.Float64frombits(0x7ff0000000000002)
	series := func(metric string, ts int64) []byte {
		t.Helper()
		s := prompb.TimeSeries{
			Labels: []prompb.Label{
				{Name: "z", Value: "last"},
				{Name: "__name__", Value: metric},
				{Name: "empty", Value: ""},
				{Name: "a", Value: "first"},
			},
			Samples: []prompb.Sample{{Timestamp: ts, Value: stale}},
		}
		raw, err := s.Marshal()
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	source := func(value byte) []byte { return []byte{0x10, value} }
	metadata := []byte{0x1a, 2, 0x08, 1}
	field := func(raw []byte) []byte {
		return protowire.AppendBytes([]byte{0x0a}, raw)
	}
	good := [maxWriteShards][]byte{}
	for i := range good {
		for j := range 24 {
			good[i] = append(good[i], field(series(fmt.Sprintf("test_%d_%d", i, j), now.UnixMilli()-int64(j)))...)
		}
	}
	makeBody := func(extras [maxWriteShards][]byte) []byte {
		t.Helper()
		var body []byte
		for i, rows := range good {
			start := len(body)
			body = append(body, rows...)
			body = append(body, extras[i]...)
			// A large unknown nested field makes the boundaries deterministic.
			pad := make([]byte, writeShardBytes-(len(body)-start)-8)
			padding := protowire.AppendBytes([]byte{0x7a}, pad)
			body = append(body, field(padding)...)
			if len(body)-start != writeShardBytes {
				t.Fatal("incorrect test shard width")
			}
		}
		return body
	}
	compare := func(t *testing.T, body []byte, rich, exemplars, split bool) {
		t.Helper()
		limits := &prom.WriteLimits{MaxLabelNames: 3}
		want := newWriteCollector("one", now, 100, false, limits)
		want.reserveFloats(body)
		wantErr := decodeWrite(body, rich, exemplars, &want.rule, want.add)
		got := newWriteCollector("one", now, 100, false, limits)
		didSplit, err := got.decodeFloatsSharded(body, rich, exemplars, maxWriteShards)
		if didSplit != split {
			t.Fatalf("split = %v, want %v", didSplit, split)
		}
		if !didSplit {
			err = got.decodeFloats(body, rich, exemplars)
		}
		if fmt.Sprint(err) != fmt.Sprint(wantErr) || errors.Is(err, errTypedWrite) != errors.Is(wantErr, errTypedWrite) {
			t.Fatalf("decode = %v, want %v", err, wantErr)
		}
		if fmt.Sprint(got.rejected) != fmt.Sprint(want.rejected) || got.rule != want.rule {
			t.Fatalf("rejected, rule = %v, %v, want %v, %v", got.rejected, got.rule, want.rejected, want.rule)
		}
		pointsEqual := func(a, b points.Point) bool {
			return a.Timestamp == b.Timestamp && math.Float64bits(a.Value) == math.Float64bits(b.Value)
		}
		if !slices.EqualFunc(got.batch, want.batch, func(a, b prom.WriteSeries) bool {
			return a.Name == b.Name && a.HeadLabels.Equal(b.HeadLabels) && slices.EqualFunc(a.Data, b.Data, pointsEqual)
		}) {
			t.Fatalf("batch differs from serial: got %d rows, want %d", len(got.batch), len(want.batch))
		}
	}

	t.Run("success", func(t *testing.T) {
		body := makeBody([4][]byte{source(1), nil, source(0), source(1)})
		var spans [4]writeSpan
		n, _ := splitWrite(body, true, false, spans[:])
		if n != 4 {
			t.Fatalf("got %d spans", n)
		}
		for i, span := range spans {
			if span.end != (i+1)*writeShardBytes {
				t.Fatalf("span %d ends at %d", i, span.end)
			}
		}
		compare(t, body, true, false, true)
	})

	future := field(series("future", now.Add(11*time.Minute).UnixMilli()))
	noMetric := field(series("", now.UnixMilli()))
	badLabel := field([]byte{0x0a, 0x02, 0x08, 0x00})
	badSample := field([]byte{0x12, 0x02, 0x10, 0x80})
	histogram := field([]byte{0x22, 0})
	exemplar := field([]byte{0x1a, 0})
	for i := range maxWriteShards {
		var extras [maxWriteShards][]byte
		extras[i] = append(append(source(1), future...), badLabel...)
		if i+1 < len(extras) {
			extras[i+1] = append(append(source(0), noMetric...), badSample...)
		}
		body := makeBody(extras)
		t.Run(fmt.Sprintf("malformed_%d", i), func(t *testing.T) {
			t.Parallel()
			compare(t, body, true, false, true)
		})
	}

	t.Run("ordered_rejections", func(t *testing.T) {
		compare(t, makeBody([4][]byte{nil, future, noMetric, nil}), true, false, true)
	})
	t.Run("typed_before_malformed", func(t *testing.T) {
		compare(t, makeBody([4][]byte{nil, histogram, badSample, nil}), true, false, true)
		compare(t, makeBody([4][]byte{nil, exemplar, badSample, nil}), true, true, true)
	})
	t.Run("malformed_before_typed", func(t *testing.T) {
		compare(t, makeBody([4][]byte{nil, badLabel, histogram, nil}), true, false, true)
		compare(t, makeBody([4][]byte{nil, exemplar, histogram, nil}), true, false, true)
	})
	t.Run("metadata", func(t *testing.T) {
		body := append(append(append([]byte{}, metadata...), makeBody([4][]byte{})...), metadata...)
		compare(t, body, true, false, false)
		compare(t, body, false, false, true)
	})
	t.Run("malformed_envelope", func(t *testing.T) {
		body := append(makeBody([4][]byte{nil, badSample}), 0x0a, 0x80)
		compare(t, body, true, false, false)
	})
	t.Run("empty_and_single", func(t *testing.T) {
		compare(t, nil, true, false, false)
		compare(t, field(series("one", now.UnixMilli())), true, false, false)
		compare(t, field(protowire.AppendBytes([]byte{0x7a}, make([]byte, 3*writeShardBytes))), true, false, false)
	})
}
