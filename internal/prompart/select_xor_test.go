package prompart

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/value"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

func TestSelectXORChunkBoundaries(t *testing.T) {
	bits := []uint64{1 << 63, 0, value.StaleNaN, 0x7ff800000000003a, math.Float64bits(math.Inf(1))}
	var points []prom.SelectSample
	for i := range 241 {
		points = append(points, prom.SelectSample{
			Timestamp: -500 + 7*int64(i) + int64(i%3),
			Value:     math.Float64frombits(bits[i%len(bits)]),
		})
	}
	rows := []prom.SelectSeries{{Samples: points}, {Samples: points[:1]}}
	out, err := SelectXOR(t.Context(), rows)
	if err != nil || len(out) != 2 {
		t.Fatalf("encode rows: %v", err)
	}
	for i, row := range out {
		want := rows[i].Samples
		if len(row.Samples) != 0 || len(rows[i].XORChunks) != 0 {
			t.Fatal("encoder replaced original samples")
		}
		var samples, chunks int
		for data := row.XORChunks; len(data) != 0; chunks++ {
			size, n := binary.Uvarint(data)
			if n <= 0 || size > uint64(len(data)-n) {
				t.Fatal("invalid chunk boundary")
			}
			chunk, err := chunkenc.FromData(chunkenc.EncXOR, data[n:n+int(size)])
			if err != nil {
				t.Fatal(err)
			}
			it := chunk.Iterator(nil)
			for it.Next() == chunkenc.ValFloat {
				ts, v := it.At()
				if samples >= len(want) || ts != want[samples].Timestamp || math.Float64bits(v) != math.Float64bits(want[samples].Value) {
					t.Fatalf("row %d sample %d got timestamp %d bits %016x", i, samples, ts, math.Float64bits(v))
				}
				samples++
			}
			if err := it.Err(); err != nil {
				t.Fatal(err)
			}
			data = data[n+int(size):]
		}
		if samples != len(want) || chunks != (len(want)+119)/120 {
			t.Fatalf("decoded %d samples in %d chunks for row %d", samples, chunks, i)
		}
	}

	rows[1].Samples = slices.Clone(rows[1].Samples)
	rows[1].Samples[0].StartTimestamp = -541
	if got, err := SelectXOR(t.Context(), rows); got != nil || err != nil || rows[1].Samples[0].StartTimestamp != -541 {
		t.Fatalf("XOR must preserve the ordinary path for start timestamps: %+v %v", got, err)
	}
	rows[1].Samples = append(rows[1].Samples, points[1])
	if got, err := packSelectFloats(t.Context(), []sample{sample(rows[1].Samples[0]), sample(rows[1].Samples[1])}); got != nil || err != nil {
		t.Fatalf("packed floats must preserve start timestamps: %+v %v", got, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := SelectXOR(ctx, rows); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled select returned %+v %v", got, err)
	}
}
