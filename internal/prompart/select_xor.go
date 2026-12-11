package prompart

import (
	"context"
	"encoding/binary"
	"slices"

	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

// SelectXOR encodes the merged rows using standard Prometheus XOR chunks.
// The v5 response represents floats only. If any row needs another value
// type, return nil so the caller can use the original rows without reading
// the reader again or charging its limits twice.
func SelectXOR(ctx context.Context, rows []prom.SelectSeries) ([]prom.SelectSeries, error) {
	return selectXOR(ctx, rows, 0, 120)
}

// SelectRangeXOR encodes long evaluated grids in one XOR chunk. The range
// grid is already bounded, and short rows can use the regular float columns.
func SelectRangeXOR(ctx context.Context, rows []prom.SelectSeries) ([]prom.SelectSeries, error) {
	return selectXOR(ctx, rows, 64, 1<<15)
}

func selectXOR(ctx context.Context, rows []prom.SelectSeries, minPoints, chunkSize int) ([]prom.SelectSeries, error) {
	for _, row := range rows {
		for i, sample := range row.Samples {
			if i%4096 == 0 {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
			}
			if sample.Histogram != nil || sample.StartTimestamp != 0 {
				return nil, nil
			}
		}
	}
	out := slices.Clone(rows)
	chunk := chunkenc.NewXORChunk()
	for i := range out {
		row := &out[i]
		if len(row.Samples) < minPoints {
			continue
		}
		// Use bounded chunks and reuse their backing storage across rows.
		for points := range slices.Chunk(row.Samples, chunkSize) {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			header := chunk.Bytes()[:2]
			clear(header)
			chunk.Reset(header)
			app, err := chunk.Appender()
			if err != nil {
				return nil, err
			}
			for _, point := range points {
				app.Append(0, point.Timestamp, point.Value)
			}
			data := chunk.Bytes()
			row.XORChunks = binary.AppendUvarint(row.XORChunks, uint64(len(data)))
			row.XORChunks = append(row.XORChunks, data...)
		}
		row.Samples = nil
	}
	return out, ctx.Err()
}
