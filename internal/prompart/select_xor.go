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
		if ok, err := selectRowSupportsXOR(ctx, row); !ok || err != nil {
			return nil, err
		}
	}
	out := slices.Clone(rows)
	var encoder SelectXORRowEncoder
	for i := range out {
		row := &out[i]
		if len(row.Samples) < minPoints {
			continue
		}
		if err := encoder.encode(ctx, row, chunkSize); err != nil {
			return nil, err
		}
	}
	return out, ctx.Err()
}

// SelectXORRowEncoder encodes a borrowed scalar row. The encoded chunk bytes
// are valid until the next call. A labels-only row has no chunk field.
type SelectXORRowEncoder struct {
	chunk *chunkenc.XORChunk
	data  []byte
}

func (e *SelectXORRowEncoder) Encode(ctx context.Context, row *prom.SelectSeries) (bool, error) {
	if ok, err := selectRowSupportsXOR(ctx, *row); !ok || err != nil {
		return false, err
	}
	row.XORChunks = e.data[:0]
	err := e.encode(ctx, row, 120)
	e.data = row.XORChunks
	return err == nil, err
}

func selectRowSupportsXOR(ctx context.Context, row prom.SelectSeries) (bool, error) {
	for i, sample := range row.Samples {
		if i%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		if sample.Histogram != nil || sample.StartTimestamp != 0 {
			return false, nil
		}
	}
	return true, nil
}

func (e *SelectXORRowEncoder) encode(ctx context.Context, row *prom.SelectSeries, chunkSize int) error {
	if e.chunk == nil {
		e.chunk = chunkenc.NewXORChunk()
	}
	for points := range slices.Chunk(row.Samples, chunkSize) {
		if err := ctx.Err(); err != nil {
			return err
		}
		header := e.chunk.Bytes()[:2]
		clear(header)
		e.chunk.Reset(header)
		app, err := e.chunk.Appender()
		if err != nil {
			return err
		}
		for _, point := range points {
			app.Append(0, point.Timestamp, point.Value)
		}
		data := e.chunk.Bytes()
		row.XORChunks = binary.AppendUvarint(row.XORChunks, uint64(len(data)))
		row.XORChunks = append(row.XORChunks, data...)
	}
	row.Samples = nil
	return nil
}
