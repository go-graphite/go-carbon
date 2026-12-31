package prompart

import (
	"context"
	"encoding/binary"
	"slices"
	"unsafe"

	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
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
	lease := selectmem.From(ctx)
	var out []prom.SelectSeries
	if lease == nil {
		out = slices.Clone(rows)
	} else {
		if err := lease.Charge(ctx, int64(len(rows))*int64(unsafe.Sizeof(prom.SelectSeries{}))); err != nil {
			return nil, err
		}
		out = make([]prom.SelectSeries, len(rows))
		copy(out, rows)
	}
	var encoder SelectXORRowEncoder
	defer encoder.Release(ctx)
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
	chunk     *chunkenc.XORChunk
	chunkSize int
	data      []byte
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

// Release returns the encoder's reusable scratch. Materialized output rows
// own their encoded slices separately.
func (e *SelectXORRowEncoder) Release(ctx context.Context) {
	n := int64(e.chunkSize) + int64(cap(e.data))
	*e = SelectXORRowEncoder{}
	selectmem.From(ctx).Release(n)
}

func (e *SelectXORRowEncoder) encode(ctx context.Context, row *prom.SelectSeries, chunkSize int) error {
	lease := selectmem.From(ctx)
	if lease == nil {
		if e.chunk == nil {
			e.chunk = chunkenc.NewXORChunk()
		}
	} else if len(row.Samples) != 0 {
		// A full timestamp delta and value each take fewer than 80 bits.
		// Preallocate one reusable chunk so the appender cannot grow it
		// outside the lease. Charge the result by its actual byte capacity.
		n := 2 + 20*min(chunkSize, len(row.Samples))
		if n > e.chunkSize {
			if err := lease.Charge(ctx, int64(n)); err != nil {
				return err
			}
			previous := e.chunkSize
			if e.chunk == nil {
				e.chunk = new(chunkenc.XORChunk)
			}
			e.chunk.Reset(make([]byte, 2, n))
			e.chunkSize = n
			lease.Release(int64(previous))
		}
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
		if err := selectmem.Grow(ctx, lease, &row.XORChunks, binary.MaxVarintLen64+len(data)); err != nil {
			return err
		}
		row.XORChunks = binary.AppendUvarint(row.XORChunks, uint64(len(data)))
		row.XORChunks = append(row.XORChunks, data...)
	}
	row.Samples = nil
	return nil
}
