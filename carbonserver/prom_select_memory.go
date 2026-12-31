package carbonserver

import (
	"context"
	"strings"
	"unsafe"

	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
)

// Reserve scratch before validation or committing a streaming HTTP response.
// The wire writers reuse their largest frame and scalar columns.
func reserveSelectEncoding(ctx context.Context, rows []prom.SelectSeries, chunks []prom.SelectChunkSeries, wire bool, compressionBytes int64) error {
	lease := selectmem.From(ctx)
	if lease == nil {
		return nil
	}
	var frame int64
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := selectFrameBytes(ctx, row)
		if err != nil {
			return err
		}
		frame = max(frame, n)
	}
	for _, row := range chunks {
		if err := ctx.Err(); err != nil {
			return err
		}
		frame = max(frame, selectChunkFrameBytes(row))
	}
	scratch := 4 * (frame + 64)
	if wire {
		scratch += 64 << 10
	}
	return lease.Charge(ctx, scratch+compressionBytes)
}

// These charges cover storage exclusively owned by a completed history row.
// Shared backing and already-retired read scratch stay charged until Close.
func selectSampleRowBytes(row prom.SelectSeries) int64 {
	return 2*int64(row.Labels.ByteSize()) + 64 + int64(cap(row.XORChunks)) +
		int64(len(row.Samples))*int64(unsafe.Sizeof(prom.SelectSample{})) +
		4*int64(cap(row.RangeOrder))
}

func selectChunkRowBytes(row prom.SelectChunkSeries) int64 {
	n := 2*int64(row.Labels.ByteSize()) + 64 + int64(cap(row.Chunks))*int64(unsafe.Sizeof(prompb.Chunk{}))
	for _, chunk := range row.Chunks {
		n += int64(len(chunk.Data))
	}
	return n
}

func selectXORResponseBytes(rows []prom.SelectSeries) int64 {
	n := int64(cap(rows)) * int64(unsafe.Sizeof(prom.SelectSeries{}))
	for _, row := range rows {
		n += selectSampleRowBytes(row)
	}
	return n
}

func selectChunkFrameBytes(row prom.SelectChunkSeries) int64 {
	n := selectLabelFrameBytes(row.Labels)
	for _, chunk := range row.Chunks {
		n += int64(chunk.Size()) + 12
	}
	return n
}

func selectFrameBytes(ctx context.Context, row prom.SelectSeries) (int64, error) {
	n := selectLabelFrameBytes(row.Labels) +
		int64(len(row.XORChunks)) + 5*int64(len(row.RangeOrder))
	if row.Packed != nil {
		n += int64(len(row.Packed.TimestampDeltas)) + int64(len(row.Packed.Values))
	}
	for i, point := range row.Samples {
		if i%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return 0, err
			}
		}
		n += 18
		if h := point.Histogram; h != nil {
			n += 128
			if h.Int != nil {
				n += 16 * int64(len(h.Int.PositiveBuckets)+len(h.Int.NegativeBuckets)+
					len(h.Int.PositiveSpans)+len(h.Int.NegativeSpans)+len(h.Int.CustomValues))
			} else if h.Float != nil {
				n += 16 * int64(len(h.Float.PositiveBuckets)+len(h.Float.NegativeBuckets)+
					len(h.Float.PositiveSpans)+len(h.Float.NegativeSpans)+len(h.Float.CustomValues))
			}
		}
	}
	return n, nil
}

func selectLabelFrameBytes(ls labels.Labels) int64 {
	var n int64
	ls.Range(func(l labels.Label) { n += int64(len(l.Name)+len(l.Value)) + 48 })
	return n
}

func selectCompressionBytes(accept []string, zstd, wire bool) int64 {
	if zstd {
		return 4 << 20 // window, tables and block workspaces
	}
	if wire {
		for _, header := range accept {
			if strings.Contains(header, "gzip") || strings.Contains(header, "*") {
				return 1 << 20 // gzip middleware encoder and staging buffer
			}
		}
	}
	return 0
}
