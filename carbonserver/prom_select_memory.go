package carbonserver

import (
	"context"
	"strings"
	"unsafe"

	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
)

// Reserve scratch before validation or committing a streaming HTTP response.
// The wire writers reuse their largest frame and scalar columns. XOR also
// builds a separate representation of the entire result before validation.
func reserveSelectEncoding(ctx context.Context, rows []prom.SelectSeries, chunks []prom.SelectChunkSeries, xor, wire bool, compressionBytes int64) error {
	lease := selectmem.From(ctx)
	if lease == nil {
		return nil
	}
	var frame, xorBytes int64
	if xor {
		xorBytes = int64(len(rows)) * int64(unsafe.Sizeof(prom.SelectSeries{}))
	}
	for _, row := range rows {
		if err := ctx.Err(); err != nil {
			return err
		}
		n, err := selectFrameBytes(ctx, row)
		if err != nil {
			return err
		}
		if xor {
			// A temporary chunk plus the growing output and its old backing
			// array coexist as the next chunk is appended.
			xorBytes += 48 * int64(len(row.Samples))
			n += 24 * int64(len(row.Samples))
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
	return lease.Charge(ctx, scratch+xorBytes+compressionBytes)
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
