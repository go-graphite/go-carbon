package prompart

import (
	"context"
	"math"

	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

const ownerChunkSamples = 120

func ownerInOrderOverlaps(ctx context.Context, samples []sample, window sourceWindow) (bool, error) {
	return visitOwnerInOrderChunks(ctx, samples, func(meta chunks.Meta) bool {
		return window.overlaps(meta.MinTime, meta.MaxTime)
	})
}

// Apply the Apache-2.0 Prometheus TSDB head cut rules using the same chunk
// appenders as TSDB. The visitor runs before any later sample is appended.
func visitOwnerInOrderChunks(ctx context.Context, samples []sample, visit func(chunks.Meta) bool) (bool, error) {
	var (
		current            chunkenc.Chunk
		app                chunkenc.Appender
		first, last, limit int64
		predicted          bool
	)
	flush := func() bool {
		return current != nil && visit(chunks.Meta{MinTime: first, MaxTime: last, Chunk: current})
	}
	for i, point := range samples {
		if i%256 == 0 {
			if err := ctx.Err(); err != nil {
				return false, err
			}
		}
		t := point.Timestamp
		encoding := chunkenc.EncXOR
		h := point.Histogram
		if h != nil {
			encoding = chunkenc.EncHistogram
			if h.Float != nil {
				encoding = chunkenc.EncFloatHistogram
			}
		}

		cut := current == nil || current.Encoding() != encoding
		if !cut {
			n, size := current.NumSamples(), len(current.Bytes())
			if h == nil {
				if n == ownerChunkSamples/4 {
					limit = predictOwnerChunkEnd(first, last, limit, 4)
				}
				cut = t >= limit || n >= 2*ownerChunkSamples || size > chunkenc.MaxBytesPerXORChunk-19
			} else {
				target := chunkenc.TargetBytesPerHistogramChunk
				if !predicted && size >= target/4 {
					limit = predictOwnerChunkEnd(first, last, limit, float64(target)/float64(size))
					predicted = true
				}
				cut = (t >= limit || size >= target*2) &&
					(n >= chunkenc.MinSamplesPerHistogramChunk || t > ownerChunkRangeEnd(first))
			}
		}
		var previous chunkenc.Appender
		if cut {
			if flush() {
				return true, nil
			}
			previous = app
			var err error
			current, err = chunkenc.NewEmptyChunk(encoding)
			if err != nil {
				return false, err
			}
			app, err = current.Appender()
			if err != nil {
				return false, err
			}
			first, limit, predicted = t, ownerChunkLimit(t), false
		}

		if h == nil {
			app.Append(0, t, point.Value)
		} else {
			var replacement chunkenc.Chunk
			var recoded bool
			var err error
			if h.Int != nil {
				replacement, recoded, app, err = app.AppendHistogram(previous, 0, t, h.Int.Copy(), false)
			} else {
				replacement, recoded, app, err = app.AppendFloatHistogram(previous, 0, t, h.Float.Copy(), false)
			}
			if err != nil {
				return false, err
			}
			if replacement != nil {
				if !recoded {
					if !cut && flush() {
						return true, nil
					}
					first, limit, predicted = t, ownerChunkLimit(t), false
				}
				current = replacement
			}
		}
		last = t
	}
	return flush(), nil
}

func ownerChunkLimit(t int64) int64 {
	if end := ownerChunkRangeEnd(t); end != math.MaxInt64 {
		return end + 1
	}
	return math.MaxInt64
}

// computeChunkEndTime in Prometheus TSDB head_append.go predicts how to
// distribute samples across the remaining part of an aligned chunk range.
func predictOwnerChunkEnd(start, current, limit int64, ratio float64) int64 {
	n := float64(limit-start) / (float64(current-start+1) * ratio)
	if n <= 1 {
		return limit
	}
	return int64(float64(start) + float64(limit-start)/math.Floor(n))
}
