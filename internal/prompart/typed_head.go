package prompart

import (
	"cmp"
	"context"
	"errors"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

func compareTypedTime(a, b sample) int {
	return cmp.Compare(a.Timestamp, b.Timestamp)
}

// Use the existing source chunk format for typed rows. The Prometheus chunk
// appenders handle delta encoding, schema changes and reset headers.
func typedSourceRun(samples []sample, ref storage.SeriesRef) (sourceRun, error) {
	out := sourceRun{ref: ref}
	var current chunkenc.Chunk
	var app, previous chunkenc.Appender
	var first, last int64
	flush := func() {
		if current != nil {
			out.chunks = append(out.chunks, sourceChunk{Meta: chunks.Meta{
				Ref: chunks.ChunkRef(len(out.chunks) + 1), MinTime: first, MaxTime: last, Chunk: current,
			}})
		}
	}

	for i, point := range samples {
		if i != 0 && point.Timestamp <= last {
			return sourceRun{}, errors.New("unordered typed Prometheus head samples")
		}
		encoding := chunkenc.EncXOR
		h := point.Histogram
		if h != nil {
			encoding = chunkenc.EncHistogram
			if h.Float != nil {
				encoding = chunkenc.EncFloatHistogram
			}
		}
		if current == nil || current.Encoding() != encoding || current.NumSamples() >= floatPartChunkRows {
			flush()
			previous = app
			var err error
			current, err = chunkenc.NewEmptyChunk(encoding)
			if err != nil {
				return sourceRun{}, err
			}
			app, err = current.Appender()
			if err != nil {
				return sourceRun{}, err
			}
			first = point.Timestamp
		}
		if h == nil {
			app.Append(0, point.Timestamp, point.Value)
		} else {
			var newChunk chunkenc.Chunk
			var recoded bool
			var next chunkenc.Appender
			var err error
			if h.Int != nil {
				newChunk, recoded, next, err = app.AppendHistogram(previous, 0, point.Timestamp, h.Int.Copy(), false)
			} else {
				newChunk, recoded, next, err = app.AppendFloatHistogram(previous, 0, point.Timestamp, h.Float.Copy(), false)
			}
			if err != nil {
				return sourceRun{}, err
			}
			if newChunk != nil {
				if !recoded {
					flush()
					first = point.Timestamp
				}
				current = newChunk
			}
			app = next
		}
		last = point.Timestamp
	}
	flush()
	return out, nil
}

func selectTypedHeadRow(ctx context.Context, key labels.Labels, src sourceRun, plan selectPlan, accounting *queryAccounting, out []storage.Series) ([]storage.Series, error) {
	var selected []sourceChunk
	for _, chunk := range src.chunks {
		if !plan.window.overlaps(chunk.MinTime, chunk.MaxTime) {
			continue
		}
		if !plan.labelsOnly && !plan.sourceChunks && accounting.maxChunkBytes != 0 {
			if err := accounting.addChunkBytes(chunk.Meta); err != nil {
				return nil, err
			}
		}
		selected = append(selected, chunk)
	}
	if len(selected) == 0 {
		return out, nil
	}
	if err := accounting.addSourceRun(key, int64(len(selected))); err != nil {
		return nil, err
	}
	if plan.labelsOnly {
		return append(out, &storage.SeriesEntry{Lset: key}), nil
	}
	if plan.sourceChunks {
		return appendSelectChunkRow(out, key, selected, plan.window, accounting)
	}
	src.chunks = selected
	var decoder sampleDecoder
	points, err := decoder.decode(ctx, src)
	if err != nil {
		return nil, err
	}
	points = plan.window.samples(points)
	if plan.windows != nil {
		points = clipReadWindows(points, *plan.windows)
	}
	if err := accounting.addSamples(int64(len(points))); err != nil {
		return nil, err
	}
	if plan.visitSamples != nil {
		if len(points) != 0 && !plan.visitSamples(key, points) {
			return nil, errStopSelectRows
		}
		return out, nil
	}
	return append(out, newHistoricalSeries(key, points, selected)), nil
}
