package prompart

import (
	"bytes"
	"context"
	"errors"
	"io"
	"slices"

	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

func (p sealedPart) selectRows(ctx context.Context, plan selectPlan, accounting *queryAccounting, rows []storage.Series) ([]storage.Series, error) {
	data := partFrameCursor{ctx: ctx, part: p}
	defer data.close()
	var runData bytes.Buffer
	var sealed sourceRun
	var source sourceChunkReader
	var decoder sampleDecoder
	for _, row := range p.rows {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !plan.window.overlaps(row.MinMS, row.MaxMS) || !matchLabels(row.key, plan.matchers) {
			continue
		}
		if err := data.seek(row.Offset); err != nil {
			return nil, err
		}
		runData.Reset()
		if _, err := runData.ReadFrom(io.LimitReader(&data, int64(row.Bytes))); err != nil {
			return nil, err
		}
		if uint64(runData.Len()) != row.Bytes {
			return nil, io.ErrUnexpectedEOF
		}
		if err := source.readRun(runData.Bytes(), p.desc.blockBounds(), &sealed, !plan.labelsOnly); err != nil {
			return nil, err
		}
		if sealed.chunks[0].MinTime != row.MinMS || sealed.chunks[len(sealed.chunks)-1].MaxTime != row.MaxMS {
			return nil, errors.New("source chunks do not cover run bounds")
		}
		count := plan.window.countChunks(sealed)
		if count == 0 {
			continue
		}
		if err := accounting.addSeries(row.key); err != nil {
			return nil, err
		}
		if plan.labelsOnly {
			rows = append(rows, &storage.SeriesEntry{Lset: row.key})
			continue
		}
		if err := accounting.addChunks(count); err != nil {
			return nil, err
		}
		points, err := decoder.decode(ctx, sealed)
		if err != nil {
			return nil, err
		}
		points = plan.window.samples(points)
		if err := accounting.addSamples(int64(len(points))); err != nil {
			return nil, err
		}
		selected := importedSamples(slices.Clone(points))
		rows = append(rows, &storage.SeriesEntry{
			Lset: row.key,
			SampleIteratorFn: func(chunkenc.Iterator) chunkenc.Iterator {
				return storage.NewListSeriesIterator(selected)
			},
		})
	}
	return rows, nil
}
