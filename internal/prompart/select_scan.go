package prompart

import (
	"bytes"
	"context"
	"errors"
	"io"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

func (p *sealedPart) selectRows(ctx context.Context, plan selectPlan, caches *readCaches, accounting *queryAccounting, rows []storage.Series) ([]storage.Series, error) {
	data := partFrameCursor{ctx: ctx, part: p}
	var chunkPlan *sourceChunkPlan
	if caches != nil {
		data.cache = &caches.blocks
	}
	if !plan.labelsOnly && (caches != nil || plan.windows != nil) {
		chunkPlan = &sourceChunkPlan{window: plan.window, windows: plan.windows}
	}
	defer data.close()
	var runData bytes.Buffer
	var scratch []byte
	var sealed sourceRun
	var source sourceChunkReader
	var decoder sampleDecoder
	builder := labels.NewScratchBuilder(16)
	err := p.visitMatchingRows(ctx, plan, &plan.window, caches, func(ordinal int, row run) error {
		if p.mapped != nil && (plan.labelsOnly || chunkPlan != nil) && !p.mapped.hasChunk(ordinal, plan.window) {
			return nil
		}
		if plan.fastRows {
			payload, err := data.runBytes(row, &scratch)
			if err != nil {
				return err
			}
			if err := decodeSealedSourceRun(payload, p, row, &source, &sealed, !plan.labelsOnly, chunkPlan); err != nil {
				return err
			}
		} else if err := readSealedSourceRun(&data, row, &runData, &source, &sealed, !plan.labelsOnly, chunkPlan); err != nil {
			return err
		}
		var count int64
		if chunkPlan == nil {
			count = plan.window.countChunks(sealed)
		} else {
			count = int64(len(chunkPlan.chunks))
		}
		if count == 0 {
			return nil
		}
		var key labels.Labels
		if plan.fastRows && p.mapped != nil {
			key = p.mapped.ownedLabelsAt(ordinal, &builder)
		} else {
			key = p.labelsAt(ordinal, &builder)
		}
		if err := accounting.addSourceRun(key, count); err != nil {
			return err
		}
		if plan.labelsOnly {
			rows = append(rows, &storage.SeriesEntry{Lset: key})
			return nil
		}
		if chunkPlan != nil {
			if err := chunkPlan.load(ctx, &source, &sealed); err != nil {
				return err
			}
		}
		if accounting.maxChunkBytes > 0 {
			for _, chunk := range sealed.chunks {
				if plan.window.includes(chunk.Meta, sealed.deleted) {
					if err := accounting.addChunkBytes(chunk.Meta); err != nil {
						return err
					}
				}
			}
		}
		points, err := decoder.decode(ctx, sealed)
		if err != nil {
			return err
		}
		points = plan.window.samples(points)
		if plan.windows != nil {
			points = clipReadWindows(points, *plan.windows)
		}
		if err := accounting.addSamples(int64(len(points))); err != nil {
			return err
		}
		rows = append(rows, newHistoricalSeries(key, points, sealed.chunks))
		return nil
	})
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func readSealedSourceRun(data *partFrameCursor, row run, buf *bytes.Buffer, source *sourceChunkReader, sealed *sourceRun, load bool, plan *sourceChunkPlan) error {
	if err := data.seek(row.Offset); err != nil {
		return err
	}
	buf.Reset()
	if _, err := buf.ReadFrom(io.LimitReader(data, int64(row.Bytes))); err != nil {
		return err
	}
	if uint64(buf.Len()) != row.Bytes {
		return io.ErrUnexpectedEOF
	}
	return decodeSealedSourceRun(buf.Bytes(), data.part, row, source, sealed, load, plan)
}

func decodeSealedSourceRun(payload []byte, part *sealedPart, row run, source *sourceChunkReader, sealed *sourceRun, load bool, plan *sourceChunkPlan) error {
	if err := source.readRunPlan(payload, part.desc.blockBounds(), sealed, load, plan); err != nil {
		return err
	}
	if sealed.chunks[0].MinTime != row.MinMS || sealed.chunks[len(sealed.chunks)-1].MaxTime != row.MaxMS {
		return errors.New("source chunks do not cover run bounds")
	}
	return nil
}
