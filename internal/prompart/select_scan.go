package prompart

import (
	"bytes"
	"context"
	"errors"
	"io"

	"github.com/go-graphite/go-carbon/points"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

var errStopSelectRows = errors.New("stop reading select rows")

type selectSourceRow struct {
	ordinal int
	run     run
}

func (p *sealedPart) selectRows(ctx context.Context, plan selectPlan, caches *readCaches, accounting *queryAccounting, builder *labels.ScratchBuilder, rows []storage.Series) ([]storage.Series, error) {
	if p.live != nil {
		return p.selectFloatHead(ctx, plan, accounting, rows)
	}
	data := partFrameCursor{ctx: ctx, part: p, s3Reads: plan.s3Reads}
	if p.s3Data == nil {
		data.admission = plan.frameAdmission
	}
	var chunkPlan *sourceChunkPlan
	if caches != nil {
		data.cache = &caches.blocks
		if caches.local != nil && len(caches.local.blocks) != 0 {
			data.frameShards = caches.local
		}
	}
	if !plan.labelsOnly && (caches != nil || plan.windows != nil || plan.sourceChunks) {
		chunkPlan = &sourceChunkPlan{window: plan.window, windows: plan.windows}
	}
	defer data.close()
	var runData bytes.Buffer
	var scratch []byte
	var sealed sourceRun
	var source sourceChunkReader
	var decoder sampleDecoder
	var floats []points.Point
	consume := func(ordinal int, row run, active *activeSelectGroup) error {
		if plan.fastRows || p.frameDigests != nil {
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
		var err error
		if active != nil {
			key, err = active.key, active.account(count, accounting)
		} else {
			key, err = p.accountSelectRow(ordinal, count, accounting, builder)
		}
		if err != nil {
			return err
		}
		if plan.labelsOnly {
			rows = append(rows, &storage.SeriesEntry{Lset: key})
			return nil
		}
		if plan.sourceChunks {
			if len(sealed.deleted) != 0 {
				return ErrSelectSourceChunksDeclined
			}
			if err := chunkPlan.load(ctx, &source, &sealed); err != nil {
				return err
			}
			rows, err = appendSelectChunkRow(rows, key, sealed.chunks, plan.window, accounting)
			return err
		}
		if plan.visitFloats != nil && chunkPlan != nil && accounting.maxChunkBytes == 0 {
			var ok bool
			floats, ok = chunkPlan.decodeFloatRun(ctx, &sealed, floats[:0])
			if ok {
				if err := accounting.addSamples(int64(len(floats))); err != nil {
					return err
				}
				if len(floats) != 0 {
					plan.visitFloats(key, floats)
				}
				return nil
			}
		}
		var points []sample
		if chunkPlan != nil && accounting.maxChunkBytes == 0 {
			points, err = chunkPlan.decode(ctx, &source, &decoder, &sealed)
		} else {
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
			points, err = decoder.decode(ctx, sealed)
		}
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
		if plan.visitSamples != nil {
			// A matched chunk can still produce no samples. The ordinary
			// single-source merge omits these rows before range evaluation.
			if len(points) != 0 && !plan.visitSamples(key, points) {
				return errStopSelectRows
			}
			return nil
		}
		result := newHistoricalSeries(key, points, sealed.chunks)
		if active != nil {
			active.hasSamples = active.hasSamples || len(points) != 0
			if plan.gatherActive && (!plan.activeDropEmpty || len(points) != 0) {
				active.rows = append(active.rows, result)
			}
		}
		rows = append(rows, result)
		return nil
	}
	if plan.activeRows != nil {
		for _, hit := range plan.activeRows {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			ordinal := int(hit.ordinal)
			row := p.runAt(ordinal)
			if !plan.window.overlaps(row.MinMS, row.MaxMS) {
				continue
			}
			if err := consume(ordinal, row, &plan.activeSeals.groups[hit.group]); err != nil {
				return nil, err
			}
		}
		return rows, nil
	}
	skipThrough := -1
	if batch := plan.s3Batch; batch != nil {
		data.prefetched = batch.frames
		for _, row := range batch.rows {
			if err := consume(row.ordinal, row.run, nil); err != nil {
				return nil, err
			}
			skipThrough = row.ordinal
		}
		if batch.complete {
			return rows, ctx.Err()
		}
	}
	var pending []selectSourceRow
	if p.s3Data != nil && plan.s3Reads != nil {
		if plan.s3Batch == nil {
			pending = make([]selectSourceRow, 0, s3BatchRows)
		} else {
			// A partial lookahead stops on the original batch boundary.
			pending = plan.s3Batch.rows[:0:s3BatchRows]
		}
	}
	flush := func() error {
		if len(pending) == 0 {
			return nil
		}
		data.prefetchRows(pending)
		for _, row := range pending {
			if err := consume(row.ordinal, row.run, nil); err != nil {
				return err
			}
		}
		pending = pending[:0]
		return nil
	}
	if plan.rowBatch != nil {
		for i, row := range plan.rowBatch {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			data.localRows = plan.rowBatch[i+1:]
			if err := consume(row.ordinal, row.run, nil); err != nil {
				return nil, err
			}
		}
		return rows, nil
	}
	err := p.visitSelectRows(ctx, plan, caches, func(ordinal int, row run) error {
		if ordinal <= skipThrough {
			return nil
		}
		if pending == nil {
			return consume(ordinal, row, nil)
		}
		pending = append(pending, selectSourceRow{ordinal, row})
		if len(pending) == cap(pending) {
			return flush()
		}
		return nil
	})
	if err == nil {
		err = flush()
	}
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func (p *sealedPart) accountSelectRow(row int, chunks int64, accounting *queryAccounting, builder *labels.ScratchBuilder) (labels.Labels, error) {
	index, compact := p.index.(*floatQueryIndex)
	if !compact || accounting.uniqueRows || accounting.limits.MaxFetchedSeries == 0 {
		key := p.labelsAt(row, builder)
		return key, accounting.addSourceRun(key, chunks)
	}

	// A repeated seal row can reuse the labels already owned by this
	// query. Charge every fragment's chunks in the original visit order.
	accounting.key = index.appendLabelKey(row, accounting.key[:0])
	key, found := accounting.series[string(accounting.key)]
	if !found {
		key = index.labelsAt(row, builder)
		if err := accounting.recordSeries(key); err != nil {
			return labels.EmptyLabels(), err
		}
	}
	return key, accounting.addChunks(chunks)
}

func (p *sealedPart) visitSelectRows(ctx context.Context, plan selectPlan, caches *readCaches, visit func(int, run) error) error {
	return p.visitMatchingRows(ctx, plan, &plan.window, caches, func(ordinal int, row run) error {
		if p.mapped != nil && (plan.labelsOnly || caches != nil || plan.windows != nil) && !p.mapped.hasChunk(ordinal, plan.window) {
			return nil
		}
		return visit(ordinal, row)
	})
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
	if err := source.readRunPlan(payload, &part.desc, sealed, load, plan); err != nil {
		return err
	}
	if sealed.chunks[0].MinTime != row.MinMS || sealed.chunks[len(sealed.chunks)-1].MaxTime != row.MaxMS {
		return errors.New("source chunks do not cover run bounds")
	}
	return nil
}
