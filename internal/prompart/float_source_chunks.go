package prompart

import (
	"context"
	"slices"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

// Writable generations partition the journal, so their physical chunks can
// split a single logical TSDB head chunk or join separate ones. Reconstruct
// the logical chunks from the pinned rows before applying the query window.
func (r *Reader) selectOwnerSourceChunks(ctx context.Context, blocks []sealedBlock, plan selectPlan, accounting *queryAccounting, out *selectChunkRows) error {
	return r.visitOwnerSourceChunks(ctx, blocks, plan, func(key labels.Labels, selected []sourceChunk) error {
		if err := accounting.addSourceRun(key, int64(len(selected))); err != nil {
			return err
		}
		if out == nil {
			var it chunkenc.Iterator
			for _, chunk := range selected {
				if err := accountSelectChunk(chunk.Meta, plan.window, accounting, &it); err != nil {
					return err
				}
			}
			return nil
		}
		owned, err := collectSelectChunks(selected, plan.window, accounting)
		if err == nil {
			return out.append(ctx, key, owned, nil)
		}
		return err
	})
}

func (r *Reader) visitOwnerSourceChunks(ctx context.Context, blocks []sealedBlock, plan selectPlan, visit func(labels.Labels, []sourceChunk) error) error {
	if len(blocks) == 0 {
		return nil
	}
	plan.sourceChunks = true
	window := plan.window
	scan := sourceWindow{start: ownerChunkRangeStart(window.start), end: ownerChunkRangeEnd(window.end)}
	byKey := make(map[string]int)
	var series []*ownerMembershipSeries
	builder := labels.NewScratchBuilder(16)
	var keyBuf []byte
	err := r.visitOwnerRows(ctx, blocks, plan, scan, func(row ownerMembershipRow) error {
		key := row.part.labelsAt(row.ordinal, &builder)
		keyBuf = key.Bytes(keyBuf)
		i, ok := byKey[string(keyBuf)]
		if !ok {
			i = len(series)
			byKey[string(keyBuf)] = i
			series = append(series, &ownerMembershipSeries{key: key})
		}
		series[i].rows = append(series[i].rows, row)
		return nil
	})
	if err != nil {
		return err
	}

	slices.SortFunc(series, func(a, b *ownerMembershipSeries) int {
		return labels.Compare(a.key, b.key)
	})
	reader := ownerMembershipSamples{plan: plan}
	defer reader.cursor.close()
	var tasks []ownerMembershipTask
	work := make([]ownerMembershipWork, min(len(series), ownerMembershipBatchSize))
	for batch := range slices.Chunk(series, ownerMembershipBatchSize) {
		tasks = ownerMembershipTasks(tasks[:0], batch)
		for _, task := range tasks {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := reader.collect(ctx, &work[task.series], *task.row, scan, false); err != nil {
				return err
			}
		}
		for i, row := range batch {
			current := &work[i]
			selected, err := current.sourceChunks(ctx, window)
			if err != nil {
				return err
			}
			if len(selected) != 0 {
				if err := visit(row.key, selected); err != nil {
					return err
				}
			}
			clear(current.inOrder)
			clear(current.late)
			current.inOrder, current.late = current.inOrder[:0], current.late[:0]
		}
	}
	return nil
}

func (s *ownerMembershipWork) sourceChunks(ctx context.Context, window sourceWindow) ([]sourceChunk, error) {
	var selected []sourceChunk
	keep := func(meta chunks.Meta) bool {
		if window.overlaps(meta.MinTime, meta.MaxTime) {
			selected = append(selected, sourceChunk{Meta: meta})
		}
		return false
	}
	slices.SortStableFunc(s.inOrder, compareTypedTime)
	if _, err := visitOwnerInOrderChunks(ctx, compactIntakeTyped(s.inOrder), keep); err != nil {
		return nil, err
	}
	for points := range slices.Chunk(s.late, ownerLateChunkSamples) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		slices.SortStableFunc(points, compareTypedTime)
		run, err := typedSourceRun(compactIntakeTyped(points), 1)
		if err != nil {
			return nil, err
		}
		for _, chunk := range run.chunks {
			keep(chunk.Meta)
		}
	}
	return selected, nil
}
