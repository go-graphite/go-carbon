package prompart

import (
	"context"
	"errors"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

// SelectGroupedRangeInProcess visits ordered source rows directly when one
// local block covers the request. Parts of one block have disjoint label
// ranges, so no historical merge is necessary. A declined range returns the
// raw rows of the same pinned snapshot.
func (r *Reader) SelectGroupedRangeInProcess(ctx context.Context, req prom.SelectRequest) ([]prom.SelectSeries, *prom.RangeResult, bool, error) {
	if req.Aggregate.Op == prom.AggregateNone || req.LabelsOnly || !prom.CanPushSelectRange(req) {
		return nil, nil, false, nil
	}
	raw := req
	raw.Mode = 0
	raw.RangeRateInfo = false
	blocks, plan, err := r.pinSelect(ctx, raw)
	if err != nil {
		return nil, nil, true, err
	}
	defer r.mu.RUnlock()
	if plan.catalogLease != nil {
		var cancel context.CancelFunc
		ctx, cancel = plan.catalogLease.readContext(ctx)
		defer cancel()
	}
	block := r.singleLocalSelectBlock(blocks, plan)
	if block == nil {
		return nil, nil, false, nil
	}

	rows, result, err := prom.EvaluateSelectRangeRowsInProcess(ctx, req, func(yield func(prom.SelectSeries, error) bool) {
		visitPlan := plan
		visitPlan.visitSamples = func(key labels.Labels, points []sample) bool {
			return yield(prom.SelectSeries{Labels: key, Samples: points}, nil)
		}
		if _, err := r.selectBlock(ctx, block, visitPlan, &queryAccounting{}); err != nil && !errors.Is(err, errStopSelectRows) {
			yield(prom.SelectSeries{}, err)
		}
	})
	if result != nil || err != nil {
		return rows, result, true, err
	}

	rawRows, err := r.selectBlock(ctx, block, plan, &queryAccounting{})
	if err != nil {
		return nil, nil, true, err
	}
	rows, err = collectSelectRows(ctx, []storage.SeriesSet{&importedSeriesSet{remaining: rawRows}}, prom.SelectRequest{}, false, nil)
	return rows, nil, true, err
}

// A single local block has disjoint label ranges, so its ordered rows can
// be consumed without retaining them for a historical merge.
func (r *Reader) singleLocalSelectBlock(blocks []sealedBlock, plan selectPlan) *sealedBlock {
	var block *sealedBlock
	for i := range blocks {
		if plan.matchesBlock(blocks[i]) {
			if block != nil {
				return nil
			}
			block = &blocks[i]
		}
	}
	// A reassembled block retains the dispatch of its original fragments.
	if block != nil && (block.manifestPin != (v2part.Digest{}) ||
		block.archiveBlock != nil && block.archiveBlock.Reassembled) {
		return nil
	}

	return block
}
