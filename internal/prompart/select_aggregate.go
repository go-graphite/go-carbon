package prompart

import (
	"context"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

// SelectAggregate walks the ordinary merge without allocating a retained
// sample slice for every source series. On decline the caller repeats the
// raw read. The same sealed snapshot is immutable between those reads.
func (r *Reader) SelectAggregate(ctx context.Context, req prom.SelectRequest) ([]prom.SelectSeries, *prom.AggregateResult, error) {
	return r.selectAggregate(ctx, req, false)
}

// SelectAggregateInProcess can aggregate borrowed, ordered rows from a
// single local block without building historical series for the merge.
func (r *Reader) SelectAggregateInProcess(ctx context.Context, req prom.SelectRequest) ([]prom.SelectSeries, *prom.AggregateResult, error) {
	return r.selectAggregate(ctx, req, true)
}

func (r *Reader) selectAggregate(ctx context.Context, req prom.SelectRequest, inProcess bool) ([]prom.SelectSeries, *prom.AggregateResult, error) {
	grid := req.Aggregate
	aggregate, err := prom.NewAggregator(grid)
	if err != nil {
		return nil, nil, err
	}
	defer aggregate.Release()
	if req.Start > grid.Start-grid.Lookback+1 || req.End < grid.End {
		return nil, nil, prom.ErrAggregateDecline
	}
	blocks, plan, err := r.pinSelect(ctx, req)
	if err != nil {
		return nil, nil, err
	}
	defer r.mu.RUnlock()
	if plan.catalogLease != nil {
		var cancel context.CancelFunc
		ctx, cancel = plan.catalogLease.readContext(ctx)
		defer cancel()
	}

	addSamples := func(ls labels.Labels, samples []sample) error {
		if len(samples) > promwire.MaxSelectFrame/32 {
			return prom.ErrAggregateDecline
		}
		return aggregate.Add(ctx, ls, samples)
	}
	accounting := &queryAccounting{}
	var block *sealedBlock
	if inProcess && !req.LabelsOnly {
		block = r.singleLocalSelectBlock(blocks, plan)
	}
	if block != nil {
		plan.windows = selectReadWindows(req)
		var aggregateErr error
		// The merge path finishes scanning before evaluating. Continue
		// the read after a decline so a later storage error still wins.
		plan.visitSamples = func(ls labels.Labels, samples []sample) bool {
			if aggregateErr == nil {
				aggregateErr = addSamples(ls, samples)
			}
			return true
		}
		plan.visitFloats = func(ls labels.Labels, run []points.Point) {
			if aggregateErr != nil {
				return
			}
			if len(run) > promwire.MaxSelectFrame/32 {
				aggregateErr = prom.ErrAggregateDecline
				return
			}
			aggregateErr = aggregate.AddFloatRun(ctx, ls, run)
		}
		_, err = r.selectBlock(ctx, block, plan, accounting)
		if err == nil {
			err = aggregateErr
		}
	} else {
		err = r.visitPinnedSelect(ctx, req, blocks, plan, accounting, func(sets []storage.SeriesSet, _ selectPlan, _ *prom.ReadWindows) error {
			return visitImportedSeries(ctx, sets, false, func(ls labels.Labels, samples []sample, _ bool) error {
				return addSamples(ls, samples)
			})
		})
	}
	if err != nil {
		return nil, nil, err
	}
	rows, counts, err := aggregate.Result(ctx)
	return rows, &counts, err
}
