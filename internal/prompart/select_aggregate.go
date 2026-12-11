package prompart

import (
	"context"
	"slices"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

// SelectAggregate walks the ordinary merge without allocating a retained
// sample slice for every source series. On decline the caller repeats the
// raw read. The same sealed snapshot is immutable between those reads.
func (r *Reader) SelectAggregate(ctx context.Context, req prom.SelectRequest) ([]prom.SelectSeries, *prom.AggregateResult, error) {
	grid := req.Aggregate
	aggregate, err := prom.NewAggregator(grid)
	if err != nil {
		return nil, nil, err
	}
	if req.Start > grid.Start-grid.Lookback+1 || req.End < grid.End {
		return nil, nil, prom.ErrAggregateDecline
	}
	var scratch []prom.SelectSample
	err = r.visitSelect(ctx, req, promwire.QueryLimits{}, func(sets []storage.SeriesSet, _ selectPlan, _ *prom.ReadWindows) error {
		return visitImportedSeries(ctx, sets, func(ls labels.Labels, points []sample) error {
			if len(points) > promwire.MaxSelectFrame/32 {
				return prom.ErrAggregateDecline
			}
			scratch = slices.Grow(scratch[:0], len(points))[:len(points)]
			for i, point := range points {
				scratch[i] = prom.SelectSample(point)
			}
			return aggregate.Add(ctx, ls, scratch)
		})
	})
	if err != nil {
		return nil, nil, err
	}
	rows, counts, err := aggregate.Result(ctx)
	return rows, &counts, err
}
