package prompart

import (
	"context"
	"maps"
	"slices"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
)

// DiscoverLabels returns sorted, distinct names (when req.Label is empty)
// or values from whole overlapping TSDB blocks. As with the TSDB label
// APIs, the bounds select blocks and the matchers select their index rows.
func (r *Reader) DiscoverLabels(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits) ([]string, error) {
	blocks, plan, err := r.pinSelect(ctx, req)
	if err != nil {
		return nil, err
	}
	defer r.mu.RUnlock()

	// Filtered label names charge each source block's matching index rows.
	// Unfiltered names and label values use the index without a series cap.
	var limit int64
	if req.Label == "" && len(plan.matchers) != 0 {
		limit = limits.MaxFetchedSeries
	}
	values := make(map[string]struct{})
	var count int64
	for _, block := range blocks {
		if !plan.matchesBlock(block) {
			continue
		}
		for _, part := range block.parts {
			for _, row := range part.rows {
				if err := ctx.Err(); err != nil {
					return nil, err
				}
				if !matchLabels(row.key, plan.matchers) {
					continue
				}
				if err := chargeQueryLimit(&count, 1, limit, prom.FetchedSeriesLimit); err != nil {
					return nil, err
				}
				if req.Label == "" {
					row.key.Range(func(l labels.Label) { values[l.Name] = struct{}{} })
				} else if value := row.key.Get(req.Label); value != "" || row.key.Has(req.Label) {
					values[value] = struct{}{}
				}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return slices.Sorted(maps.Keys(values)), nil
}
