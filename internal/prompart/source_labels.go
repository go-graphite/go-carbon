package prompart

import (
	"context"
	"maps"
	"math"
	"slices"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
)

// DiscoverLabels returns sorted, distinct names (when req.Label is empty)
// or values from whole overlapping TSDB blocks. As with the TSDB label
// APIs, the bounds select blocks and the matchers select their index rows.
func (r *Reader) DiscoverLabels(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits) ([]string, error) {
	values := make(map[string]struct{})
	var count int64
	if err := r.discoverLabels(ctx, req, limits, &count, values); err != nil {
		return nil, err
	}
	return slices.Sorted(maps.Keys(values)), ctx.Err()
}

func (r *Reader) discoverLabels(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits, count *int64, values map[string]struct{}) error {
	blocks, plan, err := r.pinSelect(ctx, req)
	if err != nil {
		return err
	}
	defer r.mu.RUnlock()

	// Filtered label names charge each source block's matching index rows.
	// Unfiltered names and label values use the index without a series cap.
	var limit int64
	if req.Label == "" && len(plan.matchers) != 0 {
		limit = limits.MaxFetchedSeries
	}
	headMin, headMax := int64(math.MaxInt64), int64(math.MinInt64)
	if r.floatOwner {
		for _, block := range blocks[r.floatArchived:] {
			if block.manifest.Tenant == plan.tenant {
				start := block.manifest.SourceBounds.MinTime
				if block.labelStart != nil {
					start = *block.labelStart
				}
				headMin = min(headMin, start)
				headMax = max(headMax, block.manifest.SourceBounds.MaxTime)
			}
		}
	}
	headSelected := headMin < headMax && plan.window.overlaps(headMin, headMax-1)
	var headRows map[string]struct{}
	if headSelected && limit > 0 {
		headRows = make(map[string]struct{})
	}
	var builder labels.ScratchBuilder
	var key []byte
	for i, block := range blocks {
		recent := r.floatOwner && i >= r.floatArchived
		if block.labelStart != nil {
			block.manifest.SourceBounds.MinTime = *block.labelStart
		}
		if recent && (!headSelected || block.manifest.Tenant != plan.tenant) ||
			!recent && !plan.matchesBlock(block) {
			continue
		}
		for i := range block.parts {
			err := block.parts[i].visitQueryParts(ctx, plan, func(part *sealedPart) error {
				return part.visitMatchingRows(ctx, plan, nil, r.caches, func(row int, _ run) error {
					if recent && headRows != nil {
						key = part.labelsAt(row, &builder).Bytes(key)
						if _, seen := headRows[string(key)]; seen {
							return nil
						}
						headRows[string(key)] = struct{}{}
					}
					if err := chargeQueryLimit(count, 1, limit, prom.FetchedSeriesLimit); err != nil {
						return err
					}
					part.collectLabels(row, req.Label, values)
					return nil
				})
			})
			if err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

func (p *sealedPart) collectLabels(row int, name string, values map[string]struct{}) {
	if p.index != nil {
		p.index.collectLabels(row, name, values)
		return
	}
	key := p.keys[row]
	if name == "" {
		key.Range(func(l labels.Label) { values[l.Name] = struct{}{} })
	} else if value := key.Get(name); value != "" || key.Has(name) {
		values[value] = struct{}{}
	}
}

func (q *queryIndex) collectLabels(row int, name string, values map[string]struct{}) {
	pairs := q.labelPairs(row)
	if name == "" {
		for i := 0; i < len(pairs); i += 2 {
			q.collectSymbol(q.symbolAt(pairs[i]), values)
		}
	} else if value, ok := q.labelValue(pairs, name); ok {
		q.collectSymbol(value, values)
	}
}

func (q *queryIndex) collectSymbol(value string, values map[string]struct{}) {
	if q.mappedSymbols() {
		copyMappedLabel(value, values)
	} else {
		values[value] = struct{}{}
	}
}
