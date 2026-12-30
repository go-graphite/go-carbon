package prompart

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/oklog/ulid/v2"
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
	if plan.catalogLease != nil {
		var cancel context.CancelFunc
		ctx, cancel = plan.catalogLease.readContext(ctx)
		defer cancel()
	}

	// Filtered label names charge each source block's matching index rows.
	// Unfiltered names and label values use the index without a series cap.
	var limit int64
	if req.Label == "" && len(plan.matchers) != 0 {
		limit = limits.MaxFetchedSeries
	}
	headStart := r.floatArchived
	if r.floatOwner && limit > 0 {
		headStart = r.floatSealed
	}
	headMin, headMax := int64(math.MaxInt64), int64(math.MinInt64)
	if r.floatOwner {
		for _, block := range blocks[headStart:] {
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
	var split map[int64]bool
	var archiveRows map[int64]map[string]struct{}
	var archiveStarts map[int64]int64
	if r.floatOwner && r.floatArchived != 0 {
		archives := blocks[:r.floatArchived]
		archiveStarts = archiveLabelStarts(archives, plan)
		if limit > 0 {
			split, _ = archiveFragmentRanges(archives, nil, plan)
			if len(split) != 0 {
				archiveRows = make(map[int64]map[string]struct{}, len(split))
			}
		}
	}
	var builder labels.ScratchBuilder
	var key []byte
	for i, block := range blocks {
		recent := r.floatOwner && i >= headStart
		if block.labelStart != nil {
			block.manifest.SourceBounds.MinTime = *block.labelStart
		}
		if block.archiveBlock != nil && !block.archiveBlock.OutOfOrder {
			if start, ok := archiveStarts[block.manifest.SourceBounds.MinTime]; ok {
				block.manifest.SourceBounds.MinTime = start
			}
		}
		if recent && (!headSelected || block.manifest.Tenant != plan.tenant) ||
			!recent && !plan.matchesBlock(block) {
			continue
		}
		var seenRows map[string]struct{}
		if isArchiveFragment(blocks[i], split, plan.tenant) {
			start := blocks[i].manifest.SourceBounds.MinTime
			seenRows = archiveRows[start]
			if seenRows == nil {
				seenRows = make(map[string]struct{})
				archiveRows[start] = seenRows
			}
		}
		for i := range block.parts {
			err := block.parts[i].visitQueryParts(ctx, plan, func(part *sealedPart) error {
				return part.visitMatchingRows(ctx, plan, nil, r.caches, func(row int, _ run) error {
					if seenRows != nil {
						key = part.labelsAt(row, &builder).Bytes(key)
						if _, seen := seenRows[string(key)]; seen {
							return nil
						}
						seenRows[string(key)] = struct{}{}
					}
					if !recent {
						if err := chargeQueryLimit(count, 1, limit, prom.FetchedSeriesLimit); err != nil {
							return err
						}
					}
					part.collectLabels(row, req.Label, values)
					return nil
				})
			})
			if err != nil {
				var rejection *prom.QueryLimitError
				if !errors.As(err, &rejection) {
					return err
				}
				sourceBlocks := blocks
				if r.floatOwner {
					sourceBlocks = blocks[:headStart]
				}
				var ids []string
				for _, source := range sourceBlocks {
					if !plan.matchesBlock(source) {
						continue
					}
					if _, err := ulid.ParseStrict(source.manifest.Block); err != nil {
						// An archive-off native seal has no upstream TSDB block ID.
						return rejection
					}
					ids = append(ids, source.manifest.Block)
				}
				return labelConsistencyLimit(rejection, ids)
			}
		}
	}
	return ctx.Err()
}

// SourceLabelLimitError carries the overlapping TSDB block IDs used in
// the filtered label-name query's consistency error.
type SourceLabelLimitError struct {
	*prom.QueryLimitError
	Blocks []string
}

func (e *SourceLabelLimitError) Unwrap() error { return e.QueryLimitError }

func labelConsistencyLimit(err *prom.QueryLimitError, ids []string) error {
	slices.Sort(ids)
	return &SourceLabelLimitError{QueryLimitError: err, Blocks: slices.Compact(ids)}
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
