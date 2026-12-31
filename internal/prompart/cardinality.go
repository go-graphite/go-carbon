package prompart

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"os"
	"slices"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

var errMissingCardinalityBudget = errors.New("sealed cardinality requires a positive source series budget")

// CardinalityLabels returns the unique label sets of matching series in the
// overlapping source blocks. The budget counts rows before deduplication,
// including repeated series in different blocks.
func (r *Reader) CardinalityLabels(ctx context.Context, req prom.SelectRequest, maxRows int64) ([]labels.Labels, error) {
	var count int64
	rows, err := r.appendCardinalityLabels(ctx, req, maxRows, &count, nil)
	if err != nil {
		return nil, err
	}
	return sortedCardinalityLabels(ctx, rows)
}

func (r *Reader) appendCardinalityLabels(ctx context.Context, req prom.SelectRequest, maxRows int64, count *int64, rows []labels.Labels) ([]labels.Labels, error) {
	if maxRows <= 0 {
		return nil, errMissingCardinalityBudget
	}
	blocks, plan, err := r.pinSelect(ctx, req)
	if err != nil {
		return nil, err
	}
	defer r.mu.RUnlock()
	if plan.catalogLease != nil {
		var cancel context.CancelFunc
		ctx, cancel = plan.catalogLease.readContext(ctx)
		defer cancel()
	}

	builder := labels.NewScratchBuilder(16)
	for _, block := range blocks {
		if !plan.matchesBlock(block) {
			continue
		}
		for i := range block.parts {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			err := block.parts[i].visitQueryParts(ctx, plan, func(part *sealedPart) error {
				cursor := partFrameCursor{ctx: ctx, part: part, s3Reads: plan.s3Reads}
				defer cursor.close()
				var prefix [binary.MaxVarintLen64]byte
				return part.visitMatchingRows(ctx, plan, nil, r.caches, func(row int, _ run) error {
					weight := int64(1)
					if block.archiveBlock != nil && block.archiveBlock.Reassembled {
						source := part.runAt(row)
						if err := cursor.seek(source.Offset); err != nil {
							return err
						}
						header := prefix[:min(source.Bytes, uint64(len(prefix)))]
						if _, err := io.ReadFull(&cursor, header); err != nil {
							return err
						}
						n, consumed := binary.Uvarint(header)
						if consumed <= 0 || n == 0 || n > math.MaxInt64 {
							return errors.New("invalid reassembled archive row count")
						}
						weight = int64(n)
					}
					if err := chargeQueryLimit(count, weight, maxRows, prom.FetchedSeriesLimit); err != nil {
						return err
					}
					rows = append(rows, part.labelsAt(row, &builder))
					return nil
				})
			})
			if err != nil {
				return nil, err
			}
		}
	}
	return rows, ctx.Err()
}

// CardinalityLabels uses native TSDB postings for a tenant mounted through a
// file bucket. Like imported parts, it counts each matching source row once.
func (r *HistoryReader) CardinalityLabels(ctx context.Context, req prom.SelectRequest, maxRows int64) ([]labels.Labels, error) {
	var count int64
	rows, err := r.appendCardinalityLabels(ctx, req, maxRows, &count, nil)
	if err != nil {
		return nil, err
	}
	return sortedCardinalityLabels(ctx, rows)
}

func (r *HistoryReader) appendCardinalityLabels(ctx context.Context, req prom.SelectRequest, maxRows int64, count *int64, rows []labels.Labels) ([]labels.Labels, error) {
	if maxRows <= 0 {
		return nil, errMissingCardinalityBudget
	}
	plan, err := planSelect(ctx, req, nil)
	if err != nil {
		return nil, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.tenants == nil {
		return nil, os.ErrClosed
	}
	blocks, lease, err := r.tenants[plan.tenant].acquire()
	if err != nil {
		return nil, err
	}
	defer lease.release()
	for _, block := range blocks {
		if !block.Overlaps(plan.window.start, plan.window.end) {
			continue
		}
		err := block.Visit(ctx, plan.matchers, false, func(key labels.Labels, _ []chunks.Meta, _ tombstones.Intervals) error {
			if err := chargeQueryLimit(count, 1, maxRows, prom.FetchedSeriesLimit); err != nil {
				return err
			}
			rows = append(rows, key)
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return rows, ctx.Err()
}

func sortedCardinalityLabels(ctx context.Context, rows []labels.Labels) ([]labels.Labels, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	slices.SortFunc(rows, labels.Compare)
	rows = slices.CompactFunc(rows, labels.Equal)
	return rows, ctx.Err()
}
