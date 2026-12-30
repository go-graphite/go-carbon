package prompart

import (
	"context"
	"errors"
	"iter"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/mimirblocks"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/util/annotations"
)

// SupportsGroupedRange reports whether the tenant's history is file-backed.
// Lazy object-store readers may need to evict a block before opening another.
func (r *HistoryReader) SupportsGroupedRange(tenant string, limits promwire.QueryLimits) bool {
	if limits.MaxFetchedSeries != 0 || limits.MaxSamples != 0 {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.tenants[tenant].fileBucket
}

// SelectGroupedRangeInProcess evaluates an offered counter sum across mounted
// file blocks. A decline uses the ordinary read from the same snapshot.
func (r *HistoryReader) SelectGroupedRangeInProcess(ctx context.Context, req prom.SelectRequest, limits promwire.QueryLimits, acceptEncoded bool) ([]prom.SelectSeries, *prom.RangeResult, bool, error) {
	raw := req
	raw.Mode = 0
	raw.RangeRateInfo = false
	var rows []prom.SelectSeries
	var result *prom.RangeResult
	var encoded bool
	err := r.visitLimitedSelectBlocks(ctx, raw, limits, func(plan selectPlan, blocks []*mimirblocks.Block) error {
		matching := 0
		for _, block := range blocks {
			if block.Overlaps(plan.window.start, plan.window.end) {
				matching++
			}
		}
		_, hasDeadline := ctx.Deadline()
		if matching > 1 && hasDeadline {
			rows, result, _ = prom.EvaluateSelectGroupedCounterRowsInProcess(ctx, req, func(yield func(prom.SelectSeries, error) bool) {
				if err := streamHistoryRows(ctx, blocks, plan, limits, yield); err != nil && !errors.Is(err, errStopSelectRows) {
					yield(prom.SelectSeries{}, err)
				}
			})
			if err := ctx.Err(); err != nil {
				return err
			}
			if result != nil {
				return nil
			}
		}
		// In particular, re-run an error in block order. The stream may
		// have encountered a different corrupt chunk or fetch limit first.
		if acceptEncoded && !raw.LabelsOnly {
			var err error
			rows, encoded, err = selectEncodedHistoryBlocks(ctx, blocks, plan, &queryAccounting{limits: limits}, raw.KeepSourceSeries)
			if encoded || err != nil {
				return err
			}
		}
		return visitHistoryBlockSets(ctx, blocks, plan, &queryAccounting{limits: limits}, func(sets []storage.SeriesSet) error {
			var err error
			rows, err = collectSelectRows(ctx, sets, raw, false, nil)
			return err
		})
	})
	return rows, result, encoded, err
}

func streamHistoryRows(ctx context.Context, blocks []*mimirblocks.Block, plan selectPlan, limits promwire.QueryLimits, yield func(prom.SelectSeries, error) bool) error {
	accounting := queryAccounting{limits: limits}
	var sets []storage.SeriesSet
	var stops []func()
	defer func() {
		for _, stop := range stops {
			stop()
		}
	}()
	for _, block := range blocks {
		if !block.Overlaps(plan.window.start, plan.window.end) {
			continue
		}
		next, stop := iter.Pull2(func(yield func(storage.Series, error) bool) {
			var row historicalSeries
			err := visitHistoryBlockRows(ctx, block, plan, &accounting, func(key labels.Labels, points []sample, chunks []sourceChunk) error {
				row.reset(key, points, chunks)
				if !yield(&row, nil) {
					return errStopSelectRows
				}
				return nil
			})
			if err != nil && !errors.Is(err, errStopSelectRows) {
				yield(nil, err)
			}
		})
		sets = append(sets, &historyRangeSet{pull: next})
		stops = append(stops, stop)
	}
	return visitImportedSeries(ctx, sets, false, func(key labels.Labels, points []sample, _ bool) error {
		if !yield(prom.SelectSeries{Labels: key, Samples: points}, nil) {
			return errStopSelectRows
		}
		return nil
	})
}

// The merge consumes At before advancing this set. Its row and sample
// scratch can be reused as soon as Next resumes the block visitor.
type historyRangeSet struct {
	pull    func() (storage.Series, error, bool)
	current storage.Series
	err     error
}

func (s *historyRangeSet) Next() bool {
	var ok bool
	s.current, s.err, ok = s.pull()
	return ok && s.err == nil
}

func (s *historyRangeSet) At() storage.Series              { return s.current }
func (s *historyRangeSet) Err() error                      { return s.err }
func (*historyRangeSet) Warnings() annotations.Annotations { return nil }
