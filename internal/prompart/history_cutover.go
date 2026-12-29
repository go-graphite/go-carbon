package prompart

import (
	"context"
	"maps"
	"slices"

	"github.com/go-graphite/go-carbon/internal/prom"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

// CutoverReader reads a mounted tenant's history and native inventory through
// a single timestamp boundary. The listener retains ownership of both readers.
type CutoverReader struct {
	history   *HistoryReader
	native    *Reader
	cutoverMS int64
}

// CutoverReader selects the combined reader only for an explicitly configured tenant.
func (r *HistoryReader) CutoverReader(tenant string, native *Reader) (CutoverReader, bool) {
	if r == nil || native == nil {
		return CutoverReader{}, false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	mount := r.tenants[tenant]
	return CutoverReader{history: r, native: native, cutoverMS: mount.cutoverMS}, mount.hasCutover
}

// SelectSourceChunks delegates single-source requests. A mixed request
// needs the ordinary merged samples from both sources.
func (r CutoverReader) SelectSourceChunks(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits, maxChunkBytes int64) ([]publicprom.SelectChunkSeries, int64, error) {
	if req.End < r.cutoverMS {
		return r.history.SelectSourceChunks(ctx, req, limits, maxChunkBytes)
	}
	if req.Start >= r.cutoverMS {
		return r.native.SelectSourceChunks(ctx, req, limits, maxChunkBytes)
	}
	return nil, 0, nil
}

// SelectEncodedHistory applies only to reads wholly on the history side.
func (r CutoverReader) SelectEncodedHistory(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits, maxChunkBytes int64) ([]prom.SelectSeries, int64, bool, error) {
	if req.End >= r.cutoverMS {
		return nil, 0, false, nil
	}
	return r.history.SelectEncodedHistory(ctx, req, limits, maxChunkBytes)
}

func (r CutoverReader) SelectWithLimits(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits) ([]prom.SelectSeries, error) {
	rows, _, err := r.selectWithLimits(ctx, req, limits, false, 0)
	return rows, err
}

func (r CutoverReader) SelectPackedWithLimits(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits) ([]prom.SelectSeries, error) {
	rows, _, err := r.selectWithLimits(ctx, req, limits, true, 0)
	return rows, err
}

func (r CutoverReader) SelectWithChunkBytes(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits, cap int64) ([]prom.SelectSeries, int64, error) {
	return r.selectWithLimits(ctx, req, limits, false, cap)
}

func (r CutoverReader) selectWithLimits(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits, pack bool, maxChunkBytes int64) ([]prom.SelectSeries, int64, error) {
	if req.End < r.cutoverMS {
		return r.history.selectWithLimits(ctx, req, limits, pack, maxChunkBytes)
	}
	if req.Start >= r.cutoverMS {
		return r.native.selectWithLimits(ctx, req, limits, pack, maxChunkBytes)
	}

	// The engine already included lookback/range in these fetch bounds.
	// Keep the original evaluation grid for clipping after the two reads.
	old, recent := req, req
	old.End, recent.Start = r.cutoverMS-1, r.cutoverMS
	old.Mode, recent.Mode = 0, 0
	accounting := queryAccounting{limits: limits, maxChunkBytes: maxChunkBytes}
	var rows []prom.SelectSeries
	err := r.history.visitSelect(ctx, old, &accounting, func(history []storage.SeriesSet) error {
		return r.native.visitSelect(ctx, recent, &accounting, func(native []storage.SeriesSet, _ selectPlan, _ *publicprom.ReadWindows) error {
			var err error
			rows, err = collectSelectRows(ctx, append(history, native...), req, pack, selectReadWindows(req))
			return err
		})
	})
	return rows, accounting.chunkBytes, err
}

func (r CutoverReader) DiscoverLabels(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits) ([]string, error) {
	if req.End < r.cutoverMS {
		return r.history.DiscoverLabels(ctx, req, limits)
	}
	if req.Start >= r.cutoverMS {
		return r.native.DiscoverLabels(ctx, req, limits)
	}
	old, recent := req, req
	old.End, recent.Start = r.cutoverMS-1, r.cutoverMS
	values := make(map[string]struct{})
	var count int64
	if err := r.history.discoverLabels(ctx, old, limits, &count, values); err != nil {
		return nil, err
	}
	if err := r.native.discoverLabels(ctx, recent, limits, &count, values); err != nil {
		return nil, err
	}
	return slices.Sorted(maps.Keys(values)), ctx.Err()
}

func (r CutoverReader) CardinalityLabels(ctx context.Context, req prom.SelectRequest, maxRows int64) ([]labels.Labels, error) {
	if req.End < r.cutoverMS {
		return r.history.CardinalityLabels(ctx, req, maxRows)
	}
	if req.Start >= r.cutoverMS {
		return r.native.CardinalityLabels(ctx, req, maxRows)
	}
	old, recent := req, req
	old.End, recent.Start = r.cutoverMS-1, r.cutoverMS
	var count int64
	rows, err := r.history.appendCardinalityLabels(ctx, old, maxRows, &count, nil)
	if err != nil {
		return nil, err
	}
	rows, err = r.native.appendCardinalityLabels(ctx, recent, maxRows, &count, rows)
	if err != nil {
		return nil, err
	}
	return sortedCardinalityLabels(ctx, rows)
}
