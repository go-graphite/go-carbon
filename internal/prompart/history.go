package prompart

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/mimirblocks"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

// HistoryReader pins a bucket snapshot for each explicitly mounted tenant.
type HistoryReader struct {
	mu      sync.RWMutex
	tenants map[string][]*mimirblocks.Block
}

func OpenHistoryReader(ctx context.Context, dirs map[string]string) (*HistoryReader, error) {
	sources := make(map[string]HistorySource, len(dirs))
	for tenant, dir := range dirs {
		sources[tenant] = HistorySource{FileBucket: dir}
	}
	return OpenHistorySources(ctx, sources)
}

// HistorySource opens one startup snapshot for a mounted tenant.
type HistorySource struct {
	FileBucket string
	S3Bucket   *mimirblocks.S3Config
}

func (s HistorySource) open(ctx context.Context) ([]*mimirblocks.Block, error) {
	if s.S3Bucket != nil {
		return mimirblocks.OpenS3Blocks(ctx, *s.S3Bucket)
	}
	return mimirblocks.OpenBlocks(ctx, s.FileBucket)
}

func OpenHistorySources(ctx context.Context, sources map[string]HistorySource) (*HistoryReader, error) {
	r := &HistoryReader{tenants: make(map[string][]*mimirblocks.Block, len(sources))}
	for _, tenant := range slices.Sorted(maps.Keys(sources)) {
		blocks, err := sources[tenant].open(ctx)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("tenant %q: %w", tenant, err), r.Close())
		}
		r.tenants[tenant] = blocks
	}
	return r, nil
}

func (r *HistoryReader) HasTenant(tenant string) bool {
	if r == nil {
		return false
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	_, ok := r.tenants[tenant]
	return ok
}

func (r *HistoryReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	var err error
	for _, blocks := range r.tenants {
		for _, block := range blocks {
			err = errors.Join(err, block.Close())
		}
	}
	r.tenants = nil
	return err
}

func (r *HistoryReader) SelectWithLimits(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits) ([]prom.SelectSeries, error) {
	rows, _, err := r.selectWithLimits(ctx, req, limits, false, 0)
	return rows, err
}

func (r *HistoryReader) SelectPackedWithLimits(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits) ([]prom.SelectSeries, error) {
	rows, _, err := r.selectWithLimits(ctx, req, limits, true, 0)
	return rows, err
}

// SelectWithChunkBytes caps and reports the original chunk bytes for one select.
func (r *HistoryReader) SelectWithChunkBytes(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits, cap int64) ([]prom.SelectSeries, int64, error) {
	return r.selectWithLimits(ctx, req, limits, false, cap)
}

func (r *HistoryReader) selectWithLimits(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits, packFloats bool, maxChunkBytes int64) ([]prom.SelectSeries, int64, error) {
	plan, err := planSelect(ctx, req)
	if err != nil {
		return nil, 0, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.tenants == nil {
		return nil, 0, os.ErrClosed
	}
	accounting := queryAccounting{limits: limits, maxChunkBytes: maxChunkBytes}
	if plan.labelsOnly {
		accounting.limits.MaxFetchedChunks = 0
		accounting.limits.MaxSamples = 0
	}
	var sets []storage.SeriesSet
	for _, block := range r.tenants[plan.tenant] {
		if !block.Overlaps(plan.window.start, plan.window.end) {
			continue
		}
		rows, err := selectHistoryBlock(ctx, block, plan, &accounting)
		if err != nil {
			return nil, 0, err
		}
		sets = append(sets, &importedSeriesSet{remaining: rows})
	}
	// Apply the requested windows after full-fetch accounting and merging.
	rows, err := collectSelectRows(ctx, sets, plan.labelsOnly, packFloats, selectReadWindows(req))
	return rows, accounting.chunkBytes, err
}

func selectHistoryBlock(ctx context.Context, block *mimirblocks.Block, plan selectPlan, accounting *queryAccounting) ([]storage.Series, error) {
	var rows []storage.Series
	var decoder sampleDecoder
	var run sourceRun
	err := block.Visit(ctx, plan.matchers, true, func(key labels.Labels, metas []chunks.Meta, deleted tombstones.Intervals) error {
		var count int64
		for _, meta := range metas {
			if plan.window.includes(meta, deleted) {
				count++
			}
		}
		if count == 0 {
			return nil
		}
		if err := accounting.addSourceRun(key, count); err != nil {
			return err
		}
		if plan.labelsOnly {
			rows = append(rows, &storage.SeriesEntry{Lset: key})
			return nil
		}
		clear(run.chunks)
		run.chunks = run.chunks[:0]
		run.deleted = deleted
		for _, meta := range metas {
			if !plan.window.includes(meta, deleted) {
				continue
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			chunk, err := block.ChunkContext(ctx, meta.Ref)
			if err != nil {
				return err
			}
			meta.Chunk = chunk
			if accounting.maxChunkBytes > 0 {
				if err := accounting.addChunkBytes(meta); err != nil {
					return err
				}
			}
			run.chunks = append(run.chunks, sourceChunk{Meta: meta})
		}
		points, err := decoder.decode(ctx, run)
		if err != nil {
			return err
		}
		points = plan.window.samples(points)
		if err := accounting.addSamples(int64(len(points))); err != nil {
			return err
		}
		rows = append(rows, newHistoricalSeries(key, points, run.chunks))
		return nil
	})
	return rows, err
}

func (r *HistoryReader) DiscoverLabels(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits) ([]string, error) {
	plan, err := planSelect(ctx, req)
	if err != nil {
		return nil, err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.tenants == nil {
		return nil, os.ErrClosed
	}
	values := make(map[string]struct{})
	var count int64
	for _, block := range r.tenants[plan.tenant] {
		if !block.Overlaps(plan.window.start, plan.window.end) {
			continue
		}
		if len(plan.matchers) == 0 {
			found, err := block.Labels(ctx, req.Label)
			if err != nil {
				return nil, err
			}
			for _, value := range found {
				values[strings.Clone(value)] = struct{}{}
			}
			continue
		}
		err := block.Visit(ctx, plan.matchers, false, func(key labels.Labels, _ []chunks.Meta, _ tombstones.Intervals) error {
			if req.Label != "" {
				if key.Has(req.Label) {
					values[key.Get(req.Label)] = struct{}{}
				}
				return nil
			}
			if err := chargeQueryLimit(&count, 1, limits.MaxFetchedSeries, prom.FetchedSeriesLimit); err != nil {
				return err
			}
			key.Range(func(l labels.Label) { values[l.Name] = struct{}{} })
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	return slices.Sorted(maps.Keys(values)), ctx.Err()
}
