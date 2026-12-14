package prompart

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/mimirblocks"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

// HistoryReader reads pinned or periodically refreshed snapshots for mounted tenants.
type HistoryReader struct {
	mu      sync.RWMutex
	tenants map[string]historyMount
}

type historyMount struct {
	blocks     []*mimirblocks.Block
	live       *historySync
	cutoverMS  int64
	hasCutover bool
}

func OpenHistoryReader(ctx context.Context, dirs map[string]string) (*HistoryReader, error) {
	sources := make(map[string]HistorySource, len(dirs))
	for tenant, dir := range dirs {
		sources[tenant] = HistorySource{FileBucket: dir}
	}
	return OpenHistorySources(ctx, sources)
}

// HistorySource configures one tenant mount. Zero Sync preserves a startup snapshot.
type HistorySource struct {
	FileBucket            string
	S3Bucket              *mimirblocks.S3Config
	CutoverMS             *int64
	StartupTimeout        time.Duration
	IndexLookupCacheBytes int64
	Sync                  mimirblocks.SyncConfig
}

func (s HistorySource) open(ctx context.Context, tenant string) (mount historyMount, err error) {
	if err := mimirblocks.ValidateLookupCacheBytes(s.IndexLookupCacheBytes); err != nil {
		return mount, err
	}
	if s.StartupTimeout < 0 {
		return mount, errors.New("history startup timeout must be nonnegative")
	}
	if err := s.Sync.Validate(); err != nil {
		return mount, err
	}
	if s.CutoverMS != nil {
		mount.cutoverMS, mount.hasCutover = *s.CutoverMS, true
	}
	if s.Sync.SyncInterval > 0 {
		mount.live, err = s.openLive(ctx, tenant)
		return mount, err
	}
	if s.StartupTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, s.StartupTimeout)
		defer cancel()
	}
	if s.S3Bucket != nil {
		mount.blocks, err = mimirblocks.OpenS3Blocks(ctx, *s.S3Bucket)
	} else {
		mount.blocks, err = mimirblocks.OpenBlocks(ctx, s.FileBucket)
	}
	if err == nil {
		mimirblocks.CacheIndexLookups(mount.blocks, s.IndexLookupCacheBytes)
	}
	return mount, err
}

func OpenHistorySources(ctx context.Context, sources map[string]HistorySource) (*HistoryReader, error) {
	r := &HistoryReader{tenants: make(map[string]historyMount, len(sources))}
	for _, tenant := range slices.Sorted(maps.Keys(sources)) {
		mount, err := sources[tenant].open(ctx, tenant)
		if err != nil {
			return nil, errors.Join(fmt.Errorf("tenant %q: %w", tenant, err), r.Close())
		}
		r.tenants[tenant] = mount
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
	for _, mount := range r.tenants {
		if mount.live != nil {
			err = errors.Join(err, mount.live.close())
		}
		err = errors.Join(err, closeHistoryBlocks(mount.blocks))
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
	var rows []prom.SelectSeries
	accounting := queryAccounting{limits: limits, maxChunkBytes: maxChunkBytes}
	err := r.visitSelect(ctx, req, &accounting, func(sets []storage.SeriesSet) error {
		var err error
		rows, err = collectSelectRows(ctx, sets, req, packFloats, selectReadWindows(req))
		return err
	})
	return rows, accounting.chunkBytes, err
}

func (r *HistoryReader) visitSelect(ctx context.Context, req prom.SelectRequest, accounting *queryAccounting, visit func([]storage.SeriesSet) error) error {
	var sets []storage.SeriesSet
	return r.visitSelectBlocks(ctx, req, func(plan selectPlan, blocks []*mimirblocks.Block) error {
		if plan.labelsOnly {
			accounting.limits.MaxFetchedChunks = 0
			accounting.limits.MaxSamples = 0
		}
		for _, block := range blocks {
			if !block.Overlaps(plan.window.start, plan.window.end) {
				continue
			}
			rows, err := selectHistoryBlock(ctx, block, plan, accounting)
			if err != nil {
				return err
			}
			sets = append(sets, &importedSeriesSet{remaining: rows})
		}
		return visit(sets)
	})
}

func (r *HistoryReader) visitSelectBlocks(ctx context.Context, req prom.SelectRequest, visit func(selectPlan, []*mimirblocks.Block) error) error {
	plan, err := planSelect(ctx, req, nil)
	if err != nil {
		return err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.tenants == nil {
		return os.ErrClosed
	}
	blocks, lease, err := r.tenants[plan.tenant].acquire()
	if err != nil {
		return err
	}
	defer lease.release()
	return visit(plan, blocks)
}

// ErrSelectSourceChunksDeclined signals that the ordinary sample path must
// apply tombstones to this request.
var ErrSelectSourceChunksDeclined = errors.New("source chunks require tombstone filtering")

// SelectSourceChunks returns the original chunks intersecting a raw Select.
// It copies payloads before releasing the mounted snapshot.
func (r *HistoryReader) SelectSourceChunks(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits, maxChunkBytes int64) ([]publicprom.SelectChunkSeries, int64, error) {
	accounting := queryAccounting{limits: limits, maxChunkBytes: maxChunkBytes}
	rows := make([]publicprom.SelectChunkSeries, 0)
	ordinals := make(map[string]int)
	var keyBytes []byte
	err := r.visitSelectBlocks(ctx, req, func(plan selectPlan, blocks []*mimirblocks.Block) error {
		for _, block := range blocks {
			if !block.Overlaps(plan.window.start, plan.window.end) {
				continue
			}
			err := visitHistoryChunks(ctx, block, plan, &accounting, func(key labels.Labels, selected []prompb.Chunk) {
				keyBytes = key.Bytes(keyBytes)
				if ordinal, exists := ordinals[string(keyBytes)]; exists {
					rows[ordinal].Chunks = append(rows[ordinal].Chunks, selected...)
				} else {
					ordinals[string(keyBytes)] = len(rows)
					rows = append(rows, publicprom.SelectChunkSeries{Labels: key, Chunks: selected})
				}
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	slices.SortFunc(rows, func(a, b publicprom.SelectChunkSeries) int {
		return labels.Compare(a.Labels, b.Labels)
	})
	for i := range rows {
		if err := ctx.Err(); err != nil {
			return nil, 0, err
		}
		slices.SortStableFunc(rows[i].Chunks, func(a, b prompb.Chunk) int {
			if order := cmp.Compare(a.MinTimeMs, b.MinTimeMs); order != 0 {
				return order
			}
			return cmp.Compare(a.MaxTimeMs, b.MaxTimeMs)
		})
	}
	return rows, accounting.chunkBytes, ctx.Err()
}

func visitHistoryChunks(ctx context.Context, block *mimirblocks.Block, plan selectPlan, accounting *queryAccounting, visit func(labels.Labels, []prompb.Chunk)) error {
	var it chunkenc.Iterator
	return block.Visit(ctx, plan.matchers, true, func(key labels.Labels, metas []chunks.Meta, deleted tombstones.Intervals) error {
		var count int64
		for _, meta := range metas {
			if !plan.window.includes(meta, deleted) {
				continue
			}
			for _, interval := range deleted {
				if interval.Mint <= meta.MaxTime && interval.Maxt >= meta.MinTime {
					return ErrSelectSourceChunksDeclined
				}
			}
			count++
		}
		if count == 0 {
			return nil
		}
		if err := accounting.addSourceRun(key, count); err != nil {
			return err
		}
		out := make([]prompb.Chunk, 0, count)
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
			if accounting.maxChunkBytes > 0 {
				meta.Chunk = chunk
				if err := accounting.addChunkBytes(meta); err != nil {
					return err
				}
			}
			if accounting.limits.MaxSamples > 0 {
				it = chunk.Iterator(it)
				for typ := it.Seek(plan.window.start); typ != chunkenc.ValNone && it.AtT() <= plan.window.end; typ = it.Next() {
					if err := accounting.addSamples(1); err != nil {
						return err
					}
				}
				if err := it.Err(); err != nil {
					return err
				}
			}
			out = append(out, prompb.Chunk{
				MinTimeMs: meta.MinTime, MaxTimeMs: meta.MaxTime,
				Type: prompb.Chunk_Encoding(chunk.Encoding()), Data: bytes.Clone(chunk.Bytes()),
			})
		}
		visit(key, out)
		return nil
	})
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
	values := make(map[string]struct{})
	var count int64
	if err := r.discoverLabels(ctx, req, limits, &count, values); err != nil {
		return nil, err
	}
	return slices.Sorted(maps.Keys(values)), ctx.Err()
}

func (r *HistoryReader) discoverLabels(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits, count *int64, values map[string]struct{}) error {
	plan, err := planSelect(ctx, req, nil)
	if err != nil {
		return err
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	if r.tenants == nil {
		return os.ErrClosed
	}
	blocks, lease, err := r.tenants[plan.tenant].acquire()
	if err != nil {
		return err
	}
	defer lease.release()
	for _, block := range blocks {
		if !block.Overlaps(plan.window.start, plan.window.end) {
			continue
		}
		if len(plan.matchers) == 0 {
			found, err := block.Labels(ctx, req.Label)
			if err != nil {
				return err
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
			if err := chargeQueryLimit(count, 1, limits.MaxFetchedSeries, prom.FetchedSeriesLimit); err != nil {
				return err
			}
			key.Range(func(l labels.Label) { values[l.Name] = struct{}{} })
			return nil
		})
		if err != nil {
			return err
		}
	}
	return ctx.Err()
}
