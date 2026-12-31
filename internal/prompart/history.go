package prompart

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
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
	fileBucket bool
	blocks     []*mimirblocks.Block
	live       *historySync
	cutoverMS  int64
	hasCutover bool
	version    [sha256.Size]byte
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
	mount.fileBucket = s.S3Bucket == nil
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
		mount.version = mimirblocks.BlocksVersion(mount.blocks)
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

// Ready reports whether every live tenant has published its first generation.
func (r *HistoryReader) Ready() error {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	for _, tenant := range slices.Sorted(maps.Keys(r.tenants)) {
		if live := r.tenants[tenant].live; live != nil {
			if err := live.ready(); err != nil {
				return fmt.Errorf("history tenant %q: %w", tenant, err)
			}
		}
	}
	return nil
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
	accounting := queryAccounting{
		limits: limits, maxChunkBytes: maxChunkBytes,
		memory: selectmem.From(ctx), memoryContext: ctx,
	}
	err := r.visitLimitedSelectBlocks(ctx, req, limits, func(plan selectPlan, blocks []*mimirblocks.Block) error {
		defer accounting.releaseMemory()
		return visitHistoryBlockSets(ctx, blocks, plan, &accounting, func(sets []storage.SeriesSet) error {
			var err error
			rows, err = collectSelectRows(ctx, sets, req, packFloats, selectReadWindows(req))
			return err
		})
	})
	return rows, accounting.chunkBytes, err
}

func (r *HistoryReader) visitSelect(ctx context.Context, req prom.SelectRequest, accounting *queryAccounting, visit func([]storage.SeriesSet) error) error {
	return r.visitSelectBlocks(ctx, req, func(plan selectPlan, blocks []*mimirblocks.Block) error {
		return visitHistoryBlockSets(ctx, blocks, plan, accounting, visit)
	})
}

func visitHistoryBlockSets(ctx context.Context, blocks []*mimirblocks.Block, plan selectPlan, accounting *queryAccounting, visit func([]storage.SeriesSet) error) error {
	if plan.labelsOnly {
		accounting.limits.MaxSamples = 0
	}
	var sets []storage.SeriesSet
	lease := selectmem.From(ctx)
	err := mimirblocks.VisitOpenBlocks(ctx, blocks, plan.window.start, plan.window.end, func(open *mimirblocks.Block) error {
		rows, err := selectHistoryBlock(ctx, open, plan, accounting)
		if err != nil {
			return err
		}
		if err := selectmem.Grow(ctx, lease, &sets, 1); err != nil {
			return err
		}
		if err := lease.Charge(ctx, int64(unsafe.Sizeof(importedSeriesSet{}))); err != nil {
			return err
		}
		sets = append(sets, &importedSeriesSet{remaining: rows})
		return nil
	})
	if err != nil {
		return err
	}
	return visit(sets)
}

func (r *HistoryReader) visitSelectBlocks(ctx context.Context, req prom.SelectRequest, visit func(selectPlan, []*mimirblocks.Block) error) error {
	plan, err := planSelect(ctx, req, nil)
	if err != nil {
		return err
	}
	if view, ok := ctx.Value(historyCacheKey{}).(historyCacheView); ok && view.reader == r && view.tenant == plan.tenant {
		return visit(plan, view.blocks)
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
	lease := selectmem.From(ctx)
	accounting := queryAccounting{
		limits: limits, maxChunkBytes: maxChunkBytes,
		memory: lease, memoryContext: ctx,
	}
	rows := newSelectChunkRows()
	err := r.visitLimitedSelectBlocks(ctx, req, limits, func(plan selectPlan, blocks []*mimirblocks.Block) error {
		defer accounting.releaseMemory()
		return mimirblocks.VisitOpenBlocks(ctx, blocks, plan.window.start, plan.window.end, func(open *mimirblocks.Block) error {
			return visitHistoryChunks(ctx, open, plan, &accounting, true, func(key labels.Labels, chunks []prompb.Chunk) error {
				return rows.append(ctx, key, chunks, lease)
			})
		})
	})
	if err != nil {
		return nil, 0, err
	}
	return rows.sorted(), accounting.chunkBytes, ctx.Err()
}

func visitHistoryChunks(ctx context.Context, block *mimirblocks.Block, plan selectPlan, accounting *queryAccounting, retain bool, visit func(labels.Labels, []prompb.Chunk) error) error {
	var it chunkenc.Iterator
	lease := selectmem.From(ctx)
	var borrowed int64
	reserve := historyChunkReservation(ctx, lease, &borrowed)
	defer func() { lease.Release(borrowed) }()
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
		if retain {
			if err := reserveHistoryLabels(ctx, lease, key); err != nil {
				return err
			}
		}
		if err := accounting.addSourceRun(key, count); err != nil {
			return err
		}
		var out []prompb.Chunk
		var ownedBytes int64
		if visit != nil {
			n := count * int64(unsafe.Sizeof(prompb.Chunk{}))
			if !retain {
				n += int64(key.ByteSize()) + 64
				defer func() { lease.Release(ownedBytes) }()
			}
			if err := lease.Charge(ctx, n); err != nil {
				return err
			}
			ownedBytes = n
			out = make([]prompb.Chunk, 0, count)
		}
		for _, meta := range metas {
			if !plan.window.includes(meta, deleted) {
				continue
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			chunk, err := block.ChunkWithReservation(ctx, meta.Ref, reserve)
			if err != nil {
				return err
			}
			meta.Chunk = chunk
			if err := accountSelectChunk(meta, plan.window, accounting, &it); err != nil {
				return err
			}
			if visit != nil {
				n := int64(len(chunk.Bytes()))
				if err := lease.Charge(ctx, n); err != nil {
					return err
				}
				ownedBytes += n
				out = append(out, ownedSelectChunk(meta))
			}
			// The output owns a copy of the payload.
			if borrowed != 0 {
				it, meta.Chunk, chunk = nil, nil, nil
				lease.Release(borrowed)
				borrowed = 0
			}
		}
		if visit != nil {
			return visit(key, out)
		}
		return nil
	})
}

func selectHistoryBlock(ctx context.Context, block *mimirblocks.Block, plan selectPlan, accounting *queryAccounting) ([]storage.Series, error) {
	var rows []storage.Series
	lease := selectmem.From(ctx)
	err := visitHistoryBlockRows(ctx, block, plan, accounting, true, func(key labels.Labels, points []sample, chunks []sourceChunk) error {
		if err := selectmem.Grow(ctx, lease, &rows, 1); err != nil {
			return err
		}
		if plan.labelsOnly {
			if err := lease.Charge(ctx, int64(unsafe.Sizeof(storage.SeriesEntry{}))); err != nil {
				return err
			}
			rows = append(rows, &storage.SeriesEntry{Lset: key})
		} else {
			n := int64(unsafe.Sizeof(historicalSeries{})) + int64(len(points))*int64(unsafe.Sizeof(sample{})) +
				2*int64(max(0, len(chunks)-1))*int64(unsafe.Sizeof(blockBounds{}))
			if err := lease.Charge(ctx, n); err != nil {
				return err
			}
			rows = append(rows, newHistoricalSeries(key, points, chunks))
		}
		return nil
	})
	return rows, err
}

// visitHistoryBlockRows borrows the decoded samples and chunk bounds until
// the callback returns. It uses the same decoder for batch and streaming reads.
func visitHistoryBlockRows(ctx context.Context, block *mimirblocks.Block, plan selectPlan, accounting *queryAccounting, retain bool, visit func(labels.Labels, []sample, []sourceChunk) error) error {
	decoder := sampleDecoder{memory: selectmem.From(ctx), borrowHistograms: !retain}
	defer decoder.releaseMemory()
	return visitHistoryRuns(ctx, block, plan, accounting, retain, func(key labels.Labels, run sourceRun) error {
		if plan.labelsOnly {
			return visit(key, nil, nil)
		}
		points, err := decoder.decode(ctx, run)
		if err != nil {
			return err
		}
		points = plan.window.samples(points)
		if err := accounting.addSamples(int64(len(points))); err != nil {
			return err
		}
		return visit(key, points, run.chunks)
	})
}

// visitHistoryRuns passes borrowed chunk bytes to visit while the block is open.
func visitHistoryRuns(ctx context.Context, block *mimirblocks.Block, plan selectPlan, accounting *queryAccounting, retain bool,
	visit func(labels.Labels, sourceRun) error,
) error {
	var run sourceRun
	lease := selectmem.From(ctx)
	var borrowed int64
	reserve := historyChunkReservation(ctx, lease, &borrowed)
	defer func() {
		lease.Release(borrowed + int64(cap(run.chunks))*int64(unsafe.Sizeof(sourceChunk{})))
	}()
	return block.Visit(ctx, plan.matchers, true, func(key labels.Labels, metas []chunks.Meta, deleted tombstones.Intervals) error {
		count := historyChunkCount(plan.window, metas, deleted)
		if count == 0 {
			return nil
		}
		if retain {
			if err := reserveHistoryLabels(ctx, lease, key); err != nil {
				return err
			}
		}
		if err := accounting.addSourceRun(key, count); err != nil {
			return err
		}
		if plan.labelsOnly {
			return visit(key, sourceRun{})
		}
		clear(run.chunks)
		run.chunks = run.chunks[:0]
		run.deleted = deleted
		lease.Release(borrowed)
		borrowed = 0
		if err := selectmem.Grow(ctx, lease, &run.chunks, int(count)); err != nil {
			return err
		}
		for _, meta := range metas {
			if !plan.window.includes(meta, deleted) {
				continue
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			chunk, err := block.ChunkWithReservation(ctx, meta.Ref, reserve)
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
		return visit(key, run)
	})
}

// Row labels have just been decoded by the index. Account for their backing
// and the query limit's possible label key and map entry before retaining them.
func reserveHistoryLabels(ctx context.Context, lease *selectmem.Lease, key labels.Labels) error {
	if lease == nil {
		return nil
	}
	return lease.Charge(ctx, 2*int64(key.ByteSize())+64)
}

func historyChunkReservation(ctx context.Context, lease *selectmem.Lease, held *int64) func(int64) error {
	if lease == nil {
		return nil
	}
	return func(n int64) error {
		if err := lease.Charge(ctx, n); err != nil {
			return err
		}
		*held += n
		return nil
	}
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
			var rejection *prom.QueryLimitError
			if !errors.As(err, &rejection) {
				return err
			}
			var ids []string
			for _, candidate := range blocks {
				if candidate.Overlaps(plan.window.start, plan.window.end) {
					ids = append(ids, candidate.ID())
				}
			}
			return labelConsistencyLimit(rejection, ids)
		}
	}
	return ctx.Err()
}
