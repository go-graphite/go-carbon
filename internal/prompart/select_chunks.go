package prompart

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"slices"
	"unsafe"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

// SelectSourceChunks returns the whole native chunks that overlap a raw
// request. Pin the same snapshot used for an ordinary Select until the
// output owns all of its payloads.
func (r *Reader) SelectSourceChunks(ctx context.Context, req prom.SelectRequest, limits prom.QueryLimits, maxChunkBytes int64) ([]publicprom.SelectChunkSeries, int64, error) {
	if req.LabelsOnly || req.Mode != 0 || selectReadWindows(req) != nil {
		return nil, 0, nil
	}
	blocks, plan, err := r.pinSelect(ctx, req)
	if err != nil {
		return nil, 0, err
	}
	defer r.mu.RUnlock()
	if plan.catalogLease != nil {
		var cancel context.CancelFunc
		ctx, cancel = plan.catalogLease.readContext(ctx)
		defer cancel()
	}

	for _, block := range blocks {
		if plan.matchesBlock(block) && !block.native {
			return nil, 0, nil
		}
	}
	plan.sourceChunks = true
	accounting := queryAccounting{limits: limits, maxChunkBytes: maxChunkBytes}
	rows := newSelectChunkRows()
	var writable, head []sealedBlock
	if r.floatOwner {
		head = blocks[r.floatSealed:]
		blocks, writable = blocks[:r.floatArchived], blocks[r.floatArchived:]
	}
	if split, _ := archiveFragmentRanges(blocks, writable, plan); len(split) != 0 {
		var fixed, rebuild []sealedBlock
		for _, block := range blocks {
			if isArchiveFragment(block, split, plan.tenant) {
				rebuild = append(rebuild, block)
			} else {
				fixed = append(fixed, block)
			}
		}
		blocks, writable = fixed, append(rebuild, writable...)
	}
	if len(writable) != 0 && limits.MaxFetchedSeries > 0 {
		accounting.series = make(map[string]labels.Labels)
	}
	err = r.visitPinnedBlocks(ctx, req, blocks, head, plan, &accounting, func(sets []storage.SeriesSet, _ selectPlan, _ *publicprom.ReadWindows) error {
		for _, set := range sets {
			for set.Next() {
				if err := ctx.Err(); err != nil {
					return err
				}
				row := set.At().(*selectChunkRow)
				if err := rows.append(ctx, row.Labels(), row.chunks, nil); err != nil {
					return err
				}
			}
			if err := set.Err(); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	if err := r.selectOwnerSourceChunks(ctx, writable, plan, &accounting, &rows); err != nil {
		sealed := writable[:len(writable)-len(head)]
		var limit *prom.QueryLimitError
		if errors.As(err, &limit) && limit.Reason == prom.FetchedChunkBytesLimit &&
			r.ownerSourceExceeds(ctx, head, plan, limit) &&
			r.ownerSourceExceeds(ctx, sealed, plan, limit) {
			return nil, 0, &HeadQueryLimitError{QueryLimitError: limit, BothSources: true}
		}
		return nil, 0, markMatchingHeadLimit(err, plan, head)
	}
	return rows.sorted(), accounting.chunkBytes, ctx.Err()
}

// The scan only carries this row through to the chunk collector. It never
// asks a chunk row for a sample iterator.
type selectChunkRow struct {
	storage.SeriesEntry
	chunks []prompb.Chunk
}

func appendSelectChunkRow(rows []storage.Series, key labels.Labels, source []sourceChunk, window sourceWindow, accounting *queryAccounting) ([]storage.Series, error) {
	result, err := collectSelectChunks(source, window, accounting)
	if err != nil {
		return nil, err
	}
	row := &selectChunkRow{SeriesEntry: storage.SeriesEntry{Lset: key}, chunks: result}
	return append(rows, row), nil
}

func collectSelectChunks(source []sourceChunk, window sourceWindow, accounting *queryAccounting) ([]prompb.Chunk, error) {
	result := make([]prompb.Chunk, 0, len(source))
	var it chunkenc.Iterator
	for _, chunk := range source {
		if err := accountSelectChunk(chunk.Meta, window, accounting, &it); err != nil {
			return nil, err
		}
		result = append(result, ownedSelectChunk(chunk.Meta))
	}
	return result, nil
}

func accountSelectChunk(meta chunks.Meta, window sourceWindow, accounting *queryAccounting, it *chunkenc.Iterator) error {
	if accounting.maxChunkBytes > 0 {
		if err := accounting.addChunkBytes(meta); err != nil {
			return err
		}
	}
	if accounting.limits.MaxSamples == 0 {
		return nil
	}
	iterator := meta.Chunk.Iterator(*it)
	*it = iterator
	for typ := iterator.Seek(window.start); typ != chunkenc.ValNone && iterator.AtT() <= window.end; typ = iterator.Next() {
		if err := accounting.addSamples(1); err != nil {
			return err
		}
	}
	return iterator.Err()
}

func ownedSelectChunk(meta chunks.Meta) prompb.Chunk {
	return prompb.Chunk{
		MinTimeMs: meta.MinTime, MaxTimeMs: meta.MaxTime,
		Type: prompb.Chunk_Encoding(meta.Chunk.Encoding()), Data: bytes.Clone(meta.Chunk.Bytes()),
	}
}

type selectChunkRows struct {
	rows     []publicprom.SelectChunkSeries
	ordinals map[string]int
	key      []byte
}

func newSelectChunkRows() selectChunkRows {
	return selectChunkRows{
		rows:     make([]publicprom.SelectChunkSeries, 0),
		ordinals: make(map[string]int),
	}
}

func (r *selectChunkRows) append(ctx context.Context, key labels.Labels, selected []prompb.Chunk, lease *selectmem.Lease) error {
	r.key = key.Bytes(r.key)
	if ordinal, ok := r.ordinals[string(r.key)]; ok {
		dst := &r.rows[ordinal].Chunks
		if err := selectmem.Grow(ctx, lease, dst, len(selected)); err != nil {
			return err
		}
		*dst = append(*dst, selected...)
		lease.Release(int64(cap(selected)) * int64(unsafe.Sizeof(prompb.Chunk{})))
		return nil
	}
	if err := selectmem.Grow(ctx, lease, &r.rows, 1); err != nil {
		return err
	}
	if err := lease.Charge(ctx, int64(len(r.key))+64); err != nil {
		return err
	}
	r.ordinals[string(r.key)] = len(r.rows)
	r.rows = append(r.rows, publicprom.SelectChunkSeries{Labels: key, Chunks: selected})
	return nil
}

func (r *selectChunkRows) sorted() []publicprom.SelectChunkSeries {
	slices.SortFunc(r.rows, func(a, b publicprom.SelectChunkSeries) int {
		return labels.Compare(a.Labels, b.Labels)
	})
	for i := range r.rows {
		sortSelectChunks(r.rows[i].Chunks)
	}
	return r.rows
}

func sortSelectChunks(chunks []prompb.Chunk) {
	slices.SortStableFunc(chunks, func(a, b prompb.Chunk) int {
		return cmp.Or(cmp.Compare(a.MinTimeMs, b.MinTimeMs), cmp.Compare(a.MaxTimeMs, b.MaxTimeMs))
	})
}
