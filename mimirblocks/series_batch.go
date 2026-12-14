package mimirblocks

import (
	"context"
	"sync"

	"github.com/prometheus/prometheus/storage"
)

const (
	seriesBatchSize = 128
	minSeriesBatch  = 16
)

type seriesRefs interface {
	Next() bool
	At() storage.SeriesRef
}

// sparseSeriesBatch reads ahead in bounded windows of the block's postings.
// TSDB delivers the refs in offset order, which is also the visitation order.
type sparseSeriesBatch struct {
	ctx        context.Context
	block      *Block
	index      *sparseIndex
	postings   seriesRefs
	withChunks bool
	exhausted  bool
	refs       [seriesBatchSize]storage.SeriesRef
	count      int
	next       int
	pages      []seriesPage
	firstPage  int
}

type seriesPage struct {
	base int64
	data []byte
	err  error
}

func (b *sparseSeriesBatch) Next() bool {
	if b.next == b.count {
		if b.exhausted {
			return false
		}
		b.count, b.next = 0, 0
		clear(b.pages)
		b.pages = b.pages[:0]
		b.firstPage = 0
		for b.count < len(b.refs) {
			if !b.postings.Next() {
				b.exhausted = true
				break
			}
			b.refs[b.count] = b.postings.At()
			b.count++
		}
		if b.count == 0 {
			return false
		}
		if b.count >= minSeriesBatch && b.ctx.Err() == nil {
			b.prefetch()
		}
	}
	b.next++
	return true
}

func (b *sparseSeriesBatch) At() storage.SeriesRef {
	return b.refs[b.next-1]
}

func (b *sparseSeriesBatch) prefetch() {
	var offsets [seriesBatchSize]int64
	n := b.uncachedOffsets(&offsets)
	if n < minSeriesBatch {
		return
	}
	obj := b.index.object
	cache := obj.pages
	cache.mu.Lock()
	var last int64 = -1
	for i, off := range offsets[:n] {
		if i > 0 && off < offsets[i-1] {
			// Leave malformed, unordered postings to the ordinary reader.
			b.pages = b.pages[:0]
			break
		}
		base := off / pageBytes * pageBytes
		if base == last {
			continue
		}
		last = base
		key := pageKey{obj, base}
		if cache.pages[key] != nil || cache.inflight[key] != nil ||
			cache.disk != nil && cache.disk.contains(obj.diskID(base)) {
			continue
		}
		b.pages = append(b.pages, seriesPage{base: base})
	}
	cache.mu.Unlock()
	if len(b.pages) > 1 {
		b.fetch()
	} else {
		b.pages = b.pages[:0]
	}
}

// Read ahead only for decoded-cache misses. A hit can be evicted during the
// fetch, in which case the visitor uses the ordinary reader for that ref.
func (b *sparseSeriesBatch) uncachedOffsets(offsets *[seriesBatchSize]int64) int {
	var cache *lookupCache[seriesKey, cachedSeries]
	if b.block.lookups != nil {
		cache = &b.block.lookups.series
		cache.mu.Lock()
		defer cache.mu.Unlock()
	}
	n := 0
	for _, ref := range b.refs[:b.count] {
		if cache != nil && cache.entries[seriesKey{block: b.block, ref: ref, chunks: b.withChunks}] != nil {
			continue
		}
		if off, err := b.index.seriesOffset(ref); err == nil {
			offsets[n] = off
			n++
		}
	}
	return n
}

func (b *sparseSeriesBatch) fetch() {
	// Use the serial reader's page cache and in-flight requests. In each
	// run of adjacent requested pages, let fill coalesce consecutive
	// misses without fetching intervening pages the series do not need.
	var ends [seriesBatchSize]int
	groups, start := 0, 0
	for i, p := range b.pages {
		if i == 0 || p.base-b.pages[i-1].base != pageBytes || i-start == int(scanBytes/pageBytes) {
			groups++
			start = i
		}
		ends[groups-1] = i + 1
	}
	fetchGroup := func(group int) {
		start, end := 0, ends[group]
		if group > 0 {
			start = ends[group-1]
		}
		extent := b.pages[end-1].base + pageBytes
		for i := start; i < end && b.ctx.Err() == nil; i++ {
			p := &b.pages[i]
			p.data, p.err = b.index.object.readPage(b.ctx, p.base, extent)
		}
	}
	workers := min(groups, concurrentGets)
	if workers == 1 {
		fetchGroup(0)
		return
	}
	var wg sync.WaitGroup
	for i := range workers {
		wg.Go(func() {
			for j := i; j < groups && b.ctx.Err() == nil; j += workers {
				fetchGroup(j)
			}
		})
	}
	wg.Wait()
}

func (b *sparseSeriesBatch) record(off int64) ([]byte, error) {
	if err := b.ctx.Err(); err != nil {
		return nil, err
	}
	base := off / pageBytes * pageBytes
	for b.firstPage < len(b.pages) && b.pages[b.firstPage].base < base {
		b.pages[b.firstPage].data = nil
		b.firstPage++
	}
	if b.firstPage == len(b.pages) || b.pages[b.firstPage].base != base {
		return nil, nil
	}
	page := &b.pages[b.firstPage]
	if page.err != nil {
		return nil, page.err
	}
	return page.data[off-base:], nil
}
