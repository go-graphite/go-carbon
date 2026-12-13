package mimirblocks

import (
	"container/list"
	"context"
	"encoding/binary"
	"fmt"
	"sync"
	"unsafe"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
)

const (
	maxCachedRefs       = 4096
	lookupEntryOverhead = 256
)

// ValidateLookupCacheBytes checks the budget for a mount's in-memory index lookups.
func ValidateLookupCacheBytes(budget int64) error {
	if budget < 0 || budget > 1<<30 {
		return fmt.Errorf("history index-lookup-cache-bytes must be between 0 and 1 GiB")
	}
	return nil
}

// CacheIndexLookups shares a bounded cache across an immutable mount's blocks.
// Call it before any query uses the blocks. A zero budget leaves lookups unchanged.
func CacheIndexLookups(blocks []*Block, budget int64) {
	if budget <= 0 {
		return
	}
	cache := &indexLookups{
		postings: lookupCache[postingsKey, []storage.SeriesRef]{limit: budget / 4},
		series:   lookupCache[seriesKey, cachedSeries]{limit: budget - budget/4},
	}
	for _, block := range blocks {
		block.lookups = cache
	}
}

type indexLookups struct {
	postings lookupCache[postingsKey, []storage.SeriesRef]
	series   lookupCache[seriesKey, cachedSeries]
}

type postingsKey struct {
	block    *Block
	matchers string
}

type seriesKey struct {
	block  *Block
	ref    storage.SeriesRef
	chunks bool
}

type cachedSeries struct {
	labels labels.Labels
	metas  []chunks.Meta
}

type lookupEntry[K comparable, V any] struct {
	key   K
	value V
	cost  int64
}

type lookupCache[K comparable, V any] struct {
	mu          sync.Mutex
	lru         list.List
	entries     map[K]*list.Element
	used, limit int64
}

func (c *lookupCache[K, V]) get(key K) (value V, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry := c.entries[key]; entry != nil {
		c.lru.MoveToFront(entry)
		return entry.Value.(lookupEntry[K, V]).value, true
	}
	return value, false
}

func (c *lookupCache[K, V]) put(key K, value V, bytes int64) {
	cost := bytes + lookupEntryOverhead
	if cost > c.limit {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if entry := c.entries[key]; entry != nil {
		c.lru.MoveToFront(entry)
		return
	}
	for c.used > c.limit-cost {
		last := c.lru.Back()
		entry := last.Value.(lookupEntry[K, V])
		delete(c.entries, entry.key)
		c.lru.Remove(last)
		c.used -= entry.cost
	}
	if c.entries == nil {
		c.entries = make(map[K]*list.Element)
	}
	c.entries[key] = c.lru.PushFront(lookupEntry[K, V]{key: key, value: value, cost: cost})
	c.used += cost
}

func (b *Block) cachedMatching(ctx context.Context, matchers []*labels.Matcher) (index.Postings, error) {
	var encoded []byte
	for _, matcher := range matchers {
		encoded = binary.AppendUvarint(encoded, uint64(matcher.Type))
		encoded = binary.AppendUvarint(encoded, uint64(len(matcher.Name)))
		encoded = append(encoded, matcher.Name...)
		encoded = binary.AppendUvarint(encoded, uint64(len(matcher.Value)))
		encoded = append(encoded, matcher.Value...)
	}
	key := postingsKey{block: b, matchers: string(encoded)}
	if refs, ok := b.lookups.postings.get(key); ok {
		return index.NewListPostings(refs), ctx.Err()
	}
	postings, err := b.matching(ctx, matchers)
	if err != nil {
		return nil, err
	}
	var refs []storage.SeriesRef
	for len(refs) <= maxCachedRefs && postings.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		refs = append(refs, postings.At())
	}
	if len(refs) > maxCachedRefs {
		return index.Merge(ctx, index.NewListPostings(refs), postings), nil
	}
	if err := postings.Err(); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	b.lookups.postings.put(key, refs, int64(len(key.matchers))+int64(cap(refs))*int64(unsafe.Sizeof(storage.SeriesRef(0))))
	return index.NewListPostings(refs), nil
}

func (b *Block) cachedSeries(ctx context.Context, ref storage.SeriesRef, builder *labels.ScratchBuilder, metas *[]chunks.Meta) error {
	cache := &b.lookups.series
	key := seriesKey{block: b, ref: ref, chunks: metas != nil}
	if entry, ok := cache.get(key); ok {
		builder.Reset()
		builder.Assign(entry.labels)
		if metas != nil {
			*metas = append((*metas)[:0], entry.metas...)
		}
		return nil
	}
	if err := b.index.Series(ctx, ref, builder, metas); err != nil {
		return err
	}
	entry := cachedSeries{labels: builder.Labels()}
	cost := int64(entry.labels.ByteSize())
	if metas != nil {
		cost += int64(len(*metas)) * int64(unsafe.Sizeof(chunks.Meta{}))
	}
	if cost <= cache.limit-lookupEntryOverhead {
		if metas != nil {
			entry.metas = make([]chunks.Meta, len(*metas))
			copy(entry.metas, *metas)
		}
		cache.put(key, entry, cost)
	}
	return nil
}
