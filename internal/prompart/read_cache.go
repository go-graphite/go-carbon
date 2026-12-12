package prompart

import (
	"container/list"
	"context"
	"crypto/sha256"
	"sync"

	"github.com/go-graphite/go-carbon/internal/v2part"
)

// Charge list entries, map slots, and keys in addition to backing storage.
// A per-request cursor can keep a frame alive until it advances.
const cacheEntryOverhead = 320

type postingsKey struct {
	part     any // partQueryIndex or *sparsePart
	matchers [sha256.Size]byte
}

type postingsResult struct {
	ranges []rowRange
	view   *sealedPart
}

type blockKey struct {
	data  v2part.Digest
	frame uint64
}

type readCaches struct {
	postings byteCache[postingsKey, postingsResult]
	blocks   decodedFrameCache
}

type decodedFrameCache struct {
	byteCache[blockKey, []byte]
	loading map[blockKey]*frameLoad // guarded by the LRU mutex
}

type frameLoad struct {
	done chan struct{}
	raw  []byte
	err  error
}

// verified coalesces cacheable local misses. Only the loader reads the file;
// a waiter's context can end without invalidating the shared frame.
func (c *decodedFrameCache) verified(ctx context.Context, key blockKey, read func() ([]byte, error)) ([]byte, error) {
	c.mu.Lock()
	if raw, ok := c.getLocked(key); ok {
		c.mu.Unlock()
		return raw, nil
	}
	if pending := c.loading[key]; pending != nil {
		c.mu.Unlock()
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-pending.done:
			return pending.raw, pending.err
		}
	}
	pending := &frameLoad{done: make(chan struct{})}
	if c.loading == nil {
		c.loading = make(map[blockKey]*frameLoad)
	}
	c.loading[key] = pending
	c.mu.Unlock()

	pending.raw, pending.err = read()
	c.mu.Lock()
	if pending.err == nil {
		c.putLocked(key, pending.raw, int64(cap(pending.raw))+cacheEntryOverhead)
	}
	delete(c.loading, key)
	close(pending.done)
	c.mu.Unlock()
	return pending.raw, pending.err
}

type cacheEntry[K comparable, V any] struct {
	key   K
	value V
	bytes int64
}

type cacheStats struct {
	hits, misses uint64
	bytes        int64
}

// Entries own immutable storage. The cache's budget is set before any query.
type byteCache[K comparable, V any] struct {
	budget    int64
	mu        sync.Mutex
	lru       list.List
	entries   map[K]*list.Element
	highWater int
	stats     cacheStats
}

func (c *byteCache[K, V]) get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.getLocked(key)
}

func (c *byteCache[K, V]) getLocked(key K) (V, bool) {
	if e := c.entries[key]; e != nil {
		c.lru.MoveToFront(e)
		c.stats.hits++
		return e.Value.(*cacheEntry[K, V]).value, true
	}
	c.stats.misses++
	var zero V
	return zero, false
}

func (c *byteCache[K, V]) fits(bytes int64) bool {
	return bytes <= c.budget-cacheEntryOverhead
}

func (c *byteCache[K, V]) put(key K, value V, bytes int64) {
	if !c.fits(bytes) {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.putLocked(key, value, bytes+cacheEntryOverhead)
}

func (c *byteCache[K, V]) putLocked(key K, value V, bytes int64) {
	if e := c.entries[key]; e != nil {
		c.lru.MoveToFront(e)
		return
	}
	for c.stats.bytes > c.budget-bytes {
		oldest := c.lru.Back()
		entry := oldest.Value.(*cacheEntry[K, V])
		delete(c.entries, entry.key)
		c.lru.Remove(oldest)
		c.stats.bytes -= entry.bytes
	}
	if c.entries == nil {
		c.entries = make(map[K]*list.Element)
	}
	c.entries[key] = c.lru.PushFront(&cacheEntry[K, V]{key, value, bytes})
	c.stats.bytes += bytes
	if c.highWater > 256 && len(c.entries) < c.highWater/2 {
		// Large entries can evict many small entries. Reclaim excess map slots.
		entries := make(map[K]*list.Element, len(c.entries))
		for key, element := range c.entries {
			entries[key] = element
		}
		c.entries = entries
		c.highWater = len(entries)
	} else {
		c.highWater = max(c.highWater, len(c.entries))
	}
}

func (c *byteCache[K, V]) snapshot() cacheStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats
}
