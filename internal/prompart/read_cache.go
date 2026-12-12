package prompart

import (
	"container/list"
	"context"
	"crypto/sha256"
	"fmt"
	"strings"
	"sync"

	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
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
	matchers matcherCache
	postings byteCache[postingsKey, postingsResult]
	blocks   decodedFrameCache
}

type matcherCache struct {
	byteCache[prom.Matcher, *labels.Matcher]
}

func (c *matcherCache) compile(req prom.SelectRequest) ([]*labels.Matcher, error) {
	if c == nil || c.budget == 0 {
		return req.CompileMatchers()
	}
	matchers := make([]*labels.Matcher, 0, len(req.Matchers))
	for _, m := range req.Matchers {
		matcher, err := c.compileMatcher(m)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", prom.ErrInvalidSelect, err)
		}
		matchers = append(matchers, matcher)
	}
	return matchers, nil
}

func (c *matcherCache) compileMatcher(m prom.Matcher) (*labels.Matcher, error) {
	// Charge conservatively for short regexps. Character classes, escapes and
	// counted repetition can expand to much more than their source length.
	if (m.Type != "=~" && m.Type != "!~") || len(m.Name) > 128 || len(m.Value) > 128 ||
		strings.ContainsAny(m.Value, `{[\`) {
		return m.Compile()
	}
	charge := int64(1024 + len(m.Name) + 64*len(m.Value))
	if !c.fits(charge) {
		return m.Compile()
	}
	if matcher, ok := c.get(m); ok {
		return matcher, nil
	}
	// The cache owns these strings even when a direct caller supplied
	// substrings of a larger request.
	m.Name, m.Value, m.Type = strings.Clone(m.Name), strings.Clone(m.Value), strings.Clone(m.Type)
	matcher, err := m.Compile()
	if err == nil {
		c.put(m, matcher, charge)
	}
	return matcher, err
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
