package prompart

import (
	"container/list"
	"context"
	"crypto/sha256"
	"fmt"
	"hash/maphash"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
)

// Charge list entries, map slots, and keys in addition to backing storage.
// A per-request cursor can keep a frame alive until it advances.
const cacheEntryOverhead = 320

const (
	maxLocalReadCacheShards = 16
	minReadCacheShardBytes  = 2 << 20
)

// Divide all budget bytes among the shards, including any remainder.
func readCacheShardBudget(budget, count int64, shard int) int64 {
	bytes := budget / count
	if int64(shard) < budget%count {
		bytes++
	}
	return bytes
}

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
	local    *localReadCacheShards
}

// MatcherCacheBytes is the extra heap budget for compiled matchers in local and writable readers.
func (o ReaderOptions) MatcherCacheBytes() int64 {
	return min(o.PostingsCacheBytes/128, 256<<10)
}

// WritableS3PostingsCacheBytes returns the extra postings budget for a writable
// S3 reader. Sparse S3 reads use the original LRU while local reads use the
// postings shards. With no sharding they share one budget.
func (o ReaderOptions) WritableS3PostingsCacheBytes() int64 {
	if readCacheShardCount(o.CacheShards, o.PostingsCacheBytes) >= 2 {
		return o.PostingsCacheBytes
	}
	return 0
}

// Only local readers opt in. Each cache gets its own hash seed and shard
// count so a small budget can keep using its existing single LRU.
type localReadCacheShards struct {
	postingsSeed maphash.Seed
	blocksSeed   maphash.Seed
	postings     []byteCache[postingsKey, postingsResult]
	blocks       []decodedFrameCache
}

func (c *readCaches) shardLocal(requested int) {
	postingsCount := readCacheShardCount(requested, c.postings.budget)
	blocksCount := readCacheShardCount(requested, c.blocks.budget)
	if postingsCount < 2 && blocksCount < 2 {
		return
	}
	local := &localReadCacheShards{}
	if postingsCount >= 2 {
		local.postingsSeed = maphash.MakeSeed()
		local.postings = make([]byteCache[postingsKey, postingsResult], postingsCount)
		for i := range local.postings {
			local.postings[i].budget = readCacheShardBudget(c.postings.budget, postingsCount, i)
		}
	}
	if blocksCount >= 2 {
		local.blocksSeed = maphash.MakeSeed()
		local.blocks = make([]decodedFrameCache, blocksCount)
		for i := range local.blocks {
			shard := &local.blocks[i]
			shard.budget = readCacheShardBudget(c.blocks.budget, blocksCount, i)
			if c.blocks.protectedBudget != 0 {
				shard.protectedBudget = shard.budget / 4 * 3
			}
		}
	}
	c.local = local
}

func readCacheShardCount(requested int, budget int64) int64 {
	return min(int64(requested), budget/minReadCacheShardBytes)
}

func (c *readCaches) postingsFor(key postingsKey) *byteCache[postingsKey, postingsResult] {
	if c.local == nil || len(c.local.postings) == 0 {
		return &c.postings
	}
	i := maphash.Comparable(c.local.postingsSeed, key) % uint64(len(c.local.postings))
	return &c.local.postings[i]
}

func (s *localReadCacheShards) blocksFor(key blockKey) *decodedFrameCache {
	i := maphash.Comparable(s.blocksSeed, key) % uint64(len(s.blocks))
	return &s.blocks[i]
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
			return nil, fmt.Errorf("%w: %s", prom.ErrInvalidSelect, err.Error())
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
	loading      map[blockKey]*frameLoad // guarded by the LRU mutex
	loadingBytes int64
}

// All decode lanes of a Select share the bytes it can replace once a
// cache is full. Empty space is still available to the first reader.
type frameAdmission struct {
	remaining atomic.Int64
}

func (a *frameAdmission) replace(charge int64) bool {
	for {
		remaining := a.remaining.Load()
		if remaining < charge {
			return false
		}
		if a.remaining.CompareAndSwap(remaining, remaining-charge) {
			return true
		}
	}
}

type frameLoad struct {
	done chan struct{}
	raw  []byte
	err  error
}

// verified coalesces admitted misses. A waiter can cancel without discarding
// the shared frame. A miss past the Select's replacement limit can borrow
// cursor scratch because its decoded bytes stay private to that cursor.
func (c *decodedFrameCache) verified(ctx context.Context, key blockKey, size int64, admission *frameAdmission, read func(owned bool) ([]byte, error)) ([]byte, error) {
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
	charge := size + cacheEntryOverhead
	if admission != nil && c.stats.bytes+c.loadingBytes > c.budget-charge && !admission.replace(charge) {
		c.mu.Unlock()
		return read(false)
	}
	pending := &frameLoad{done: make(chan struct{})}
	if c.loading == nil {
		c.loading = make(map[blockKey]*frameLoad)
	}
	c.loading[key] = pending
	c.loadingBytes += charge
	c.mu.Unlock()

	pending.raw, pending.err = read(true)
	c.mu.Lock()
	c.loadingBytes -= charge
	if pending.err == nil {
		c.putLocked(key, pending.raw, int64(cap(pending.raw))+cacheEntryOverhead)
	}
	delete(c.loading, key)
	close(pending.done)
	c.mu.Unlock()
	return pending.raw, pending.err
}

type cacheEntry[K comparable, V any] struct {
	key       K
	value     V
	bytes     int64
	protected bool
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

	// Protected entries precede probationary entries in the same list.
	// Only the local decoded frame cache enables promotion.
	protectedTail   *list.Element
	protectedBytes  int64
	protectedBudget int64
}

func (c *byteCache[K, V]) get(key K) (V, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.getLocked(key)
}

func (c *byteCache[K, V]) getLocked(key K) (V, bool) {
	if e := c.entries[key]; e != nil {
		entry := e.Value.(*cacheEntry[K, V])
		if !entry.protected && entry.bytes <= c.protectedBudget {
			c.promote(e, entry)
		} else {
			c.touch(e, entry)
		}
		c.stats.hits++
		return entry.value, true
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
		c.touch(e, e.Value.(*cacheEntry[K, V]))
		return
	}
	for c.stats.bytes > c.budget-bytes {
		oldest := c.lru.Back()
		entry := oldest.Value.(*cacheEntry[K, V])
		delete(c.entries, entry.key)
		if oldest == c.protectedTail {
			c.protectedTail = oldest.Prev()
			c.protectedBytes -= entry.bytes
		}
		c.lru.Remove(oldest)
		c.stats.bytes -= entry.bytes
	}
	if c.entries == nil {
		c.entries = make(map[K]*list.Element)
	}
	entry := &cacheEntry[K, V]{key: key, value: value, bytes: bytes}
	if c.protectedTail == nil {
		c.entries[key] = c.lru.PushFront(entry)
	} else {
		c.entries[key] = c.lru.InsertAfter(entry, c.protectedTail)
	}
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

func (c *byteCache[K, V]) touch(e *list.Element, entry *cacheEntry[K, V]) {
	switch {
	case c.protectedTail == nil:
		c.lru.MoveToFront(e)
	case !entry.protected:
		c.lru.MoveAfter(e, c.protectedTail)
	case e != c.lru.Front():
		if e == c.protectedTail {
			c.protectedTail = e.Prev()
		}
		c.lru.MoveToFront(e)
	}
}

// A hit promotes an entry. The least recent protected entry can fall
// straight into probation at the segment boundary without moving the node.
func (c *byteCache[K, V]) promote(e *list.Element, entry *cacheEntry[K, V]) {
	c.lru.MoveToFront(e)
	entry.protected = true
	c.protectedBytes += entry.bytes
	if c.protectedTail == nil {
		c.protectedTail = e
	}
	for c.protectedBytes > c.protectedBudget {
		tail := c.protectedTail.Value.(*cacheEntry[K, V])
		tail.protected = false
		c.protectedBytes -= tail.bytes
		c.protectedTail = c.protectedTail.Prev()
	}
}

func (c *byteCache[K, V]) removeMatching(match func(K) bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, element := range c.entries {
		if !match(key) {
			continue
		}
		c.removeLocked(key, element)
	}
}

func (c *byteCache[K, V]) removeLocked(key K, element *list.Element) {
	entry := element.Value.(*cacheEntry[K, V])
	if entry.protected {
		c.protectedBytes -= entry.bytes
		if element == c.protectedTail {
			c.protectedTail = element.Prev()
		}
	}
	c.stats.bytes -= entry.bytes
	delete(c.entries, key)
	c.lru.Remove(element)
}

func (c *byteCache[K, V]) snapshot() cacheStats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats
}
