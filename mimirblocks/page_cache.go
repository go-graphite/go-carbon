package mimirblocks

import (
	"container/list"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
)

const (
	pageBytes      int64 = 64 << 10
	scanBytes      int64 = 1 << 20
	concurrentGets       = 8
)

type remoteObject struct {
	bucket *S3Bucket
	key    string
	objectInfo
	id    [sha256.Size]byte
	pages *pageCache
}

type pageKey struct {
	object *remoteObject
	offset int64
}

type cachedPage struct {
	key  pageKey
	data []byte
}

type pageFlight struct {
	done chan struct{}
	data []byte
	err  error
}

type postingsSpan struct {
	pageKey
	length int64
}

const verifiedPostingsLimit = 4096

type pageCache struct {
	mu          sync.Mutex
	lru         list.List
	pages       map[pageKey]*list.Element
	bytes       int64
	limit       int64
	gets        chan struct{}
	disk        *diskPages
	sections    *sectionsCache
	symbols     *symbolCache
	inflight    map[pageKey]*pageFlight
	verified    map[postingsSpan]struct{}
	verifyOrder []postingsSpan
	verifyNext  int
}

func newPageCache(limit int64) *pageCache {
	return &pageCache{
		pages:    make(map[pageKey]*list.Element),
		inflight: make(map[pageKey]*pageFlight),
		limit:    limit,
		gets:     make(chan struct{}, concurrentGets),
	}
}

func (o *remoteObject) get(ctx context.Context, offset, length int64) ([]byte, error) {
	return o.getRange(ctx, offset, length, scanBytes)
}

func (o *remoteObject) getRange(ctx context.Context, offset, length, limit int64) ([]byte, error) {
	if err := o.acquireRange(ctx, offset, length, limit); err != nil {
		return nil, err
	}
	defer func() { <-o.pages.gets }()
	data, err := o.bucket.get(ctx, o.key, o.etag, offset, length)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", o.key, err)
	}
	if int64(len(data)) != length {
		return nil, fmt.Errorf("%s: %w", o.key, io.ErrUnexpectedEOF)
	}
	return data, nil
}

func (o *remoteObject) acquireRange(ctx context.Context, offset, length, limit int64) error {
	if offset < 0 || offset > o.size || length <= 0 || length > o.size-offset || length > limit {
		return fmt.Errorf("%s: invalid range %d+%d", o.key, offset, length)
	}
	select {
	case o.pages.gets <- struct{}{}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *pageCache) lookup(key pageKey) []byte {
	if elem := c.pages[key]; elem != nil {
		c.lru.MoveToFront(elem)
		return elem.Value.(cachedPage).data
	}
	return nil
}

func (c *pageCache) insert(key pageKey, data []byte) {
	// Charge the slice's full backing capacity and the LRU/map entry.
	cost := func(data []byte) int64 { return int64(cap(data)) + 128 }
	n := cost(data)
	if n > c.limit {
		return
	}
	if elem := c.pages[key]; elem != nil {
		c.lru.MoveToFront(elem)
		return
	}
	for c.bytes > c.limit-n {
		last := c.lru.Back()
		page := last.Value.(cachedPage)
		c.bytes -= cost(page.data)
		delete(c.pages, page.key)
		c.lru.Remove(last)
	}
	c.pages[key] = c.lru.PushFront(cachedPage{key, data})
	c.bytes += n
}

func (o *remoteObject) diskID(base int64) [sha256.Size]byte {
	var key [sha256.Size + 8]byte
	copy(key[:], o.id[:])
	binary.BigEndian.PutUint64(key[sha256.Size:], uint64(base))
	return sha256.Sum256(key[:])
}

func (o *remoteObject) page(ctx context.Context, offset int64) ([]byte, error) {
	return o.readPage(ctx, offset, offset+1)
}

func (o *remoteObject) readPage(ctx context.Context, offset, end int64) ([]byte, error) {
	base := offset / pageBytes * pageBytes
	key := pageKey{o, base}
	c := o.pages
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		c.mu.Lock()
		if data := c.lookup(key); data != nil {
			c.mu.Unlock()
			return data[offset-base:], nil
		}
		if flight := c.inflight[key]; flight != nil {
			c.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-flight.done:
				// A caller that is still live can take over a cancelled fetch.
				if errors.Is(flight.err, context.Canceled) || errors.Is(flight.err, context.DeadlineExceeded) {
					continue
				}
				if flight.err != nil {
					return nil, flight.err
				}
				return flight.data[offset-base:], nil
			}
		}
		flight := &pageFlight{done: make(chan struct{})}
		c.inflight[key] = flight
		c.mu.Unlock()
		data, err := c.fill(ctx, key, end)
		if err != nil {
			return nil, err
		}
		return data[offset-base:], nil
	}
}

// fill joins adjacent unclaimed disk misses for a sequential read. Random
// reads fill a single page, and concurrent readers can join any claimed page.
func (c *pageCache) fill(ctx context.Context, key pageKey, end int64) ([]byte, error) {
	o, base := key.object, key.offset
	length := min(pageBytes, o.size-base)
	if c.disk != nil {
		if data := c.disk.read(o.diskID(base), length); data != nil {
			c.mu.Lock()
			c.complete(key, data, nil)
			c.mu.Unlock()
			return data, nil
		}
		// Cap read-ahead at the number of pages that can be retained.
		// Measure relative to base so the last object page cannot overflow.
		batchBytes := min(scanBytes/pageBytes, c.disk.limit/diskPageCost(pageBytes+diskPageChecksum)) * pageBytes
		extent := min(batchBytes, end-base, o.size-base)
		c.mu.Lock()
		for delta := pageBytes; delta < extent; delta += pageBytes {
			next := base + delta
			adjacent := pageKey{o, next}
			if c.pages[adjacent] != nil || c.inflight[adjacent] != nil || c.disk.contains(o.diskID(next)) {
				break
			}
			c.inflight[adjacent] = &pageFlight{done: make(chan struct{})}
			length += min(pageBytes, o.size-next)
		}
		c.mu.Unlock()
	}
	data, err := o.get(ctx, base, length)
	var first []byte
	for n := int64(0); n < length; n += pageBytes {
		var page []byte
		if err == nil {
			page = data[n:min(n+pageBytes, length)]
			if length > pageBytes {
				// A retained page must own only its charged backing array.
				page = append(make([]byte, 0, len(page)), page...)
			}
			if c.disk != nil {
				c.disk.write(o.diskID(base+n), page)
			}
		}
		c.mu.Lock()
		c.complete(pageKey{o, base + n}, page, err)
		c.mu.Unlock()
		if n == 0 {
			first = page
		}
	}
	return first, err
}

func (c *pageCache) complete(key pageKey, data []byte, err error) {
	if err == nil {
		c.insert(key, data)
	}
	flight := c.inflight[key]
	delete(c.inflight, key)
	flight.data, flight.err = data, err
	close(flight.done)
}

func (c *pageCache) hasVerified(span postingsSpan) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, ok := c.verified[span]
	return ok
}

func (c *pageCache) markVerified(span postingsSpan) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.verified[span]; ok {
		return
	}
	if c.verified == nil {
		c.verified = make(map[postingsSpan]struct{})
	}
	if len(c.verifyOrder) < verifiedPostingsLimit {
		c.verifyOrder = append(c.verifyOrder, span)
	} else {
		delete(c.verified, c.verifyOrder[c.verifyNext])
		c.verifyOrder[c.verifyNext] = span
		c.verifyNext = (c.verifyNext + 1) % verifiedPostingsLimit
	}
	c.verified[span] = struct{}{}
}

// read borrows a single page or assembles an exact record across pages.
func (o *remoteObject) read(ctx context.Context, offset, length int64) ([]byte, error) {
	if offset < 0 || offset > o.size || length <= 0 || length > o.size-offset || length > maxObjectRead {
		return nil, fmt.Errorf("%s: invalid record %d+%d", o.key, offset, length)
	}
	end := offset + length
	page, err := o.readPage(ctx, offset, end)
	if err != nil {
		return nil, err
	}
	if int64(len(page)) >= length {
		return page[:length:length], nil
	}
	data := make([]byte, int(length))
	n := copy(data, page)
	for n < len(data) {
		page, err := o.readPage(ctx, offset+int64(n), end)
		if err != nil {
			return nil, err
		}
		n += copy(data[n:], page)
	}
	return data, nil
}
