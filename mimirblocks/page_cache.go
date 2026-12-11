package mimirblocks

import (
	"container/list"
	"context"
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

type pageCache struct {
	mu    sync.Mutex
	lru   list.List
	pages map[pageKey]*list.Element
	bytes int64
	limit int64
	gets  chan struct{}
}

func newPageCache(limit int64) *pageCache {
	return &pageCache{
		pages: make(map[pageKey]*list.Element),
		limit: limit,
		gets:  make(chan struct{}, concurrentGets),
	}
}

func (o *remoteObject) get(ctx context.Context, offset, length int64) ([]byte, error) {
	if offset < 0 || offset > o.size || length <= 0 || length > o.size-offset || length > scanBytes {
		return nil, fmt.Errorf("%s: invalid range %d+%d", o.key, offset, length)
	}
	select {
	case o.pages.gets <- struct{}{}:
		defer func() { <-o.pages.gets }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	data, err := o.bucket.get(ctx, o.key, o.etag, offset, length)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", o.key, err)
	}
	if int64(len(data)) != length {
		return nil, fmt.Errorf("%s: %w", o.key, io.ErrUnexpectedEOF)
	}
	return data, nil
}

func (c *pageCache) lookup(key pageKey) []byte {
	c.mu.Lock()
	defer c.mu.Unlock()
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
	c.mu.Lock()
	defer c.mu.Unlock()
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

func (o *remoteObject) page(ctx context.Context, offset int64) ([]byte, error) {
	base := offset / pageBytes * pageBytes
	key := pageKey{o, base}
	data := o.pages.lookup(key)
	if data == nil {
		var err error
		data, err = o.get(ctx, base, min(pageBytes, o.size-base))
		if err != nil {
			return nil, err
		}
		o.pages.insert(key, data)
	}
	return data[offset-base:], nil
}

// read borrows a single page or assembles an exact record across pages.
func (o *remoteObject) read(ctx context.Context, offset, length int64) ([]byte, error) {
	if offset < 0 || offset > o.size || length <= 0 || length > o.size-offset || length > maxObjectRead {
		return nil, fmt.Errorf("%s: invalid record %d+%d", o.key, offset, length)
	}
	page, err := o.page(ctx, offset)
	if err != nil {
		return nil, err
	}
	if int64(len(page)) >= length {
		return page[:length:length], nil
	}
	data := make([]byte, int(length))
	n := copy(data, page)
	for n < len(data) {
		page, err := o.page(ctx, offset+int64(n))
		if err != nil {
			return nil, err
		}
		n += copy(data[n:], page)
	}
	return data, nil
}
