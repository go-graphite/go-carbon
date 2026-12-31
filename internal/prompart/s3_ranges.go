package prompart

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"sync"
	"sync/atomic"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const (
	s3RangeGap    = 64 << 10
	s3RangeBytes  = 1 << 20
	s3BatchFrames = 64
)

// Shared by the lanes of one query. The S3 client separately admits all
// live response bodies through the process-wide slots.
type s3QueryBudget chan struct{}

func (b s3QueryBudget) acquire(ctx context.Context) error {
	if b != nil {
		select {
		case b <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (b s3QueryBudget) release() {
	if b != nil {
		<-b
	}
}

type s3FrameRange struct {
	offset, end int64
	digest      v2part.Digest
}

func (f s3FrameRange) verifies(b []byte) bool {
	if int64(len(b)) != f.end-f.offset {
		return false
	}
	return sha256.Sum256(b) == f.digest
}

type s3FrameResult struct {
	raw  []byte // verified decoded cache hit
	data []byte
	err  error
}

type s3FrameObject struct {
	source      *s3ReadSource
	cache       *s3Cache
	key         string
	size        int64
	publication v2part.Digest
	cacheKey    v2part.Digest
	rangeDigest v2part.Digest // Nonzero for indexes cached as verified coalesced ranges.
	frame       func(uint64) s3FrameRange
}

func (p *s3PartData) frameObject(offsets []int64) s3FrameObject {
	return s3FrameObject{
		source: p.source, cache: p.cache, key: p.key, size: p.size, publication: p.publication, cacheKey: p.cacheKey,
		frame: func(id uint64) s3FrameRange {
			end := p.size
			if id+1 < uint64(len(offsets)) {
				end = offsets[id+1]
			}
			return s3FrameRange{offset: offsets[id], end: end, digest: p.digests[id]}
		},
	}
}

// A batch owns its results until the ordered scan consumes them. Cache
// lookups precede coalescing so hits never require another GET.
func (o s3FrameObject) readFrames(ctx context.Context, budget s3QueryBudget, ids []uint64) []s3FrameResult {
	results := make([]s3FrameResult, len(ids))
	if len(ids) == 0 {
		return results
	}
	if o.rangeDigest == (v2part.Digest{}) {
		o.readCached(ctx, ids, results)
	}
	misses := make([]int, 0, len(ids))
	for i, result := range results {
		if result.data == nil && result.err == nil {
			misses = append(misses, i)
		}
	}

	var ranges [][]int
	for len(misses) > 0 {
		first := o.frame(ids[misses[0]])
		end := first.end
		n := 1
		for n < len(misses) {
			next := o.frame(ids[misses[n]])
			if next.offset-end > s3RangeGap || next.end-first.offset > s3RangeBytes {
				break
			}
			end = next.end
			n++
		}
		ranges = append(ranges, misses[:n])
		misses = misses[n:]
	}
	if len(ranges) == 0 {
		return results
	}
	var next atomic.Int32
	work := func() {
		for {
			i := int(next.Add(1)) - 1
			if i >= len(ranges) {
				return
			}
			request := ranges[i]
			err := o.readRange(ctx, budget, ids, request, results)
			if err != nil {
				for _, j := range request {
					results[j] = s3FrameResult{err: err}
				}
			}
		}
	}
	var workers sync.WaitGroup
	for range min(cap(budget), len(ranges)) - 1 {
		workers.Go(work)
	}
	work()
	workers.Wait()
	return results
}

func (o s3FrameObject) rangeCacheKey(f s3FrameRange) v2part.Digest {
	return s3CacheDigest(o.source, o.publication, o.key, f.digest, f.offset, f.end-f.offset)
}

func (o s3FrameObject) readCached(ctx context.Context, ids []uint64, results []s3FrameResult) {
	c := o.cache
	if c == nil {
		return
	}
	entry, err := c.open(o.cacheKey)
	if entry != nil {
		valid := true
		for i, id := range ids {
			if err := ctx.Err(); err != nil {
				results[i].err = err
				continue
			}
			f := o.frame(id)
			results[i].data = f.readCached(entry, f.offset)
			if results[i].data == nil {
				valid = false
				break
			}
		}
		var ok bool
		ok, err = entry.release(valid)
		if ok {
			return
		}
		clear(results)
	}
	for i, id := range ids {
		switch {
		case err != nil:
			results[i].err = err
		case ctx.Err() != nil:
			results[i].err = ctx.Err()
		default:
			results[i].data, results[i].err = o.readCachedRange(o.frame(id))
		}
	}
}

func (o s3FrameObject) readCachedRange(f s3FrameRange) ([]byte, error) {
	entry, err := o.cache.open(o.rangeCacheKey(f))
	if err != nil || entry == nil {
		return nil, err
	}
	data := f.readCached(entry, 0)
	if ok, err := entry.release(data != nil); !ok || err != nil {
		return nil, err
	}
	return data, nil
}

func (f s3FrameRange) readCached(entry *s3CacheFile, offset int64) []byte {
	dst := make([]byte, f.end-f.offset)
	if _, err := entry.file.ReadAt(dst, offset); err != nil || !f.verifies(dst) {
		return nil
	}
	return dst
}

func (o s3FrameObject) readRange(ctx context.Context, budget s3QueryBudget, ids []uint64, request []int, results []s3FrameResult) error {
	firstID, lastID := ids[request[0]], ids[request[len(request)-1]]
	start, end := o.frame(firstID).offset, o.frame(lastID).end
	c := o.cache
	grouped := c != nil && o.rangeDigest != (v2part.Digest{})
	var key v2part.Digest
	var raw []byte
	if grouped {
		key = s3CacheDigest(o.source, o.publication, o.key, o.rangeDigest, start, end-start)
		entry, err := c.open(key)
		if err != nil {
			return err
		}
		if entry != nil {
			raw = make([]byte, end-start)
			_, err := entry.file.ReadAt(raw, 0)
			ok, err := entry.release(err == nil)
			if err != nil {
				return err
			}
			if !ok {
				raw = nil
			}
		}
	}
	payload := func(f s3FrameRange) []byte {
		return raw[f.offset-start : f.end-start : f.end-start]
	}
	if raw == nil {
		var err error
		raw, err = o.verifiedRange(ctx, budget, start, end, func(data []byte) error {
			for id := firstID; id <= lastID; id++ {
				f := o.frame(id)
				if err := o.verifyFrame(f, data[f.offset-start:f.end-start]); err != nil {
					return err
				}
			}
			return nil
		})
		if err != nil {
			return err
		}
		if grouped {
			if err := c.saveRange(ctx, key, raw); err != nil {
				return err
			}
		}
	}
	for _, i := range request {
		f := o.frame(ids[i])
		data := payload(f)
		if c != nil && !grouped {
			if err := c.saveRange(ctx, o.rangeCacheKey(f), data); err != nil {
				results[i].err = err
				continue
			}
		}
		results[i].data = data
	}
	return nil
}

func (o s3FrameObject) verifyFrame(f s3FrameRange, data []byte) error {
	if !f.verifies(data) {
		return fmt.Errorf("%w: frame digest mismatch for %q at offset %d", ErrS3Corrupt, o.key, f.offset)
	}
	return nil
}

// Share only complete, verified byte ranges. Memo hits and waiters do not
// take transport slots. The callers continue to own their ordered scans.
func (o s3FrameObject) verifiedRange(ctx context.Context, budget s3QueryBudget, start, end int64, verify func([]byte) error) ([]byte, error) {
	key := s3RangeKey{publication: o.publication, object: o.key, size: o.size, start: start, end: end}
	return o.source.ranges.read(ctx, key, func() ([]byte, error) {
		data, err := o.fetchRange(ctx, budget, start, end-start)
		if err != nil {
			return nil, err
		}
		if err := verify(data); err != nil {
			return nil, err
		}
		return data, nil
	})
}

func (o s3FrameObject) fetchRange(ctx context.Context, budget s3QueryBudget, off, size int64) (_ []byte, err error) {
	if err := budget.acquire(ctx); err != nil {
		return nil, err
	}
	defer budget.release()
	body, err := o.source.get(ctx, o.key, off, size, o.size)
	if err != nil {
		return nil, err
	}
	defer func() { err = closeS3Body(body, err) }()
	data := make([]byte, size)
	if _, err := io.ReadFull(body, data); err != nil {
		return nil, fmt.Errorf("%w: read %q at offset %d: %w", ErrS3Corrupt, o.key, off, err)
	}
	var extra [1]byte
	if n, err := io.ReadFull(body, extra[:]); n != 0 || err != io.EOF {
		if err != nil {
			return nil, fmt.Errorf("%w: read %q at offset %d: %w", ErrS3Corrupt, o.key, off, err)
		}
		return nil, fmt.Errorf("%w: trailing range bytes for %q at offset %d", ErrS3Corrupt, o.key, off)
	}
	return data, nil
}
