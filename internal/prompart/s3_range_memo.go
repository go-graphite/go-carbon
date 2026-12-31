package prompart

import (
	"context"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

const (
	s3RangeMemoBytes   = 4 << 20
	s3RangeMemoTTL     = 10 * time.Second
	s3RangeMemoFlights = 256
)

// One read source owns the memo, so its client and bucket are implicit.
// Publication ties reuse to the pinned inventory even if a key is reused.
type s3RangeKey struct {
	publication      v2part.Digest
	object           string
	size, start, end int64
}

type s3RangeMemoEntry struct {
	data    []byte
	expires time.Time
}

type s3RangeFlight struct {
	frameLoad
	retry bool // The caller owning the GET canceled.
}

type s3RangeMemo struct {
	byteCache[s3RangeKey, s3RangeMemoEntry]
	loading map[s3RangeKey]*s3RangeFlight // guarded by the LRU mutex
}

func (m *s3RangeMemo) read(ctx context.Context, key s3RangeKey, load func() ([]byte, error)) ([]byte, error) {
	bytes := key.end - key.start + int64(len(key.object))
	if !m.fits(bytes) {
		return load()
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		m.mu.Lock()
		if entry, ok := m.getLocked(key); ok {
			if time.Now().Before(entry.expires) {
				m.mu.Unlock()
				return entry.data, nil
			}
			m.removeLocked(key, m.entries[key])
		}
		if flight := m.loading[key]; flight != nil {
			m.mu.Unlock()
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-flight.done:
				if flight.retry {
					continue
				}
				return flight.raw, flight.err
			}
		}
		if len(m.loading) == s3RangeMemoFlights {
			m.mu.Unlock()
			return load()
		}
		flight := &s3RangeFlight{frameLoad: frameLoad{done: make(chan struct{})}}
		if m.loading == nil {
			m.loading = make(map[s3RangeKey]*s3RangeFlight)
		}
		m.loading[key] = flight
		m.mu.Unlock()

		flight.raw, flight.err = load()
		flight.retry = flight.err != nil && ctx.Err() != nil
		m.mu.Lock()
		if flight.err == nil {
			m.putLocked(key, s3RangeMemoEntry{flight.raw, time.Now().Add(s3RangeMemoTTL)}, bytes+cacheEntryOverhead)
		}
		delete(m.loading, key)
		close(flight.done)
		m.mu.Unlock()
		return flight.raw, flight.err
	}
}
