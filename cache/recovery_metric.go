package cache

import (
	"github.com/go-graphite/go-carbon/points"
	"github.com/zeebo/xxh3"
)

// RecoveryMetric owns a name and its hash. A slot hint is revalidated under
// the write lock after admission, so it remains safe across eviction or rehash.
type RecoveryMetric struct {
	name     string
	hash     uint64
	overhead int64
	slotHint int // one plus the observed slot; zero means no hint
}

func (m RecoveryMetric) Name() string         { return m.name }
func (m RecoveryMetric) OverheadBytes() int64 { return m.overhead }

// ResolveRecoveryMetric combines conservative active-map pricing and canonical
// name resolution in one lookup. Admission must reserve the returned overhead
// before AddRecoveryMetric; the usual headroom covers concurrent eviction.
func (c *Cache) ResolveRecoveryMetric(name []byte) RecoveryMetric {
	hash := xxh3.Hash(name)
	sh := c.data[hash&(shardCount-1)]
	sh.mu.RLock()
	it := sh.items.getBytesHashed(hash, name)
	if it != nil {
		canonical := it.Metric
		sh.mu.RUnlock()
		return RecoveryMetric{name: canonical, hash: hash}
	}
	sh.mu.RUnlock()
	return RecoveryMetric{name: string(name), hash: hash, overhead: int64(len(name)) + 1024}
}

// ResolveRecoveryMetricString prices a replay group whose name is already
// owned by the segment dictionary. Remember its active slot for the add.
func (c *Cache) ResolveRecoveryMetricString(name string) RecoveryMetric {
	hash := xxh3.HashString(name)
	sh := c.data[hash&(shardCount-1)]
	sh.mu.RLock()
	it, slot := sh.items.getHashedSlot(hash, name)
	if it != nil {
		name = it.Metric
	}
	sh.mu.RUnlock()
	m := RecoveryMetric{name: name, hash: hash, slotHint: slot + 1}
	if it == nil {
		m.overhead = int64(len(name)) + 1024
	}
	return m
}

// AddRecoveryMetric applies an admitted group through ordinary recovery/source
// tracking. Tags still normalize before routing; a precomputed hash is used only
// when normalization leaves the resolved name unchanged.
func (c *Cache) AddRecoveryMetric(m RecoveryMetric, p *points.Points, source *RecoverySource, live bool) {
	p.Metric = m.name
	c.addWithRestoreHashed(p, !live, true, false, nil, source, &m, false)
}

// RecoveryBatchingEnabled reports whether byte-reserved admission is installed.
// The legacy half-cache predicate admits any first frame even above its count
// limit; retain frame boundaries there rather than growing that exception.
func (c *Cache) RecoveryBatchingEnabled() bool { return c.recoveryAdmission.Load() != nil }
