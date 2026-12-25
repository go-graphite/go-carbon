package chunkstore

import "sync"

const (
	mutationHistoryPageBits = 4096
	mutationHistoryShards   = 64
	mutationHistorySlots    = 256
)

// mutationHistoryCache records only committed misses. Pages are allocated on
// demand and each slot holds one page (8 MiB of bits maximum). A collision
// replaces the whole page and can only lose cached misses.
type mutationHistoryCache struct {
	shards [mutationHistoryShards]mutationHistoryShard
}

type mutationHistoryShard struct {
	mu    sync.RWMutex
	pages [mutationHistorySlots]*mutationHistoryPage
}

type mutationHistoryPage struct {
	idPage, generation uint64
	missing            [mutationHistoryPageBits / 64]uint64
}

func (c *mutationHistoryCache) slot(m Metadata) (*mutationHistoryShard, int) {
	n := m.ID/mutationHistoryPageBits + m.Generation*0x9e3779b97f4a7c15
	return &c.shards[n%mutationHistoryShards], int(n / mutationHistoryShards % mutationHistorySlots)
}

func (p *mutationHistoryPage) matches(m Metadata) bool {
	return p != nil && p.idPage == m.ID/mutationHistoryPageBits && p.generation == m.Generation
}

func (c *mutationHistoryCache) contains(m Metadata) bool {
	shard, slot := c.slot(m)
	shard.mu.RLock()
	page := shard.pages[slot]
	found := page.matches(m) && page.missing[m.ID%mutationHistoryPageBits/64]&(uint64(1)<<(m.ID%64)) != 0
	shard.mu.RUnlock()
	return found
}

func (c *mutationHistoryCache) remember(m Metadata) {
	shard, slot := c.slot(m)
	shard.mu.Lock()
	page := shard.pages[slot]
	if !page.matches(m) {
		if page == nil {
			page = new(mutationHistoryPage)
			shard.pages[slot] = page
		}
		*page = mutationHistoryPage{idPage: m.ID / mutationHistoryPageBits, generation: m.Generation}
	}
	page.missing[m.ID%mutationHistoryPageBits/64] |= uint64(1) << (m.ID % 64)
	shard.mu.Unlock()
}

func (c *mutationHistoryCache) forget(m Metadata) {
	if c == nil {
		return
	}
	shard, slot := c.slot(m)
	shard.mu.Lock()
	if page := shard.pages[slot]; page.matches(m) {
		page.missing[m.ID%mutationHistoryPageBits/64] &^= uint64(1) << (m.ID % 64)
	}
	shard.mu.Unlock()
}

// The reset fence owns all metric stripes and drains pending publications.
func (c *mutationHistoryCache) reset() {
	if c == nil {
		return
	}
	for i := range c.shards {
		clear(c.shards[i].pages[:])
	}
}
