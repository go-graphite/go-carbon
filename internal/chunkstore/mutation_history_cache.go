package chunkstore

import (
	"runtime/debug"
	"sync"
)

const (
	mutationHistoryPageBits   = 4096
	mutationHistoryShards     = 64
	mutationHistoryIDsPerSlot = mutationHistoryPageBits * mutationHistoryShards
	// Allow for a 528-byte page, allocator rounding and the pointer arrays
	// during growth. The cap budgets fully populated shards.
	mutationHistorySlotBytes = 640
	mutationHistoryMaxBytes  = 256 << 20
)

// mutationHistoryCache records only committed misses. Pages are allocated on
// demand. A collision replaces the whole page and can only lose cached misses.
type mutationHistoryCache struct {
	shards   [mutationHistoryShards]mutationHistoryShard
	maxSlots int
}

type mutationHistoryShard struct {
	mu    sync.RWMutex
	pages []*mutationHistoryPage
}

type mutationHistoryPage struct {
	idPage, generation uint64
	missing            [mutationHistoryPageBits / 64]uint64
}

func (s *Store) initMutationHistoryCache() {
	// Each store budgets up to 1% of the process's Go memory limit at open.
	// The absolute bound applies even without a configured limit. At a
	// watermark of 512 million, initial capacity is 68.7 MiB of bits and
	// 85.9 MiB budgeted with overhead, before applying the memory cap.
	budget := min(debug.SetMemoryLimit(-1)/100, mutationHistoryMaxBytes)
	high, _ := readWatermark(s.db)
	s.absentMutationHistory = newMutationHistoryCache(high, budget)
}

func newMutationHistoryCache(high uint64, budget int64) *mutationHistoryCache {
	maxSlots := int(budget / (mutationHistoryShards * mutationHistorySlotBytes))
	if maxSlots == 0 {
		return nil
	}
	c := &mutationHistoryCache{maxSlots: maxSlots}
	slots := mutationHistorySlotsForID(high, maxSlots)
	for i := range c.shards {
		c.shards[i].pages = make([]*mutationHistoryPage, slots)
	}
	return c
}

func mutationHistorySlotsForID(id uint64, maxSlots int) int {
	// Cover IDs through the high watermark and leave one eighth for growth.
	required := id/mutationHistoryIDsPerSlot + 1
	return int(min(required+required/8, uint64(maxSlots)))
}

func mutationHistoryPageNumber(idPage, generation uint64) uint64 {
	return idPage + generation*0x9e3779b97f4a7c15
}

func (c *mutationHistoryCache) shard(m Metadata) (*mutationHistoryShard, uint64) {
	n := mutationHistoryPageNumber(m.ID/mutationHistoryPageBits, m.Generation)
	return &c.shards[n%mutationHistoryShards], n / mutationHistoryShards
}

func (p *mutationHistoryPage) matches(m Metadata) bool {
	return p != nil && p.idPage == m.ID/mutationHistoryPageBits && p.generation == m.Generation
}

func (c *mutationHistoryCache) contains(m Metadata) bool {
	shard, n := c.shard(m)
	shard.mu.RLock()
	page := shard.pages[n%uint64(len(shard.pages))]
	found := page.matches(m) && page.missing[m.ID%mutationHistoryPageBits/64]&(uint64(1)<<(m.ID%64)) != 0
	shard.mu.RUnlock()
	return found
}

func (c *mutationHistoryCache) remember(m Metadata) {
	shard, n := c.shard(m)
	shard.mu.Lock()
	if slots := len(shard.pages); slots < c.maxSlots && m.ID/mutationHistoryIDsPerSlot >= uint64(slots) {
		newSlots := max(min(2*slots, c.maxSlots), mutationHistorySlotsForID(m.ID, c.maxSlots))
		pages := make([]*mutationHistoryPage, newSlots)
		for _, page := range shard.pages {
			if page != nil {
				n := mutationHistoryPageNumber(page.idPage, page.generation) / mutationHistoryShards
				pages[n%uint64(len(pages))] = page
			}
		}
		shard.pages = pages
	}
	slot := n % uint64(len(shard.pages))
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
	shard, n := c.shard(m)
	shard.mu.Lock()
	if page := shard.pages[n%uint64(len(shard.pages))]; page.matches(m) {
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
		clear(c.shards[i].pages)
	}
}
