package mimirblocks

import "sync"

const (
	symbolCacheMaxEntries = 4096
	symbolCacheMaxLength  = 192
	// Charge the maximum string, its entry, and allocation overhead.
	symbolCacheEntryBytes = 256
)

type cachedSymbol struct {
	object *remoteObject
	ref    uint32
	value  string
}

// symbolCache reuses decoded strings for immutable index objects. It keeps
// no page references and collisions replace entries without growing memory.
type symbolCache struct {
	mu      sync.RWMutex
	entries []cachedSymbol
}

func newSymbolCache(budget int64) *symbolCache {
	count := int(min(budget/symbolCacheEntryBytes, symbolCacheMaxEntries))
	if count == 0 {
		return nil
	}
	return &symbolCache{entries: make([]cachedSymbol, count)}
}

func (c *symbolCache) cost() int64 { return int64(len(c.entries)) * symbolCacheEntryBytes }

func (c *symbolCache) slot(object *remoteObject, ref uint32) int {
	// Mix sequential references so distant symbol ranges can share the table.
	hash := ref * 2654435761
	hash ^= uint32(object.id[0])<<24 | uint32(object.id[1])<<16 | uint32(object.id[2])<<8 | uint32(object.id[3])
	hash ^= hash >> 16
	return int(hash % uint32(len(c.entries)))
}

func (c *symbolCache) get(object *remoteObject, ref uint32) (string, bool) {
	slot := c.slot(object, ref)
	c.mu.RLock()
	entry := c.entries[slot]
	c.mu.RUnlock()
	return entry.value, entry.object == object && entry.ref == ref
}

func (c *symbolCache) put(object *remoteObject, ref uint32, value string) {
	if len(value) > symbolCacheMaxLength {
		return
	}
	slot := c.slot(object, ref)
	c.mu.Lock()
	c.entries[slot] = cachedSymbol{object: object, ref: ref, value: value}
	c.mu.Unlock()
}
