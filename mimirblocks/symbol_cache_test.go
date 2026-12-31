package mimirblocks

import (
	"strings"
	"testing"
)

func TestSymbolCacheBoundAndIdentity(t *testing.T) {
	if cache := newSymbolCache(symbolCacheEntryBytes - 1); cache != nil {
		t.Fatal("allocated a cache without budget for one entry")
	}
	cache := newSymbolCache(symbolCacheEntryBytes)
	if got := cache.cost(); got != symbolCacheEntryBytes {
		t.Fatalf("cache cost = %d, want %d", got, symbolCacheEntryBytes)
	}
	first, second := &remoteObject{key: "first"}, &remoteObject{key: "second"}
	cache.put(first, 1, "")
	if got, ok := cache.get(first, 1); !ok || got != "" {
		t.Fatalf("empty symbol = %q, present = %t", got, ok)
	}
	if _, ok := cache.get(second, 1); ok {
		t.Fatal("found a symbol from a different index object")
	}
	cache.put(second, 1, strings.Repeat("x", symbolCacheMaxLength+1))
	if _, ok := cache.get(first, 1); !ok {
		t.Fatal("oversized symbol displaced a cached entry")
	}
	cache.put(second, 1, "other")
	if _, ok := cache.get(first, 1); ok {
		t.Fatal("found a displaced symbol")
	}
	if got, ok := cache.get(second, 1); !ok || got != "other" {
		t.Fatalf("replacement symbol = %q, present = %t", got, ok)
	}
}
