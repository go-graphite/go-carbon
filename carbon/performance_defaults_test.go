package carbon

import "testing"

// The shared store defaults to 64 MiB between table syncs, 10 Bloom filter bits per key, packed metadata, and restart CPU headroom of 1.5.
func TestPerfSharedStoreDefaults(t *testing.T) {
	store := NewConfig().Whisper
	if store.StoreBytesPerSync != 64<<20 || store.StoreBloomFilterBits != 10 || !store.StoreMetadataCachePack || store.StoreRestartCPUHeadroom != 1.5 {
		t.Fatalf("shared store defaults: sync=%d bytes, Bloom=%d bits, packed=%t, restart headroom=%g",
			store.StoreBytesPerSync, store.StoreBloomFilterBits, store.StoreMetadataCachePack, store.StoreRestartCPUHeadroom)
	}
}
