package prometheus

import "testing"

// Wide Prometheus remote writes use 128 KiB per decode shard with at most 4 shards.
func TestPerfWriteDecodeShardBounds(t *testing.T) {
	if writeShardBytes != 128<<10 || maxWriteShards != 4 {
		t.Fatalf("got %d bytes per decode shard and %d shards, want 128 KiB and 4 shards", writeShardBytes, maxWriteShards)
	}
}
