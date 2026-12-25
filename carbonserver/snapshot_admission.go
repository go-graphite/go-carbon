package carbonserver

import (
	"sync"
	"sync/atomic"

	"github.com/go-graphite/go-carbon/helper"
)

const (
	snapshotAdmissionShards   = 256
	snapshotAdmissionSlots    = 256 // per shard
	snapshotAdmissionMaxBytes = 256 // per metric
)

// Each snapshot owns a direct-mapped table of exact, positive membership
// results. Entries use fixed storage so that even a stream of colliding
// names cannot force allocations on replacement. Shards allocate their
// slots on their first positive lookup.
type snapshotAdmissionMemo struct {
	// Tags are a miss filter. Every hit still compares the full name.
	tags   [snapshotAdmissionShards * snapshotAdmissionSlots]atomic.Uint32
	shards [snapshotAdmissionShards]snapshotAdmissionShard
}

type snapshotAdmissionShard struct {
	mu    sync.Mutex
	slots *[snapshotAdmissionSlots]snapshotAdmissionEntry
}

type snapshotAdmissionEntry struct {
	size uint16
	name [snapshotAdmissionMaxBytes]byte
}

// Only the admission existence check populates the memo. Bulk catalogue
// walks and the prefix walk for creation quotas still use the FST directly.
func (s *indexSnapshot) containsMetricForAdmission(metric, fileExt string) (bool, error) {
	memo := s.admissionMemo
	if memo == nil || fileExt != ".wsp" || len(metric) == 0 || len(metric) > snapshotAdmissionMaxBytes {
		return s.containsMetric(metric, fileExt)
	}
	hash := helper.HashString(metric)
	index := hash % uint64(len(memo.tags))
	tag := uint32(hash >> 32)
	shard := &memo.shards[index/snapshotAdmissionSlots]
	slot := index % snapshotAdmissionSlots

	if memo.tags[index].Load() == tag {
		shard.mu.Lock()
		hit := false
		if shard.slots != nil {
			entry := &shard.slots[slot]
			hit = metric == string(entry.name[:entry.size])
		}
		shard.mu.Unlock()
		if hit {
			return true, nil
		}
	}

	found, err := s.containsMetric(metric, fileExt)
	if found && err == nil {
		shard.mu.Lock()
		if shard.slots == nil {
			shard.slots = new([snapshotAdmissionSlots]snapshotAdmissionEntry)
		}
		entry := &shard.slots[slot]
		entry.size = uint16(copy(entry.name[:], metric))
		memo.tags[index].Store(tag)
		shard.mu.Unlock()
	}
	return found, err
}
