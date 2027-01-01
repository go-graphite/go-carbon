package chunkstore

import (
	"testing"
	"time"
)

// Metadata checkpoint loading has a 10-minute deadline independent of catalog warming.
func TestPerfMetadataCheckpointDeadline(t *testing.T) {
	if MetadataCheckpointLoadTimeout != 10*time.Minute {
		t.Fatalf("metadata checkpoint deadline: %v", MetadataCheckpointLoadTimeout)
	}
}

// Automatic catalog warming leaves at least three quarters of execution threads for other work on hosts with eight or more threads, with at most two workers on smaller hosts and sixteen in total.
func TestPerfMetadataPrewarmWorkers(t *testing.T) {
	for _, threads := range []int{1, 8, 12, 36, 64, 240} {
		limit := min(16, max(2, threads/4))
		if workers := prewarmWorkers(threads); workers < 1 || workers > limit {
			t.Errorf("%d execution threads use %d metadata warmers, want 1–%d", threads, workers, limit)
		}
	}
}
