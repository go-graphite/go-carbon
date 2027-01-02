package chunkstore

import (
	"testing"
	"time"
)

// spec: Metadata checkpoint loading has a 10-minute deadline independent of catalog warming.
func TestPerfMetadataCheckpointDeadline(t *testing.T) {
	if MetadataCheckpointLoadTimeout != 10*time.Minute {
		t.Fatalf("metadata checkpoint deadline: %v", MetadataCheckpointLoadTimeout)
	}
}

// spec: Automatic catalog warming leaves at least 3/4 of execution threads for other work on hosts with 8 or more, with at most 2 workers on smaller hosts and 16 overall.
func TestPerfMetadataPrewarmWorkers(t *testing.T) {
	for _, threads := range []int{1, 8, 12, 36, 64, 240} {
		limit := min(16, max(2, threads/4))
		if workers := prewarmWorkers(threads); workers < 1 || workers > limit {
			t.Errorf("%d execution threads use %d metadata warmers, want 1–%d", threads, workers, limit)
		}
	}
}
