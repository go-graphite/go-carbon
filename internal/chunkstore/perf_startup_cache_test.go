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

// Automatic catalog metadata warming uses 1 worker per 12 execution threads, with a minimum of 2 and a maximum of 16.
func TestPerfMetadataPrewarmWorkers(t *testing.T) {
	for threads, want := range map[int]int{1: 2, 36: 3, 240: 16} {
		if workers := prewarmWorkers(threads); workers != want {
			t.Errorf("%d execution threads use %d metadata warmers, want %d", threads, workers, want)
		}
	}
}
