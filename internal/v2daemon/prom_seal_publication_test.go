package v2daemon

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// Checkpoint publication runs beside the seal worker. Listing the seal
// directory must not remove the staging directory of the seal in progress.
func TestPrometheusS3CheckpointLeavesActiveSealStaging(t *testing.T) {
	objects, cfg := checkpointStoreTest(t)
	// The checkpoint file appears before the owner records its seal as
	// finished. A write in that window waits for the next write or tick, so
	// a short tick starts each seal promptly.
	cfg.SealInterval, cfg.SealMaxRows = 10*time.Millisecond, 1
	p := openJournalTestStore(t, cfg)
	// Drive the publisher directly at a fixed point in the seal lifecycle.
	p.blockPublication.stop()
	for ts := int64(1); ts <= 2; ts++ {
		require(t, appendJournalTestPoint(t, p, ts, uint64(ts)))
		waitArchiveTestFile(t, filepath.Join(p.checkpointDir(uint64(ts)), promCheckpointName))
	}
	stage := filepath.Join(p.parts, promSequence("seal", 3)+".tmp")
	part := filepath.Join(stage, "part")
	require(t, os.MkdirAll(part, 0700))
	require(t, os.WriteFile(filepath.Join(part, "descriptor.json"), []byte("seal worker staging"), 0600))

	require(t, p.publishCompletedSeals(t.Context(), 2))
	if _, err := os.Stat(filepath.Join(part, "descriptor.json")); err != nil {
		t.Fatalf("checkpoint publication removed the active seal staging: %v", err)
	}
	objects.mu.Lock()
	seals, links := 0, 0
	for key := range objects.objects {
		if strings.Contains(key, "/committed-seals/") {
			seals++
		}
		if strings.HasPrefix(key, "prom-intake-checkpoint-v1/") {
			links++
		}
	}
	objects.mu.Unlock()
	if seals != 2 || links != 2 {
		t.Fatalf("published %d seals and %d checkpoint links with two complete seals", seals, links)
	}
	require(t, os.RemoveAll(stage))
	require(t, appendJournalTestPoint(t, p, 3, 3))
	require(t, p.Close())

	cfg.Path = t.TempDir()
	restored := openJournalTestStore(t, cfg)
	journalTestSamples(t, restored, 1, 2, 3)
	require(t, restored.Close())
}

// Recovery still removes staging that an earlier process left behind.
func TestPromSequenceEntriesRecoveryRemovesStaging(t *testing.T) {
	dir := t.TempDir()
	committed := filepath.Join(dir, promSequence("seal", 1))
	staging := filepath.Join(dir, promSequence("seal", 2)+".tmp")
	require(t, os.Mkdir(committed, 0700))
	require(t, os.Mkdir(staging, 0700))

	live, err := promCommittedFiles(dir, "seal", true)
	require(t, err)
	if len(live) != 1 || live[0].sequence != 1 {
		t.Fatalf("live listing = %+v, want seal 1", live)
	}
	if _, err := os.Stat(staging); err != nil {
		t.Fatalf("live listing removed staging: %v", err)
	}
	recovered, err := promRecoveryFiles(dir, "seal", true)
	require(t, err)
	if len(recovered) != 1 || recovered[0].sequence != 1 {
		t.Fatalf("recovery listing = %+v, want seal 1", recovered)
	}
	if _, err := os.Stat(staging); !os.IsNotExist(err) {
		t.Fatalf("recovery kept staging: %v", err)
	}
}

func TestPromSequenceEntriesLeavesActiveCompactProof(t *testing.T) {
	dir := t.TempDir()
	committed := filepath.Join(dir, promSequence("archive", 1))
	proof := filepath.Join(dir, ".compact-proof-123")
	require(t, os.Mkdir(committed, 0700))
	require(t, os.Mkdir(proof, 0700))
	staged := filepath.Join(proof, "seal")
	require(t, os.WriteFile(staged, []byte("proof rebuild staging"), 0600))

	live, err := promCommittedFiles(dir, "archive", true)
	require(t, err)
	if len(live) != 1 || live[0].path != committed || live[0].sequence != 1 {
		t.Fatalf("live listing = %+v, want archive 1", live)
	}
	if _, err := os.Stat(staged); err != nil {
		t.Fatalf("live listing removed compact proof staging: %v", err)
	}
}

func TestPromSequenceEntriesRejectsUnexpectedEntries(t *testing.T) {
	for _, test := range []struct {
		name, prefix string
		file         bool
	}{
		{name: "unexpected", prefix: "archive"},
		{name: ".compact-proof-", prefix: "archive"},
		{name: ".compact-proof-other", prefix: "archive"},
		{name: ".compact-proof-123", prefix: "archive", file: true},
		{name: ".compact-proof-123", prefix: "seal"},
	} {
		t.Run(test.prefix+"/"+test.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, test.name)
			if test.file {
				require(t, os.WriteFile(path, nil, 0600))
			} else {
				require(t, os.Mkdir(path, 0700))
			}
			for _, recovering := range []bool{false, true} {
				_, err := promSequenceFiles(dir, test.prefix, true, recovering)
				if err == nil || !strings.Contains(err.Error(), "invalid Prometheus journal or seal entry") {
					t.Fatalf("recovering=%t: accepted unexpected entry %q: %v", recovering, test.name, err)
				}
			}
			require(t, os.Remove(path))
		})
	}
}
