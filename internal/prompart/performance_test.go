package prompart

import (
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/s3store"
)

// Prometheus compact proof retirement allows up to 1,000 keys in one delete page.
func TestPerfCompactDeletePageLimit(t *testing.T) {
	if compactDeletePageLimit != 1000 {
		t.Fatalf("compact delete page has %d keys, want 1000", compactDeletePageLimit)
	}
}

// A Prometheus compact proof sweep is bounded by 16,384 transitions and 1 minute.
func TestPerfCompactSweepBounds(t *testing.T) {
	if compactSweepSteps != 16_384 || compactSweepTime != time.Minute {
		t.Fatalf("compact sweep allows %d transitions and %s, want 16384 and 1m", compactSweepSteps, compactSweepTime)
	}
}

// A Prometheus compact mirror projects only the first of 3 generations when generation 2 is not finalized.
func TestPerfFinalCompactPrefix(t *testing.T) {
	first := catalogGeneration{First: 1, Last: 2, Manifest: "first"}
	unfinished := catalogGeneration{First: 3, Last: 4, Manifest: "unfinished"}
	last := catalogGeneration{First: 5, Last: 6, Manifest: "last"}
	owner := catalogOwner{
		Generations:  []catalogGeneration{first, unfinished, last},
		Replacements: []catalogReplacement{{Merged: first}, {Merged: last}},
	}
	if got := owner.finalCompactPrefix(); got != 1 {
		t.Fatalf("mirror would copy %d generations, want only the first", got)
	}
}

// Prometheus S3 journal batching defaults to 32 MiB and allows a window of at most 5 seconds and a budget of at most 256 MiB.
func TestPerfIntakeJournalGroupBounds(t *testing.T) {
	if DefaultIntakeGroupBytes != 32<<20 {
		t.Fatalf("default intake group budget = %d bytes, want 32 MiB", DefaultIntakeGroupBytes)
	}
	config := IntakeJournalConfig{
		Bucket: "test", Prefix: "journal", Client: s3store.Config{Region: "us-east-1"},
		GroupWindow: 5 * time.Second, GroupMaxBytes: 256 << 20,
	}
	if err := config.Validate(); err != nil {
		t.Fatalf("upper bounds rejected: %v", err)
	}
	tooLong := config
	tooLong.GroupWindow++
	if err := tooLong.Validate(); err == nil {
		t.Fatal("accepted a group window longer than 5 seconds")
	}
	tooLarge := config
	tooLarge.GroupMaxBytes++
	if err := tooLarge.Validate(); err == nil {
		t.Fatal("accepted a group budget above 256 MiB")
	}
}

// A new Prometheus block import uses compact source format v2 by default.
func TestPerfDefaultCompactSourceData(t *testing.T) {
	version, err := SourceDataDefault.partVersion()
	if err != nil || version != "prom-part-local-source-v2" {
		t.Fatalf("default import format = %q, %v; want compact source format v2", version, err)
	}
}
