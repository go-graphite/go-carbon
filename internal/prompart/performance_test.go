package prompart

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/s3store"
)

// spec: Prometheus compact proof retirement covers 2,000 loose-seal data keys in at most 3 delete pages of at most 1,000 keys, after separate slot and manifest deletes.
func TestPerfCompactDeletePageLimit(t *testing.T) {
	const dataKeys = 2000
	plan := intakeDeletePlan{
		Compact:      &compactProofPlan{Phase: compactLooseSeals, Loose: &compactLooseSeal{}},
		SealSlot:     "seal",
		SealManifest: "seal/manifest",
		Keys:         make([]intakeDeleteKey, 0, 2+dataKeys),
	}
	plan.Keys = append(plan.Keys, intakeDeleteKey{Key: plan.SealSlot}, intakeDeleteKey{Key: plan.SealManifest})
	for index := range dataKeys {
		plan.Keys = append(plan.Keys, intakeDeleteKey{Key: fmt.Sprintf("seal/data/%04d", index)})
	}
	reclaimer := &IntakeReclaimer{}
	for next := range 2 {
		if end := reclaimer.compactDeletePageEnd(plan, next); end != next+1 {
			t.Fatalf("control key at offset %d shared a delete page ending at %d", next, end)
		}
	}
	pages := 0
	for next := 2; next < len(plan.Keys); pages++ {
		end := reclaimer.compactDeletePageEnd(plan, next)
		if keys := end - next; keys <= 0 || keys > 1000 || end > len(plan.Keys) {
			t.Fatalf("compact delete page has %d keys at offset %d", keys, next)
		}
		next = end
	}
	if pages > 3 {
		t.Fatalf("retiring %d loose-seal data keys needs %d delete pages, want at most 3", dataKeys, pages)
	}
}

// spec: A Prometheus compact proof sweep is bounded by 16,384 transitions and 1 minute.
func TestPerfCompactSweepBounds(t *testing.T) {
	if compactSweepSteps != 16_384 || compactSweepTime != time.Minute {
		t.Fatalf("compact sweep allows %d transitions and %s, want 16384 and 1m", compactSweepSteps, compactSweepTime)
	}
}

// spec: A Prometheus compact mirror projects only the first of 3 generations when generation 2 is not finalized.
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

// spec: Prometheus S3 journal batching bounds its collection window at 5 seconds and its configured and default group budgets at 256 MiB.
func TestPerfIntakeJournalGroupBounds(t *testing.T) {
	config := IntakeJournalConfig{
		Bucket: "test", Prefix: "journal", Client: s3store.Config{Region: "us-east-1"},
		GroupWindow: 5 * time.Second, GroupMaxBytes: 256 << 20,
	}
	if err := config.Validate(); err != nil {
		t.Fatalf("upper bounds rejected: %v", err)
	}
	defaults := config
	defaults.GroupMaxBytes = DefaultIntakeGroupBytes
	if err := defaults.Validate(); err != nil || defaults.GroupMaxBytes <= 0 {
		t.Fatalf("invalid default group budget of %d bytes: %v", defaults.GroupMaxBytes, err)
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

// spec: A default Prometheus block import stores the multi-chunk scalar fixture in fewer bytes than a legacy import, with identical verified sample counts.
func TestPerfDefaultCompactSourceData(t *testing.T) {
	root := t.TempDir()
	source := importFixture(t)
	compact, err := ImportBlock(t.Context(), source, testTenant, filepath.Join(root, "default"))
	if err != nil {
		t.Fatal(err)
	}
	legacy, err := ImportBlockWithFormat(t.Context(), source, testTenant, filepath.Join(root, "legacy"), SourceDataLegacy)
	if err != nil {
		t.Fatal(err)
	}
	if compact.VerifiedSamples == 0 || compact.VerifiedSamples != legacy.VerifiedSamples {
		t.Fatalf("verified samples: default %d, legacy %d", compact.VerifiedSamples, legacy.VerifiedSamples)
	}
	if compact.PartBytes >= legacy.PartBytes {
		t.Fatalf("default import saved no storage: %d bytes versus %d legacy bytes", compact.PartBytes, legacy.PartBytes)
	}
}
