package v2daemon

import (
	"bytes"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
)

// spec: A full Prometheus compact proof registry packs 1 pair and stays at 64 entries after publication.
func TestPerfCompactProofRegistryPacking(t *testing.T) {
	objects, cfg, _ := compactReclaimFixture(t, 2, false, compactReclaimTestOptions{inProcess: true})
	p := openJournalTestStore(t, cfg)
	p.blockPublication.stop()
	require(t, p.publishCompactCheckpoint(t.Context()))

	// Model completed cohorts whose metadata was deleted before the
	// registry could drop them.
	raw := objects.snapshot()[compactLooseRegistry].data
	var state struct {
		Compact struct {
			Committed []struct {
				Cohort                  string
				Predecessor             prompart.IntakeCheckpointBase
				Next, Cleaned           int
				Committed               time.Time
				Closed, ProofDone, Done bool `json:",omitempty"`
			}
		}
	}
	require(t, json.Unmarshal(raw, &state))
	if len(state.Compact.Committed) != 1 {
		t.Fatal("expected one live cohort before filling the registry")
	}
	initial, err := json.Marshal(state.Compact.Committed)
	require(t, err)
	entries := slices.Repeat(state.Compact.Committed, 64)
	for i := range entries[:63] {
		entry := &entries[i]
		entry.Cohort = fmt.Sprintf("%064x", i+1)
		entry.Next, entry.Cleaned = 1, 1
		entry.Closed, entry.ProofDone, entry.Done = true, true, true
	}
	full, err := json.Marshal(entries)
	require(t, err)
	raw = bytes.Replace(raw, append([]byte(`"Committed":`), initial...), append([]byte(`"Committed":`), full...), 1)
	objects.replaceCatalogTestObject(compactLooseRegistry, fullTestObject(raw))

	objects.advanceRetentionTime(900 * time.Second)
	publishCompactReclaimArchive(t, p, 3, 4)
	require(t, p.publishCompactCheckpoint(t.Context()))
	if base := p.journalLease.CheckpointFrontier().Base; base.Through != 4 || base.Catalog.Through != 4 {
		t.Fatalf("publication did not advance: base %d, catalog %d", base.Through, base.Catalog.Through)
	}
	require(t, json.Unmarshal(objects.snapshot()[compactLooseRegistry].data, &state))
	if got := len(state.Compact.Committed); got != 64 {
		t.Fatalf("expected 64 committed registry entries, got %d", got)
	}
	var packed int
	for _, object := range objects.snapshot() {
		if bytes.HasPrefix(object.data, []byte(`{"Version":2,`)) && bytes.Contains(object.data, []byte(`"Children":[`)) {
			packed++
		}
	}
	if packed != 1 {
		t.Fatalf("stored %d packed pairs, want 1", packed)
	}
}
