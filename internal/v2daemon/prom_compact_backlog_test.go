package v2daemon

import (
	"encoding/json"
	"testing"
	"time"
)

func TestPrometheusCompactProofBacklog(t *testing.T) {
	objects, cfg, _ := compactReclaimFixture(t, 2, false)
	cfg.SealMaxRows = 1
	cfg.reclaim.budget.Keys = 20_000
	p := openJournalTestStore(t, cfg)
	p.blockPublication.stop()
	publishCompactReclaimArchive(t, p, 3, 4)
	for root := range 65 {
		last := uint64(4 + 2*root)
		if root > 0 {
			objects.advanceRetentionTime(900 * time.Second)
			for ordinal := last - 1; ordinal <= last; ordinal++ {
				require(t, appendJournalTestPoint(t, p, 100+int64(ordinal), 0x4014000000000000))
				deadline := time.Now().Add(2 * time.Second)
				for p.blockPublication.target.Load() < ordinal {
					if time.Now().After(deadline) {
						t.Fatalf("seal %d did not finish", ordinal)
					}
					time.Sleep(time.Millisecond)
				}
				require(t, p.publishCompletedSeals(t.Context(), ordinal))
			}
			publishCompactReclaimArchive(t, p, last-1, last)
		}
		if err := p.publishCompactCheckpoint(t.Context()); err != nil {
			t.Fatalf("rebase after root %d: %v", root, err)
		}
		if base := p.journalLease.CheckpointFrontier().Base; base.Through != last || base.Catalog.Through != last {
			t.Fatalf("root %d: base %d, catalog %d", root, base.Through, base.Catalog.Through)
		}
	}
	var state struct {
		Compact struct{ Committed []json.RawMessage }
	}
	require(t, json.Unmarshal(objects.snapshot()[compactLooseRegistry].data, &state))
	if got := len(state.Compact.Committed); got != 64 {
		t.Fatalf("expected 64 committed registry entries, got %d", got)
	}
}
