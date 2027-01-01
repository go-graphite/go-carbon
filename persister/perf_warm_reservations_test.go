package persister

import (
	"fmt"
	"testing"
)

// Warm writeout reservations use 256 independent lock shards and reject a second claim for an already reserved metric.
func TestPerfWarmWriteoutReservations(t *testing.T) {
	reservations := &warmReservations{}
	if len(reservations) != 256 {
		t.Fatalf("got %d reservation lock shards, want 256", len(reservations))
	}
	const first = "warm.first"
	seen := make(map[*warmReservationShard]bool)
	for index := range 4096 {
		seen[reservations.forName(fmt.Sprintf("warm.%d", index))] = true
	}
	if len(seen) != 256 {
		t.Fatalf("names use %d independent reservation locks, want 256", len(seen))
	}
	worker := &Whisper{warmPending: reservations}
	if !worker.claimWarmName(first) || worker.claimWarmName(first) {
		t.Fatal("same metric consumed more than one pending reservation")
	}
	worker.finishWarmName(first)
	if !worker.claimWarmName(first) {
		t.Fatal("a released reservation could not be claimed")
	}
}
