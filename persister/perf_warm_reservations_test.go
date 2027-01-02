package persister

import (
	"fmt"
	"testing"
)

// spec: A sample of 4,096 warm writeout names uses at least 128 independent reservation locks and rejects a second claim for an already reserved metric.
func TestPerfWarmWriteoutReservations(t *testing.T) {
	reservations := &warmReservations{}
	const first = "warm.first"
	seen := make(map[*warmReservationShard]bool)
	for index := range 4096 {
		seen[reservations.forName(fmt.Sprintf("warm.%d", index))] = true
	}
	if len(seen) < 128 {
		t.Fatalf("4,096 names use %d independent reservation locks, want at least 128", len(seen))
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
