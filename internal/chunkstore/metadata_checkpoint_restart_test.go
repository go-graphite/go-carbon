package chunkstore

import (
	"context"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/restartcpu"
)

// Restart with a persisted checkpoint while simulated maintenance uses the CPU.
// A virtual deadline detects a stuck loader without relying on host load.
func TestMetadataCheckpointRestartMaintenanceCPU(t *testing.T) {
	pebbleSynctest(t, func(t *testing.T) {
		const dir = "/store"
		opts := memoryCheckpointOptions()
		seedCheckpointWithOptions(t, dir, opts)
		db, err := Open(dir, opts)
		if err != nil {
			t.Fatal(err)
		}
		defer db.Close()
		// Simulate one busy core for a complete process CPU sampling window.
		start := time.Now()
		budget := restartcpu.NewWithCPU(.2, func() float64 { return time.Since(start).Seconds() })
		time.Sleep(time.Second)
		budget.ObserveWriteout(0, 0)
		if s := budget.State(); s.Process <= s.Allowance {
			t.Fatal("CPU meter did not observe maintenance work", s)
		}
		var grantedCores float64
		options := PrewarmOptions{Workers: 1, CheckpointWorker: func() CheckpointPacer {
			p := budget.NewCheckpoint(nil)
			grantedCores = budget.State().Checkpoint
			return p
		}}
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		stats, err := db.LoadMetadataCheckpointAfter(ctx, options)
		s := budget.State()
		t.Logf("checkpoint valid=%v runtime=%s entries=%d process_cores=%.3f allowance=%.3f grants=%d granted_cores=%.3f error=%v", stats.Valid, stats.Duration, stats.Entries, s.Process, s.Allowance, s.CheckpointGrants, grantedCores, err)
		if err != nil || !stats.Valid || stats.Entries != 3 || s.CheckpointGrants == 0 || grantedCores <= 0 {
			t.Fatalf("maintenance starved checkpoint: %+v %v grants=%d", stats, err, s.CheckpointGrants)
		}
	})
}
