package restartcpu

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// spec: The restart CPU allowance never drops below a configured 4-core floor, even when fresh history implies a smaller allowance.
func TestPerfRestartCPUConfiguredFloor(t *testing.T) {
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	data, err := json.Marshal(history{Host: host, Steady: sample{time.Now().Add(-time.Minute), 1}, Updates: 200})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "cpu.json")
	if err := os.WriteFile(path, data, 0600); err != nil {
		t.Fatal(err)
	}
	budget := startHistoryWithSave(context.Background(), path, 4, 1.5, func() float64 { return 0 }, discardHistorySave)
	t.Cleanup(func() {
		if err := budget.Stop(); err != nil {
			t.Error(err)
		}
	})
	if budget.Cores() != 4 || budget.SteadyRate() != 200 {
		t.Fatalf("configured allowance or fresh throughput ignored: cores=%g rate=%g", budget.Cores(), budget.SteadyRate())
	}
}

// spec: Mandatory restart writeout under CPU debt can use its measured floor; optional warming gets 0 grants while debt remains.
func TestPerfRestartCPUWriteoutFloorUnderDebt(t *testing.T) {
	used := 0.0
	budget := NewWithCPU(1, func() float64 { return used })
	budget.SetSteadyRate(100)
	budget.ObserveWriteout(100, 0)
	used = 2
	now := budget.at.Add(time.Second)
	if delay := budget.reserveAdmission(now, writeoutWork, .001, 1); delay != 0 {
		t.Fatalf("mandatory floor grant delayed by %v", delay)
	}
	if delay := budget.reserveAdmission(now, optionalWork, .001, 0); delay == 0 {
		t.Fatal("optional warming borrowed a grant under CPU debt")
	}
}
