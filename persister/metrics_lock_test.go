package persister

import (
	"testing"
	"time"
)

func TestMetricsDoNotWaitForReloadOrConversionIO(t *testing.T) {
	p := &Whisper{}
	p.autoUpdate.mu.Lock()
	p.SetConversionIOSlots(3)
	p.conversionIO.mu.Lock()
	done := make(chan bool, 1)
	go func() {
		p.autoUpdateObservation()
		metrics, ok := p.MigrationMetrics()
		done <- ok && metrics.IOSlots == 3
	}()
	select {
	case ok := <-done:
		p.conversionIO.mu.Unlock()
		p.autoUpdate.mu.Unlock()
		if !ok {
			t.Fatal("conversion I/O limit missing from snapshot")
		}
	case <-time.After(time.Second):
		p.conversionIO.mu.Unlock()
		p.autoUpdate.mu.Unlock()
		<-done
		t.Fatal("metrics waited for lifecycle locks")
	}
}
