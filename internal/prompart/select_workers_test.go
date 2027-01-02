package prompart

import (
	"context"
	"errors"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

// spec: With 8 logical processors and a 4-lane worker limit, a second local sealed Select gets 1 lane while the first holds 4.
func TestPerfSelectWorkerBudget(t *testing.T) {
	previous := runtime.GOMAXPROCS(8)
	t.Cleanup(func() { runtime.GOMAXPROCS(previous) })
	w := selectWorkers{max: 4}
	w.active.Store(1)
	first := w.acquire(12)
	if first != 4 {
		t.Fatalf("first select acquired %d lanes, want 4", first)
	}
	w.active.Store(2)
	second := w.acquire(12)
	if second != 1 {
		t.Fatalf("second select acquired %d lanes while the spare budget was full", second)
	}
	w.release(second)
	w.release(first)
	if got := w.extra.Load(); got != 0 {
		t.Fatalf("remaining charged lanes: %d", got)
	}
	w.active.Store(8)
	if got := w.acquire(12); got != 1 {
		t.Fatalf("busy selects acquired %d lanes, want 1", got)
	}
	w.active.Store(1)
	if got := w.acquire(1); got != 1 {
		t.Fatalf("single part acquired %d lanes, want 1", got)
	}
}

func TestSelectWorkersCancelAndDrain(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	const lanes = 3
	started := make(chan struct{}, lanes)
	done := make(chan error, 1)
	var active atomic.Int64
	go func() {
		_, err := scanSelectParts(ctx, 32, lanes, func(int, *labels.ScratchBuilder) ([]storage.Series, error) {
			active.Add(1)
			defer active.Add(-1)
			started <- struct{}{}
			<-ctx.Done()
			return nil, ctx.Err()
		})
		done <- err
	}()
	for range lanes {
		select {
		case <-started:
		case <-t.Context().Done():
			t.Fatal("lanes did not start")
		}
	}
	cancel()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled scan returned %v", err)
	}
	if got := active.Load(); got != 0 {
		t.Fatalf("returned with %d active lanes", got)
	}
	if len(started) != 0 {
		t.Fatal("canceled scan admitted another part")
	}
}

func TestSelectWorkersFirstSourceError(t *testing.T) {
	early, late := errors.New("earlier part"), errors.New("later part")
	lateStarted := make(chan struct{})
	rows, err := scanSelectParts(t.Context(), 2, 2, func(i int, _ *labels.ScratchBuilder) ([]storage.Series, error) {
		if i == 0 {
			<-lateStarted
			return nil, early
		}
		close(lateStarted)
		return nil, late
	})
	if rows != nil || !errors.Is(err, early) {
		t.Fatalf("multi-lane scan returned %v, %v", rows, err)
	}
}
