package v2core

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestWriterObservationCommitRetryAndReopen(t *testing.T) {
	root := replayFixture(t)
	base, _ := readReplay(t, root, "")
	first := firstData(t, base)
	a := makeReplayRow(t, first, -10, 0, 8, false)
	b := makeReplayRow(t, first, -20, 0, 9, false)
	w, err := OpenWriter(t.Context(), root)
	check(t, err)
	t.Cleanup(func() { check(t, w.Close()) })
	o := w.Observation()
	now := time.Unix(100, 0)
	o.now = func() time.Time { return now }
	committed, err := w.apply(t.Context(), replayRows(a), func(step l0Step) {
		switch step {
		case l0DirectorySynced:
			now = now.Add(25 * time.Millisecond)
		case l0Committed:
			now = now.Add(75 * time.Millisecond)
		}
	})
	check(t, err)
	want := Observation{SealAttempts: 1, Seals: 1, SealNanoseconds: 100_000_000,
		Flushes: 1, FlushedPoints: 1, FlushedBytes: uint64(committed.Bytes), FlushNanoseconds: 25_000_000,
		Pending: committed}
	if got := o.Snapshot(); got != want {
		t.Fatalf("commit sample = %+v, want %+v", got, want)
	}
	_, err = w.Apply(t.Context(), replayRows(a))
	check(t, err)
	if got := o.Snapshot(); got != want {
		t.Fatalf("idempotent retry changed counters: %+v", got)
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err = w.apply(ctx, replayRows(b), func(step l0Step) {
		if step == l0DirectorySynced {
			now = now.Add(5 * time.Millisecond)
			cancel()
		}
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled seal returned %v", err)
	}
	got := o.Snapshot()
	if got.SealAttempts != 2 || got.Seals != 1 || got.SealErrors != 1 ||
		got.Flushes != 2 || got.FlushedPoints != 2 || got.FlushNanoseconds != 30_000_000 ||
		got.SealNanoseconds != 105_000_000 || got.Pending != committed {
		t.Fatalf("flush before canceled seal = %+v", got)
	}
	check(t, w.Close())
	if o.Snapshot() != got {
		t.Fatal("last sample disappeared when the writer closed")
	}

	reopened, err := OpenWriter(t.Context(), root)
	check(t, err)
	defer func() { check(t, reopened.Close()) }()
	_, err = reopened.Apply(t.Context(), replayRows(a))
	check(t, err)
	if got := reopened.Observation().Snapshot(); got != (Observation{Pending: committed}) {
		t.Fatalf("reopened sample = %+v, want zero counters and pending %+v", got, committed)
	}
}

func TestRollupWorkerObservationBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const workers, jobs = 3, 10
		var stats rollupWorkerStats
		unblock := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			done <- runRollupWorkers(t.Context(), workers, jobs, &stats, func(_ context.Context, _, _ int) error {
				<-unblock
				return nil
			})
		}()
		synctest.Wait()
		if active := stats.active.Load(); active != workers {
			t.Errorf("active workers = %d, want %d", active, workers)
		}
		close(unblock)
		check(t, <-done)
		if stats.peak.Load() != workers || stats.completed.Load() != jobs || stats.active.Load() != 0 {
			t.Fatalf("workers active=%d peak=%d completed=%d", stats.active.Load(), stats.peak.Load(), stats.completed.Load())
		}
	})
}

func TestRollupObservationResumesFromCatalog(t *testing.T) {
	f := makeRollupFixture(t, 9)
	o := rollupOptions(f.plan.Now, 1)
	first := runMaintenance(t, f.root, o).Rollup
	if first.Complete || first.WorkerLimit != o.Rollup.Workers || first.PeakWorkers <= 0 ||
		first.PeakWorkers > first.WorkerLimit || first.WorkerJobs != uint64(rollupBatchNames+first.Chunks) ||
		first.ScratchPeakBytes == 0 || first.ScratchPeakBytes%rollupScratchCellBytes != 0 ||
		first.ScratchPeakBytes > first.ScratchLimitBytes || first.StagePeakBytes != first.Bytes {
		t.Fatalf("first batch diagnostics = %+v", first)
	}
	writer, err := OpenWriter(t.Context(), f.root)
	check(t, err)
	got := writer.Observation().Snapshot().Rollup
	check(t, writer.Close())
	if got != (RollupObservation{TargetThrough: f.plan.Now, BacklogNames: 1}) {
		t.Fatalf("building rollup sample = %+v", got)
	}
	final := runMaintenance(t, f.root, o).Rollup
	if !final.Complete {
		t.Fatalf("second batch did not complete: %+v", final)
	}
	writer, err = OpenWriter(t.Context(), f.root)
	check(t, err)
	got = writer.Observation().Snapshot().Rollup
	check(t, writer.Close())
	want := RollupObservation{PublishedThrough: f.plan.Now, PublishedChunks: uint64(first.Chunks + final.Chunks),
		PublishedBytes: first.Bytes + final.Bytes}
	if got != want {
		t.Fatalf("completed rollup sample = %+v, want %+v", got, want)
	}
}
