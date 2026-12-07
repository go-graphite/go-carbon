package carbonserver

import (
	"context"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
)

// TestQueuedReadDoesNotBlockPersist reproduces a production stall: every
// store read slot is busy, so a render read queues. Before the fix the queued
// read already held OriginalReadGuard, a stripe read lock, and the persister's
// SharedWriteGuard on the same metric waited for the read queue. The persister
// must get its stripe while the read is still queued.
func TestQueuedReadDoesNotBlockPersist(t *testing.T) {
	t.Parallel()
	l, db, _, names, _ := newRangeScreenFixtureWithSeries(t, 60, 1<<20, 1)
	// Hold every read slot, as readers parked on one block-cache shard did.
	held := fillReadSlots(t, db, names[0])
	defer func() {
		for _, release := range held {
			release()
		}
	}()

	read := make(chan error, 1)
	go func() {
		_, err := l.fetchFromDisk(context.Background(), names[0], rangeScreenNow-3600, rangeScreenNow)
		read <- err
	}()
	awaitQueuedRead(t, db)
	select {
	case err := <-read:
		t.Fatalf("read finished without a free slot: %v", err)
	default:
	}

	persisted := make(chan struct{})
	go func() {
		release := db.SharedWriteGuard(names[0])
		release()
		close(persisted)
	}()
	select {
	case <-persisted:
	case <-time.After(2 * time.Second):
		t.Fatalf("persister write guard blocked behind a queued read (%d slots held)", len(held))
	}

	for _, release := range held {
		release()
	}
	held = nil
	select {
	case err := <-read:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("queued read did not finish after slots were released")
	}
}

// TestAdmittedReadReusesSlot checks that Fetch and Metadata with an admitted
// context do not wait for a second slot, and that a released admission no
// longer bypasses the queue.
func TestAdmittedReadReusesSlot(t *testing.T) {
	t.Parallel()
	_, db, _, names, _ := newRangeScreenFixtureWithSeries(t, 60, 1<<20, 2)
	ctx := context.Background()
	admittedCtx, release, err := db.AdmitRead(ctx, names[1])
	if err != nil {
		t.Fatal(err)
	}
	held := fillReadSlots(t, db, names[0])
	defer func() {
		release()
		for _, r := range held {
			r()
		}
	}()
	done := make(chan error, 1)
	go func() {
		if _, err := db.Fetch(admittedCtx, names[1], rangeScreenNow-3600, rangeScreenNow); err != nil {
			done <- err
			return
		}
		_, err := db.Metadata(admittedCtx, names[1])
		done <- err
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("admitted read waited for another slot")
	}
	release()
	held = append(held, fillReadSlots(t, db, names[0])...)
	blocked, cancel := context.WithTimeout(admittedCtx, 100*time.Millisecond)
	defer cancel()
	if _, err := db.Fetch(blocked, names[1], rangeScreenNow-3600, rangeScreenNow); err == nil {
		t.Fatal("released admission still bypassed the full read queue")
	}
}

// Use a known name: catalog-negative reads can bypass the slot queue.
func fillReadSlots(t *testing.T, db *store.Store, name string) []func() {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	stats := db.Stats()
	var held []func()
	for range stats.ReadCapacity - stats.ReadsInProgress {
		_, release, err := db.AdmitRead(ctx, name)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(release)
		held = append(held, release)
	}
	if current := db.Stats(); current.ReadsInProgress != current.ReadCapacity {
		t.Fatalf("read slots held: %d of %d", current.ReadsInProgress, current.ReadCapacity)
	}
	return held
}

func awaitQueuedRead(t *testing.T, db *store.Store) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for db.Stats().ReadsQueued == 0 {
		if time.Now().After(deadline) {
			t.Fatal("read did not reach the slot queue")
		}
		time.Sleep(time.Millisecond)
	}
}
