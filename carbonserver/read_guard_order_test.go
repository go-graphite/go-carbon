package carbonserver

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
)

// TestQueuedReadDoesNotBlockPersist reproduces a production stall: every
// store read slot is busy, so a render read queues. Before the fix the queued
// read already held OriginalReadGuard, a stripe read lock, and the persister's
// SharedWriteGuard on the same metric waited for the read queue. The persister
// must get its stripe while the read is still queued.
func TestQueuedReadDoesNotBlockPersist(t *testing.T) {
	t.Parallel()
	l, names, _ := fetchWorkersFixtureOnFS(t, 1, "/store", vfs.NewMem())
	db := l.getMetricStore()
	// Hold the only read slot, as readers parked on a block-cache shard did.
	_, release := holdOnlyReadSlot(t, db, names[0])
	defer release()

	read := make(chan error, 1)
	go func() {
		_, err := l.fetchFromDisk(context.Background(), names[0], rangeScreenNow-120, rangeScreenNow)
		read <- err
	}()
	waitForQueuedReads(t, db)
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
		t.Fatal("persister write guard blocked behind a queued read")
	}

	release()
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
	l, names, _ := fetchWorkersFixtureOnFS(t, 1, "/store", vfs.NewMem())
	db := l.getMetricStore()
	admittedCtx, release := holdOnlyReadSlot(t, db, names[0])
	defer release()
	done := make(chan error, 1)
	go func() {
		if _, err := db.Fetch(admittedCtx, names[0], rangeScreenNow-120, rangeScreenNow); err != nil {
			done <- err
			return
		}
		_, err := db.Metadata(admittedCtx, names[0])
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
	_, release = holdOnlyReadSlot(t, db, names[0])
	defer release()
	// Keep the released admission value and supply an independent cancellation
	// signal so the fetch must join the queue before it can return an error.
	blocked, cancel := context.WithCancel(context.WithoutCancel(admittedCtx))
	defer cancel()
	go func() {
		_, err := db.Fetch(blocked, names[0], rangeScreenNow-120, rangeScreenNow)
		done <- err
	}()
	waitForQueuedReads(t, db)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("fetch with released admission: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("fetch with released admission did not finish after cancellation")
	}
}

func holdOnlyReadSlot(t *testing.T, db *store.Store, name string) (context.Context, func()) {
	t.Helper()
	if err := db.SetReadConcurrency(1); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	admitted, release, err := db.AdmitRead(ctx, name)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() { release(); cancel() })
	if stats := db.Stats(); stats.ReadCapacity != 1 || stats.ReadsInProgress != 1 {
		t.Fatal("fixture did not occupy the read slot")
	}
	return admitted, release
}

func waitForQueuedReads(t *testing.T, db *store.Store) {
	t.Helper()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	for db.Stats().ReadsQueued == 0 {
		select {
		case <-ticker.C:
		case <-deadline.C:
			t.Fatal("read did not join the admission queue")
		}
	}
}
