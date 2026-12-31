package carbonserver

import (
	"sync"
	"testing"
	"time"
)

// fetchOutcome is what one request saw from FetchOrLock.
type fetchOutcome struct {
	data   interface{}
	cached bool
}

// runQueryItemRound starts waiters behind a pending query, finishes the
// query with finish, and returns what every waiter saw. A waiter that becomes
// the next leader stores "next", so every waiter returns.
func runQueryItemRound(t *testing.T, waiters int, finish func(*QueryItem)) []fetchOutcome {
	t.Helper()
	item := &QueryItem{QueryFinished: make(chan struct{})}
	if _, cached := item.FetchOrLock(); cached {
		t.Fatal("first request did not become the leader")
	}
	var started, done sync.WaitGroup
	outcomes := make([]fetchOutcome, waiters)
	for i := range outcomes {
		started.Add(1)
		done.Add(1)
		go func(i int) {
			defer done.Done()
			started.Done()
			data, cached := item.FetchOrLock()
			if !cached {
				item.StoreAndUnlock("next")
			}
			outcomes[i] = fetchOutcome{data, cached}
		}(i)
	}
	started.Wait()
	finish(item)
	finished := make(chan struct{})
	go func() {
		done.Wait()
		close(finished)
	}()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("waiters did not return after the pending query finished")
	}
	return outcomes
}

func TestQueryItemAbortWakesWaiters(t *testing.T) {
	for round := 0; round < 200; round++ {
		for _, o := range runQueryItemRound(t, 8, (*QueryItem).StoreAbort) {
			switch {
			case o.cached && o.data == nil: // woken by the abort
			case !o.cached && o.data == nil: // ran the query again
			case o.cached && o.data == "next": // waited for the next leader
			default:
				t.Fatalf("round %d: unexpected outcome %+v", round, o)
			}
		}
	}
}

func TestQueryItemStoreWakesWaiters(t *testing.T) {
	for round := 0; round < 200; round++ {
		store := func(item *QueryItem) { item.StoreAndUnlock("first") }
		for _, o := range runQueryItemRound(t, 8, store) {
			if !o.cached || o.data != "first" {
				t.Fatalf("round %d: waiter saw %+v, want the stored result", round, o)
			}
		}
	}
	item := &QueryItem{QueryFinished: make(chan struct{})}
	item.FetchOrLock()
	item.StoreAndUnlock("stored")
	if data, cached := item.FetchOrLock(); !cached || data != "stored" {
		t.Fatalf("later request saw %v %v, want the stored result", data, cached)
	}
}
