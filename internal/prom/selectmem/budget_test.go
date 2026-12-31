package selectmem

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

func TestBudgetFIFOAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := New(2 * initialBytes)
		_, first, err := b.Acquire(t.Context(), Shared)
		if err != nil {
			t.Fatal(err)
		}
		_, second, err := b.Acquire(t.Context(), Shared)
		if err != nil {
			t.Fatal(err)
		}
		type outcome struct {
			lease *Lease
			err   error
		}
		start := func(ctx context.Context, mode Mode) <-chan outcome {
			c := make(chan outcome, 1)
			go func() {
				_, lease, err := b.Acquire(ctx, mode)
				c <- outcome{lease, err}
			}()
			synctest.Wait()
			return c
		}
		earliest := start(t.Context(), Exclusive)
		ctx, cancel := context.WithCancel(t.Context())
		canceled := start(ctx, Shared)
		later := start(t.Context(), Shared)
		if got := b.Stats(); got.Reserved != 2*initialBytes || got.Waiting != 4*initialBytes {
			t.Fatalf("queued: %+v", got)
		}
		cancel()
		if got := <-canceled; !errors.Is(got.err, context.Canceled) || got.lease != nil {
			t.Fatalf("canceled acquire: %+v", got)
		}

		first.Close()
		synctest.Wait()
		select {
		case <-later:
			t.Fatal("later waiter bypassed the earliest waiter")
		default:
		}
		if got := b.Stats(); got.Reserved != initialBytes || got.Waiting != 3*initialBytes {
			t.Fatalf("FIFO: %+v", got)
		}

		second.Close()
		if got := <-earliest; got.err != nil || got.lease == nil {
			t.Fatalf("exclusive acquire: %+v", got)
		} else {
			got.lease.Close()
		}
		if got := <-later; got.err != nil || got.lease == nil {
			t.Fatalf("later acquire: %+v", got)
		} else {
			got.lease.Close()
		}
		if got := b.Stats(); got.Peak != got.Limit || got.Reserved != 0 || got.Waiting != 0 {
			t.Fatalf("after drain: %+v", got)
		}
	})
}

func TestBudgetGrowthAndDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := New(3 * initialBytes)
		// Deadline time advances only when every goroutine in the bubble
		// is blocked. No wall-clock sleeps are needed.
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		running, a, err := b.Acquire(ctx, Shared)
		if err != nil {
			t.Fatal(err)
		}
		defer a.Close()
		_, peer, err := b.Acquire(t.Context(), Shared)
		if err != nil {
			t.Fatal(err)
		}
		if err := a.Charge(running, 2*initialBytes); err != nil {
			t.Fatal(err)
		}
		if err := a.Charge(running, 1); !errors.Is(err, ErrRetry) {
			t.Fatalf("growth at shared limit: %v", err)
		}
		blocked := make(chan error, 1)
		go func() {
			_, lease, err := b.Acquire(running, Shared)
			lease.Close()
			blocked <- err
		}()
		if err := <-blocked; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("queued deadline: %v", err)
		}
		if err := a.Charge(running, 1); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("growth after deadline: %v", err)
		}
		a.Close()
		peer.Close()
		if got := b.Stats(); got.Reserved != 0 || got.Waiting != 0 || got.Peak != got.Limit {
			t.Fatalf("after deadline and cleanup: %+v", got)
		}
	})
}

func TestBudgetExclusiveOverflow(t *testing.T) {
	b := New(initialBytes)
	ctx, lease, err := b.Acquire(t.Context(), Exclusive)
	if err != nil {
		t.Fatal(err)
	}
	defer lease.Close()
	if err := lease.Charge(ctx, 2*initialBytes); err != nil {
		t.Fatal(err)
	}
	if got := b.Stats(); got.Reserved != got.Limit || got.Overflow != initialBytes || got.Oversized != 1 {
		t.Fatalf("oversized: %+v", got)
	}
	lease.Release(initialBytes)
	if got := b.Stats(); got.Reserved != got.Limit || got.Overflow != 0 || got.Oversized != 1 {
		t.Fatalf("after scratch release: %+v", got)
	}
}

func TestBudgetReleaseAfterBoundedEncoding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := New(2 * initialBytes)
		ctx, lease, err := b.Acquire(t.Context(), Bounded)
		if err != nil {
			t.Fatal(err)
		}
		defer lease.Close()
		if err := lease.Charge(ctx, 32<<10); err != nil {
			t.Fatal(err)
		}
		admitted := make(chan error, 1)
		go func() {
			_, next, err := b.Acquire(t.Context(), Shared)
			next.Close()
			admitted <- err
		}()
		synctest.Wait()
		if s := b.Stats(); s.Reserved != s.Limit || s.Waiting != initialBytes {
			t.Fatalf("while encoding: %+v", s)
		}
		lease.FinishBounded()
		if err := <-admitted; err != nil {
			t.Fatal(err)
		}
		if s := b.Stats(); s.Reserved != 32<<10 || s.Waiting != 0 || s.Peak != s.Limit {
			t.Fatalf("while sending spool: %+v", s)
		}
	})
}
