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
		if got := b.Stats(); got.Reserved != 2*initialBytes || got.Waiting != 3*initialBytes {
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
		if got := b.Stats(); got.Reserved != initialBytes || got.Waiting != 2*initialBytes {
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

func TestBudgetOversizedReader(t *testing.T) {
	const limit = 4 * initialBytes
	for _, tc := range []struct {
		name    string
		mode    Mode
		initial int64
	}{
		{"exclusive", Exclusive, initialBytes},
		{"unmetered", Unmetered, limit},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := New(limit)
			ctx, shared, err := b.Acquire(t.Context(), Shared)
			if err != nil {
				t.Fatal(err)
			}
			defer shared.Close()
			if err := shared.Charge(ctx, limit+1); !errors.Is(err, ErrRetry) {
				t.Fatalf("shared overflow needs a retry: %v", err)
			}
			if got := b.Stats(); got.Overflow != 0 || got.Oversized != 0 {
				t.Fatalf("shared retry counted as overflow: %+v", got)
			}
			shared.Close()

			ctx, lease, err := b.Acquire(t.Context(), tc.mode)
			if err != nil {
				t.Fatal(err)
			}
			defer lease.Close()
			if got := b.Stats(); got.Reserved != tc.initial {
				t.Fatalf("initial charge: %+v", got)
			}
			if err := lease.Charge(ctx, limit+1); err != nil {
				t.Fatal(err)
			}
			if err := lease.Charge(ctx, 2); err != nil {
				t.Fatal(err)
			}
			lease.Release(1)
			if got := b.Stats(); got.Reserved != limit || got.Peak != limit || got.Overflow != 2 || got.Oversized != 1 {
				t.Fatalf("after growth and partial release: %+v", got)
			}
			if err := lease.Retain(ctx, limit-1); err != nil {
				t.Fatal(err)
			}
			if got := b.Stats(); got.Reserved != max(tc.initial, limit-1) || got.Overflow != 0 || got.Oversized != 1 {
				t.Fatalf("after replacing the working set: %+v", got)
			}
			lease.Close()
			if got := b.Stats(); got.Reserved != 0 || got.Overflow != 0 || got.Waiting != 0 {
				t.Fatalf("after close: %+v", got)
			}
		})
	}
}

func TestBudgetGrowthWaitsForWriter(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := New(3 * initialBytes)
		ctx, writer, err := b.Acquire(t.Context(), Shared)
		if err != nil {
			t.Fatal(err)
		}
		defer writer.Close()
		if err := writer.Charge(ctx, 2*initialBytes); err != nil {
			t.Fatal(err)
		}
		writer.Finish()

		ctx, reader, err := b.Acquire(t.Context(), Exclusive)
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Close()
		canceled, cancel := context.WithCancel(ctx)
		result := make(chan error, 1)
		go func() { result <- reader.Charge(canceled, b.limit+1) }()
		synctest.Wait()
		if got := b.Stats(); got.Reserved != got.Limit || len(result) != 0 {
			t.Fatalf("growth did not wait for writer: %+v", got)
		}
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("growth cancellation: %v", err)
		}

		go func() { result <- reader.Charge(ctx, 2*initialBytes) }()
		synctest.Wait()
		writer.Release(initialBytes)
		if err := <-result; err != nil {
			t.Fatal(err)
		}
		reader.Release(initialBytes)
		reader.Finish()
		if got := b.Stats(); got.Reserved != 2*initialBytes || got.Peak != got.Limit {
			t.Fatalf("after growth and release: %+v", got)
		}
	})
}

func TestBudgetReturnsUnusedBytesBeforeWriting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		b := New(2 * initialBytes)
		ctx, lease, err := b.Acquire(t.Context(), Exclusive)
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
		if s := b.Stats(); s.Reserved != initialBytes || s.Waiting != initialBytes {
			t.Fatalf("while encoding: %+v", s)
		}
		lease.Finish()
		if err := <-admitted; err != nil {
			t.Fatal(err)
		}
		if s := b.Stats(); s.Reserved != 32<<10 || s.Waiting != 0 || s.Peak != initialBytes+(32<<10) {
			t.Fatalf("while sending spool: %+v", s)
		}
	})
}
