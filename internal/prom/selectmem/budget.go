// Package selectmem accounts for memory retained while serving Prometheus Selects.
package selectmem

import (
	"container/list"
	"context"
	"errors"
	"math"
	"sync"
	"unsafe"
)

const (
	initialBytes = 1 << 20
	quantum      = 64 << 10
)

// ErrRetry indicates that a Select must drop its current working set and
// reenter the queue for an exclusive reservation before producing a response.
var ErrRetry = errors.New("select memory reservation requires exclusive admission")

// Budget admits Selects to a common byte envelope. A request can grow while
// running, but it never waits while holding a partial reservation.
type Budget struct {
	mu        sync.Mutex
	limit     int64
	reserved  int64
	peak      int64
	overflow  int64
	oversized uint64
	exclusive uint64
	streamed  uint64
	queue     list.List
}

type Stats struct {
	Limit, Reserved, Waiting, Peak, Overflow int64
	Oversized, Exclusive, Streamed           uint64
}

func New(limit int64) *Budget {
	if limit <= 0 {
		return nil
	}
	return &Budget{limit: limit}
}

func (b *Budget) Stats() Stats {
	b.mu.Lock()
	defer b.mu.Unlock()
	var waiting int64
	for el := b.queue.Front(); el != nil; el = el.Next() {
		n := el.Value.(waiter).lease.reserved
		waiting += min(n, math.MaxInt64-waiting)
	}
	return Stats{
		Limit: b.limit, Reserved: b.reserved, Waiting: waiting,
		Peak: b.peak, Overflow: b.overflow, Oversized: b.oversized,
		Exclusive: b.exclusive, Streamed: b.streamed,
	}
}

// Mode chooses the initial reservation and whether it may overflow.
type Mode uint8

const (
	Shared Mode = iota
	Bounded
	Exclusive
)

type waiter struct {
	lease *Lease
	ready chan struct{}
}

// Lease owns a reservation until Close. Its working set may be shared by read
// workers, which must finish before the handler closes the lease.
type Lease struct {
	budget    *Budget
	base      int64
	reserved  int64
	used      int64
	mode      Mode
	oversized bool
}

type leaseKey struct{}

func From(ctx context.Context) *Lease {
	lease, _ := ctx.Value(leaseKey{}).(*Lease)
	return lease
}

func (b *Budget) Acquire(ctx context.Context, mode Mode) (context.Context, *Lease, error) {
	if err := ctx.Err(); err != nil {
		return ctx, nil, err
	}
	n := min(b.limit, int64(initialBytes))
	if mode != Shared {
		n = b.limit
	}
	l := &Lease{budget: b, base: n, reserved: n, mode: mode}
	b.mu.Lock()
	if b.queue.Len() == 0 && n <= b.limit-b.reserved {
		b.grant(l)
		b.mu.Unlock()
		return context.WithValue(ctx, leaseKey{}, l), l, nil
	}
	w := waiter{lease: l, ready: make(chan struct{})}
	el := b.queue.PushBack(w)
	b.mu.Unlock()

	select {
	case <-w.ready:
	case <-ctx.Done():
	}
	b.mu.Lock()
	select {
	case <-w.ready:
		// If cancellation raced the grant, return those bytes to the queue.
		if err := ctx.Err(); err != nil {
			b.reserved -= n
			b.admit()
			b.mu.Unlock()
			return ctx, nil, err
		}
	default:
		b.queue.Remove(el)
		b.admit()
		b.mu.Unlock()
		return ctx, nil, ctx.Err()
	}
	b.mu.Unlock()
	return context.WithValue(ctx, leaseKey{}, l), l, nil
}

func (b *Budget) reserve(n int64) {
	b.reserved += n
	b.peak = max(b.peak, b.reserved)
}

func (b *Budget) grant(l *Lease) {
	b.reserve(l.reserved)
	if l.mode == Exclusive {
		b.exclusive++
	}
}

func (b *Budget) RecordStream() {
	b.mu.Lock()
	b.streamed++
	b.mu.Unlock()
}

func (b *Budget) admit() {
	for el := b.queue.Front(); el != nil; el = b.queue.Front() {
		w := el.Value.(waiter)
		n := w.lease.reserved
		if n > b.limit-b.reserved {
			return
		}
		b.queue.Remove(el)
		b.grant(w.lease)
		close(w.ready)
	}
}

// Charge reserves working-set bytes before retaining data. A nil lease leaves
// the ordinary Select path unmetered. Only a sole holder can exceed the
// envelope, since the current complete-response path cannot flush early.
func (l *Lease) Charge(ctx context.Context, n int64) error {
	if l == nil || n == 0 {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	b := l.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	used := l.used + n
	if used > l.reserved {
		need := used - l.reserved
		switch {
		case used > b.limit:
			if l.mode != Exclusive {
				return ErrRetry
			}
			need = b.limit - l.reserved
			if !l.oversized {
				l.oversized = true
				b.oversized++
			}
		case need > b.limit-b.reserved:
			return ErrRetry
		default:
			// Amortize small releases and avoid taking more than is free.
			need = min(max(need, quantum), b.limit-b.reserved)
		}
		l.reserved += need
		b.reserve(need)
	}
	l.used = used
	if l.mode == Exclusive {
		b.overflow = max(0, l.used-b.limit)
	}
	return nil
}

// Release returns scratch charges after the last reference is dropped.
func (l *Lease) Release(n int64) {
	if l == nil || n == 0 {
		return
	}
	b := l.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	l.used -= n
	if l.mode != Shared {
		if l.mode == Exclusive {
			b.overflow = max(0, l.used-b.limit)
		}
		return
	}
	if give := l.reserved - max(l.base, l.used); give >= quantum {
		l.reserved -= give
		b.reserved -= give
		b.admit()
	}
}

// FinishBounded returns unused bytes once the bounded iterator and encoder
// have finished. The lease still owns the scratch needed to send the spool.
func (l *Lease) FinishBounded() {
	b := l.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	if l.mode != Bounded || l.reserved == 0 {
		return
	}
	keep := max(1, l.used)
	b.reserved -= l.reserved - keep
	l.reserved = keep
	b.admit()
}

func (l *Lease) Close() {
	if l == nil {
		return
	}
	b := l.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	if l.reserved == 0 {
		return
	}
	if l.mode == Exclusive {
		b.overflow = 0
	}
	b.reserved -= l.reserved
	l.reserved = 0
	b.admit()
}

// Grow accounts for both arrays while a tracked backing slice is copied.
// Callers release the final capacity when temporary storage is discarded.
func Grow[T any](ctx context.Context, lease *Lease, dst *[]T, additional int) error {
	if lease == nil || additional <= cap(*dst)-len(*dst) {
		return nil
	}
	var zero T
	size := int64(unsafe.Sizeof(zero))
	n := max(len(*dst)+additional, 2*cap(*dst), 4)
	if err := lease.Charge(ctx, int64(n)*size); err != nil {
		return err
	}
	grown := make([]T, len(*dst), n)
	copy(grown, *dst)
	previous := cap(*dst)
	*dst = grown
	lease.Release(int64(previous) * size)
	return nil
}
