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

// ErrRetry indicates that a Select must drop its working set and retry as
// the only reader before producing a response.
var ErrRetry = errors.New("select memory reservation requires exclusive admission")

// Budget admits Selects to a common byte envelope. A reader can wait for
// bytes from writers, which no longer grow, without a hold-and-wait cycle.
type Budget struct {
	mu        sync.Mutex
	limit     int64
	reserved  int64
	writing   int64
	readers   int
	sole      bool
	changed   chan struct{}
	peak      int64
	oversized uint64
	exclusive uint64
	streamed  uint64
	queue     list.List
}

// Stats reports reservations within the limit and any live excess separately.
// Reserved plus Overflow is the total charge.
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
		Limit: b.limit, Reserved: min(b.limit, b.reserved), Waiting: waiting,
		Peak: min(b.limit, b.peak), Overflow: max(0, b.reserved-b.limit),
		Oversized: b.oversized, Exclusive: b.exclusive, Streamed: b.streamed,
	}
}

// Mode chooses whether a read can share its workspace.
type Mode uint8

const (
	Shared Mode = iota
	// Exclusive retries a metered read without competing readers.
	Exclusive
	// Unmetered isolates readers whose working sets are not fully instrumented.
	Unmetered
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
	writing   bool
	closed    bool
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
	n := min(int64(initialBytes), max(1, b.limit/2))
	if mode == Unmetered {
		n = b.limit
	}
	l := &Lease{budget: b, base: n, reserved: n, mode: mode}
	b.mu.Lock()
	if b.queue.Len() == 0 && b.canGrant(l) {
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
			l.close()
			b.wakeGrowth()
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

func (b *Budget) canGrant(l *Lease) bool {
	return !b.sole && (l.mode == Shared || b.readers == 0) && l.reserved <= b.limit-b.reserved
}

func (b *Budget) grant(l *Lease) {
	b.reserve(l.reserved)
	b.readers++
	if l.mode != Shared {
		b.sole = true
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
		if !b.canGrant(w.lease) {
			return
		}
		b.queue.Remove(el)
		b.grant(w.lease)
		close(w.ready)
	}
}

// wakeGrowth notifies readers blocked on memory held by writers. Allocate a
// channel only when a growth actually has to wait.
func (b *Budget) wakeGrowth() {
	if b.changed != nil {
		close(b.changed)
		b.changed = nil
	}
}

// Charge reserves working-set bytes before retaining data. A nil lease leaves
// the ordinary Select path unmetered.
func (l *Lease) Charge(ctx context.Context, n int64) error {
	if l == nil || n == 0 {
		return nil
	}
	b := l.budget
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		b.mu.Lock()
		used := l.used + n
		need := used - l.reserved
		free := b.limit - b.reserved
		oversized := used > b.limit
		if oversized && l.mode != Shared {
			// A sole reader can exceed the limit once earlier writers
			// have released their reservations. Charge the exact excess.
			if b.writing == 0 {
				free = need
			}
		} else if need > free+b.writing {
			// Writers cannot free enough. Unwind and retry without other
			// readers, including when this working set alone needs overflow.
			b.mu.Unlock()
			return ErrRetry
		}
		if need <= free {
			if need > 0 {
				need = min(max(need, quantum), free)
				l.reserved += need
				b.reserve(need)
			}
			l.used = used
			if oversized && !l.oversized {
				l.oversized = true
				b.oversized++
			}
			b.mu.Unlock()
			return nil
		}

		if b.changed == nil {
			b.changed = make(chan struct{})
		}
		changed := b.changed
		b.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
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
	l.trim()
}

func (l *Lease) trim() {
	b := l.budget
	// Report live overflow exactly, including releases smaller than a quantum.
	if give := l.reserved - max(l.base, l.used); give >= quantum || give > 0 && l.reserved > b.limit {
		l.give(give)
		b.wakeGrowth()
		b.admit()
	}
}

func (l *Lease) give(n int64) {
	l.reserved -= n
	l.budget.reserved -= n
	if l.writing {
		l.budget.writing -= n
	}
}

// Retain replaces the read charge with the known footprint of a newly built
// response after the materialized input has been discarded and workers joined.
func (l *Lease) Retain(ctx context.Context, bytes int64) error {
	if l == nil {
		return nil
	}
	b := l.budget
	b.mu.Lock()
	n := bytes - l.used
	if n <= 0 {
		l.used = bytes
		if l.reserved > b.limit {
			l.trim()
		}
	}
	b.mu.Unlock()
	if n > 0 {
		return l.Charge(ctx, n)
	}
	return nil
}

// Finish drops unused capacity and lets the next read start while this
// response is written. The writer may release bytes but must not grow.
func (l *Lease) Finish() {
	if l == nil {
		return
	}
	b := l.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	l.base = 0
	l.give(l.reserved - l.used)
	b.readers--
	if l.mode != Shared {
		b.sole = false
	}
	l.writing = true
	b.writing += l.reserved
	b.wakeGrowth()
	b.admit()
}

func (l *Lease) Close() {
	if l == nil {
		return
	}
	b := l.budget
	b.mu.Lock()
	defer b.mu.Unlock()
	if !l.closed {
		l.close()
		b.wakeGrowth()
		b.admit()
	}
}

func (l *Lease) close() {
	l.give(l.reserved)
	if !l.writing {
		l.budget.readers--
		if l.mode != Shared {
			l.budget.sole = false
		}
	}
	l.closed = true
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
