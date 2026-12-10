package cache

import (
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-graphite/go-carbon/internal/phasecpu"
)

// Both lanes are finite snapshots and can share names with a later plan.
type queuePlan struct {
	ordinary  chan string
	rich      chan string
	richFirst bool
}

func (p queuePlan) len() int { return len(p.ordinary) + len(p.rich) }
func (p queuePlan) cap() int { return cap(p.ordinary) + cap(p.rich) }

type WriteoutQueue struct {
	sync.RWMutex
	cache *Cache

	queue queuePlan
	// Retain one finite plan across refreshes so a busy warm prefix cannot
	// indefinitely discard its tail, including name-ordered recovery drains.
	retained         queuePlan
	turn             atomic.Uint64
	refreshAt        time.Time
	refreshRemaining int
	rebuild          func(abort chan bool) chan bool // return chan waiting for complete
	wake             chan struct{}
	// Nonnegative nanoseconds relative to epoch, plus one (zero means unset).
	wakeAt atomic.Int64
	epoch  time.Time
}

func NewWriteoutQueue(cache *Cache) *WriteoutQueue {
	q := &WriteoutQueue{
		cache: cache,
		wake:  make(chan struct{}, 1),
		epoch: time.Now(),
	}
	q.rebuild = q.makeRebuildCallback(time.Now(), time.Time{})
	return q
}

// notifyAt coalesces arrivals into one shared wake-up. Sparse arrivals only
// advance the timer; they do not cause repeated full-cache scans.
func (q *WriteoutQueue) notifyAt(deadline time.Time) {
	// Paused startup deadlines saturate Sub at MaxInt64. Reserve the extra
	// nanosecond before adding one; a wrapped hint suppresses future wake-ups.
	next := max(0, min(deadline.Sub(q.epoch).Nanoseconds(), int64(1<<63-2))) + 1
	for {
		old := q.wakeAt.Load()
		if old != 0 && old <= next {
			return
		}
		if q.wakeAt.CompareAndSwap(old, next) {
			select {
			case q.wake <- struct{}{}:
			default:
			}
			return
		}
	}
}

func (q *WriteoutQueue) makeRebuildCallback(nextRebuildTime, notBefore time.Time) func(chan bool) chan bool {
	var nextRebuildOnce sync.Once
	nextRebuildComplete := make(chan bool)

	nextRebuild := func(abort chan bool) chan bool {
		// next rebuild
		nextRebuildOnce.Do(func() {
			go func() {
				q.waitForRebuild(nextRebuildTime, notBefore, abort)
				if !q.updateAdmitted(abort) {
					// A stopped consumer must not leave a completed callback
					// installed: the same cache can serve a new persister.
					now := time.Now()
					q.Lock()
					q.refreshAt = now
					q.rebuild = q.makeRebuildCallback(now, now)
					q.Unlock()
				}
				close(nextRebuildComplete)
			}()
		})

		return nextRebuildComplete
	}

	return nextRebuild
}

func (q *WriteoutQueue) waitForRebuild(next, notBefore time.Time, abort chan bool) {
	var timer *time.Timer
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		deadline := next
		if hint := q.wakeAt.Load(); hint != 0 {
			wake := q.epoch.Add(time.Duration(hint - 1))
			if deadline.IsZero() || wake.Before(deadline) {
				deadline = wake
			}
		}
		var tick <-chan time.Time
		if !deadline.IsZero() {
			if deadline.Before(notBefore) {
				deadline = notBefore
			}
			delay := time.Until(deadline)
			if delay <= 0 {
				return
			}
			if timer == nil {
				timer = time.NewTimer(delay)
			} else {
				timer.Reset(delay)
			}
			tick = timer.C
		}
		select {
		case <-tick:
			return
		case <-abort:
			return
		case <-q.wake:
			if timer != nil {
				timer.Stop()
			}
		}
	}
}

func (q *WriteoutQueue) update() {
	phasecpu.Set(phasecpu.WriteoutQueue)
	defer phasecpu.Set(phasecpu.Other)
	// Clear hints before scanning so concurrent arrivals cannot lose a wake-up.
	q.wakeAt.Store(0)
	started := time.Now()
	queue, next := q.cache.makeQueuePlan(started, true)
	notBefore := time.Now().Add(100 * time.Millisecond)
	if queue.cap() != 0 || !q.cache.settings.Load().(*cacheSettings).batching() {
		next = notBefore
	}

	q.Lock()
	if q.retained.len() == 0 {
		q.retained = q.queue
	}
	q.queue = queue
	q.refreshAt = time.Time{}
	q.refreshRemaining = 0
	if queue.cap() != 0 {
		// Begin the next scan while this whole plan can still feed workers.
		// Waiting a scan duration or half a queue can exhaust a fast consumer
		// before a catalog-sized replacement is ready. The 100ms debounce
		// still bounds rebuild frequency, including tiny caches.
		q.refreshAt = notBefore
		q.refreshRemaining = queue.cap()
	}
	q.cache.queueChannelBytes.Store(int64(queue.cap()+q.retained.cap()) * 16)
	q.rebuild = q.makeRebuildCallback(next, notBefore)
	q.Unlock()
}

func (q *WriteoutQueue) get(abort chan bool) string {
QueueLoop:
	for {
		select {
		case <-abort:
			return ""
		default:
		}
		q.RLock()
		queue := q.queue
		retained := q.retained
		rebuild := q.rebuild
		refreshAt := q.refreshAt
		refreshRemaining := q.refreshRemaining
		q.RUnlock()
		if !refreshAt.IsZero() && queue.len() <= refreshRemaining && !time.Now().Before(refreshAt) {
			select {
			case <-rebuild(abort):
				continue QueueLoop
			default:
				// Rebuild in parallel while consuming the old eligible names.
				// A slow catalog-sized scan must not empty the writer pool.
			}
		}

		if metric := q.takeReady(queue, retained); metric != "" {
			return metric
		}
		select {
		case <-abort:
			return ""
		default:
			// queue is empty, create new
			select {
			case <-rebuild(abort):
				// wait for rebuild
				continue QueueLoop
			case <-abort:
				return ""
			}
		}
	}
}

func (q *WriteoutQueue) Get(abort chan bool) string { // skipcq: RVV-B0001
	return q.get(abort)
}

// DebugState reports bounded queue diagnostics without visiting metric names.
func (q *WriteoutQueue) DebugState() string {
	q.RLock()
	defer q.RUnlock()
	return fmt.Sprintf("planned=%d retained=%d refresh=%s wake=%d", q.queue.len(), q.retained.len(), q.refreshAt, q.wakeAt.Load())
}

// TryGet takes an already queued, ready metric without waiting for a rebuild.
// Persister workers use it to fill a commit from work that is available now.
func (q *WriteoutQueue) TryGet() string {
	q.RLock()
	queue, retained := q.queue, q.retained
	q.RUnlock()
	return q.takeReady(queue, retained)
}

// Choose the lane across both snapshots before falling back to the other
// lane. Otherwise a retained plan full of thin batches can consume the rich
// slots of a newer plan. Both lanes give the retained plan dedicated turns,
// so refreshes cannot hide its tail.
func (q *WriteoutQueue) takeReady(queue, retained queuePlan) string {
	hasRich := len(queue.rich) != 0 || len(retained.rich) != 0
	var turn uint64
	if hasRich || len(retained.ordinary) != 0 {
		turn = q.turn.Add(1)
	}
	richTurn, ordinaryTurn := turn/restartRichEvery, turn
	preferRich := turn%restartRichEvery == 0
	if hasRich && queue.richFirst {
		// Capture needs more points per write even while thin work remains.
		// Alternate the preferred snapshot on the reserved ordinary turns.
		preferRich = !preferRich
		richTurn, ordinaryTurn = turn, turn/restartRichEvery
	}
	if hasRich && preferRich {
		if metric := q.takeReadyLane(queue.rich, retained.rich, richTurn, restartRichMinPoints); metric != "" {
			return metric
		}
		hasRich = false // Both rich snapshots were exhausted.
	}
	if metric := q.takeReadyLane(queue.ordinary, retained.ordinary, ordinaryTurn, 0); metric != "" {
		return metric
	}
	if hasRich {
		return q.takeReadyLane(queue.rich, retained.rich, richTurn, restartRichMinPoints)
	}
	return ""
}

func (q *WriteoutQueue) takeReadyLane(active, retained chan string, turn uint64, minPoints int) string {
	if len(retained) > 0 && turn&1 == 0 {
		active, retained = retained, active
	}
NextPlan:
	for _, plan := range [2]chan string{active, retained} {
		for {
			select {
			case metric := <-plan:
				if q.cache.writeoutReady(metric, minPoints) {
					return metric
				}
			default:
				continue NextPlan
			}
		}
	}
	return ""
}

// Warm-first refreshes expose newly warm work while the retained plan makes
// bounded progress through older cold work. Reservations exclude names already
// in the persister pipeline across both snapshots.
func (q *WriteoutQueue) updateAdmitted(abort chan bool) bool {
	select {
	case <-abort:
		return false
	default:
	}
	active, begin, end := q.cache.restartScheduling()
	if active && begin != nil {
		if !begin(abort) {
			return false
		}
		if end != nil {
			defer end()
		}
	}
	select {
	case <-abort:
		return false
	default:
	}
	q.update()
	return true
}
