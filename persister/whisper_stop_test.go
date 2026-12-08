package persister

import (
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/helper/qa"
	"github.com/go-graphite/go-carbon/points"
	"github.com/stretchr/testify/assert"
)

func makeRecvPopFromChan(ch chan *points.Points) (func(chan bool) string, func(string) (*points.Points, bool)) {
	cache := make(map[string]*points.Points)
	var m sync.Mutex

	recv := func(abort chan bool) string {
		select {
		case <-abort:
			return ""
		case p := <-ch:
			m.Lock()
			cache[p.Metric] = p
			m.Unlock()
			return p.Metric
		}
	}

	pop := func(metric string) (*points.Points, bool) {
		m.Lock()
		p, exists := cache[metric]
		if exists {
			delete(cache, metric)
		}
		m.Unlock()
		return p, exists
	}
	return recv, pop
}

func TestGracefullyStop(t *testing.T) {
	assert := assert.New(t)

	do := func(maxUpdatesPerSecond int, workers int) {
		ch := make(chan *points.Points, 1000)

		qa.Root(t, func(root string) {
			recv, pop := makeRecvPopFromChan(ch)
			p := NewWhisper(root, nil, nil, recv, pop, nil, nil)
			p.SetWorkers(workers)

			storeWait := make(chan bool)
			storeStarted := make(chan struct{}, workers)
			var storeCount uint32

			p.mockStore = func() (StoreFunc, func()) {
				return func(metric string) {
					pop(metric)
					select {
					case storeStarted <- struct{}{}:
					default:
					}
					<-storeWait
					atomic.AddUint32(&storeCount, 1)
				}, nil
			}

			var sentCount int

			p.Start()

		SEND_LOOP:
			for {
				select {
				case ch <- points.NowPoint(fmt.Sprintf("%d", sentCount), float64(sentCount)):
					sentCount++
				default:
					break SEND_LOOP
				}
			}

			for range workers {
				<-storeStarted
			}
			close(storeWait)

			p.Stop()

			storeCount += uint32(len(ch))
			assert.Equal(sentCount, int(storeCount), "maxUpdatesPerSecond: %d, workers: %d", maxUpdatesPerSecond, workers)

		})
	}

	startGoroutineNum := runtime.NumGoroutine()
	for i := 0; i < 5; i++ {
		for _, maxUpdatesPerSecond := range []int{0, 4000} {
			for _, workers := range []int{1, 4} {
				do(maxUpdatesPerSecond, workers)
			}
		}
	}
	endGoroutineNum := runtime.NumGoroutine()
	// GC worker etc
	assert.InDelta(startGoroutineNum, endGoroutineNum, 2)
}

func TestStopEmptyThrottledPersister(t *testing.T) {
	// Test bug: not stopped without traffic

	assert := assert.New(t)
	for _, maxUpdatesPerSecond := range []int{0, 4000} {
		for _, workers := range []int{1, 4} {
			qa.Root(t, func(root string) {

				ch := make(chan *points.Points, 10)
				recv, pop := makeRecvPopFromChan(ch)
				var started sync.WaitGroup
				started.Add(workers)
				p := NewWhisper(root, nil, nil, func(abort chan bool) string {
					started.Done()
					return recv(abort)
				}, pop, nil, nil)
				p.SetWorkers(workers)

				p.mockStore = func() (StoreFunc, func()) {
					return func(string) {}, nil
				}

				p.Start()
				started.Wait()

				start := time.Now()
				p.Stop()
				worktime := time.Now().Sub(start) //nolint:gosimple

				assert.True(worktime.Seconds() < 1, "maxUpdatesPerSecond: %d, workers: %d", maxUpdatesPerSecond, workers)
			})
		}
	}
}

func TestBackloggedLiftsUpdateRateLimit(t *testing.T) {
	for _, backlogged := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			ch := make(chan *points.Points, 100)
			recv, pop := makeRecvPopFromChan(ch)
			p := NewWhisper("", nil, nil, recv, pop, nil, nil)
			p.SetWorkers(2)
			p.SetMaxUpdatesPerSecond(1)
			var lifted atomic.Bool
			lifted.Store(backlogged)
			p.SetBacklogged(lifted.Load)
			var stored atomic.Int32
			completed := make(chan struct{})
			p.mockStore = func() (StoreFunc, func()) {
				return func(metric string) {
					pop(metric)
					if stored.Add(1) == 50 {
						close(completed)
					}
				}, nil
			}
			for i := 0; i < 50; i++ {
				ch <- points.NowPoint(fmt.Sprintf("m%d", i), 1)
			}
			if err := p.Start(); err != nil {
				t.Fatal(err)
			}
			timer := time.NewTimer(2 * time.Second)
			select {
			case <-completed:
			case <-timer.C:
			}
			timer.Stop()
			p.Stop() // must not hang while backlogged
			got := stored.Load()
			if backlogged && got != 50 {
				t.Fatalf("backlogged persister stored %d of 50 metrics", got)
			}
			if !backlogged && got > 4 {
				t.Fatalf("rate-limited persister stored %d metrics in 2s at 1/s", got)
			}
		})
	}
}
