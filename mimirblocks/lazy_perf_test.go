package mimirblocks

import (
	"testing"
	"testing/synctest"
	"time"
)

// Mimir history waits 1 second after publication before background warming.
func TestPerfLazyWarmDelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cache := &lazyBlocks{ctx: t.Context()}
		cache.warm(&BlockSnapshot{})
		defer cache.stopWarm()
		finished := make(chan struct{})
		go func() {
			cache.wg.Wait()
			close(finished)
		}()
		time.Sleep(time.Second - time.Nanosecond)
		synctest.Wait()
		select {
		case <-finished:
			t.Fatal("warming ran before the one-second delay")
		default:
		}
		time.Sleep(time.Nanosecond)
		synctest.Wait()
		select {
		case <-finished:
		default:
			t.Fatal("warming did not run at the one-second delay")
		}
	})
}
