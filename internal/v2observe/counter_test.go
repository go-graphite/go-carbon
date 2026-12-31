package v2observe

import (
	"math"
	"sync"
	"testing"
)

func TestCounterSaturatesConcurrently(t *testing.T) {
	var c Counter
	c.Add(math.MaxUint64 - 17)
	var group sync.WaitGroup
	for range 8 {
		group.Go(func() {
			for range 8 {
				c.Add(1)
			}
		})
	}
	group.Wait()
	if got := c.Load(); got != math.MaxUint64 {
		t.Fatalf("counter = %d, want saturation", got)
	}
	c.Add(math.MaxUint64)
	if c.Load() != math.MaxUint64 {
		t.Fatal("counter wrapped")
	}
}
