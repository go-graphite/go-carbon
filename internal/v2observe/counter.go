// Package v2observe provides process-lifetime counters for the native store.
package v2observe

import (
	"math"
	"sync/atomic"
)

// Counter saturates until restart. A wrap must not look like a process reset.
type Counter struct {
	value atomic.Uint64
}

func (c *Counter) Add(n uint64) {
	for old := c.value.Load(); ; old = c.value.Load() {
		if c.value.CompareAndSwap(old, old+min(n, math.MaxUint64-old)) {
			return
		}
	}
}

func (c *Counter) Load() uint64 { return c.value.Load() }
