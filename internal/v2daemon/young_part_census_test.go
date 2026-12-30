package v2daemon

import (
	"sync"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/v2part"
)

type youngPartAge struct {
	written time.Time
	age     time.Duration
	bytes   uint64
	cohort  bool
}

type youngPartCensus struct {
	mu       sync.Mutex
	from, to int64
	first    map[v2part.Digest]youngPartAge
	fanins   [17]int
	mixed    int
}

func newYoungPartCensus(from int64, seals int) *youngPartCensus {
	return &youngPartCensus{from: from, to: from + int64(10*seals), first: make(map[v2part.Digest]youngPartAge)}
}

func (c *youngPartCensus) observe(output v2part.Descriptor, inputs []v2part.Descriptor) {
	now := time.Now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(inputs) == 0 {
		clock := output.Coverage.MinClock
		c.first[output.SHA256] = youngPartAge{written: now, bytes: output.Bytes, cohort: clock >= c.from && clock < c.to}
		return
	}
	young := 0
	for _, d := range inputs {
		if p, ok := c.first[d.SHA256]; ok {
			young++
			if p.age == 0 {
				p.age = now.Sub(p.written)
				c.first[d.SHA256] = p
			}
		}
	}
	if young == len(inputs) && young < len(c.fanins) {
		c.fanins[young]++
	} else if young > 0 {
		c.mixed++
	}
}

func (c *youngPartCensus) report(b *testing.B) {
	b.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, seconds := range []int{30, 60, 90, 120, 150} {
		var cohort, merged int
		var cohortBytes, mergedBytes uint64
		for _, p := range c.first {
			if !p.cohort {
				continue
			}
			cohort++
			cohortBytes += p.bytes
			if p.age > 0 && p.age <= time.Duration(seconds)*time.Second {
				merged++
				mergedBytes += p.bytes
			}
		}
		if cohort == 0 {
			b.Fatal("empty age cohort")
		}
		b.Logf("first_seal_age_s<=%d parts=%d/%d bytes=%d/%d", seconds, merged, cohort, mergedBytes, cohortBytes)
	}
	b.Logf("all-first merge fan-ins [index=count of inputs]: %v; mixed: %d", c.fanins, c.mixed)
}
