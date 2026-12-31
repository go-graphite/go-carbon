package cache

import (
	"bytes"

	"github.com/go-graphite/go-carbon/points"
)

const lookupBatchSize = 64

// AddPointBatch borrows names and data until it returns. Points are admitted in
// input order through the ordinary cache insert paths.
func (c *Cache) AddPointBatch(names [][]byte, data []points.Point) {
	if len(names) != len(data) {
		panic("cache: point batch length mismatch")
	}
	for len(data) > 0 {
		n := min(len(data), lookupBatchSize)
		// Coalesce a leading run even when another batch follows it.
		run := 1
		for run < n && bytes.Equal(names[0], names[run]) {
			run++
		}
		switch {
		case run > 1:
			n = run
			c.AddPoints(names[0], data[:n])
		case n == 1:
			c.AddPoint(names[0], data[0].Value, data[0].Timestamp)
		default:
			c.addPointBatch(names[:n], data[:n])
		}
		names, data = names[n:], data[n:]
	}
}

func (c *Cache) addPointBatch(names [][]byte, data []points.Point) {
	for i := 0; i < len(names); {
		name := names[i]
		end := i + 1
		for end < len(names) && bytes.Equal(names[end], name) {
			end++
		}
		if end == i+1 {
			// Let AddPoint do the exact lookup under its admission lock.
			c.AddPoint(name, data[i].Value, data[i].Timestamp)
		} else {
			c.AddPoints(name, data[i:end])
		}
		i = end
	}
}
