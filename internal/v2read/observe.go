package v2read

import (
	"time"

	"github.com/go-graphite/go-carbon/internal/v2observe"
)

type readCounters struct {
	calls, errors, nanoseconds v2observe.Counter
	hits, misses               v2observe.Counter
}

func (s *readCounters) observe(elapsed time.Duration, err error) {
	s.nanoseconds.Add(uint64(max(0, elapsed)))
	if err != nil {
		s.errors.Add(1)
	}
	s.calls.Add(1)
}

// Observation counts native fetch calls and literal dictionary lookups. A hit
// means the native store owns the name, even when no samples are in range.
type Observation struct {
	Calls, Errors, Nanoseconds, Hits, Misses uint64
}

func (r *Reader) Observation() Observation {
	return Observation{
		Calls: r.reads.calls.Load(), Errors: r.reads.errors.Load(), Nanoseconds: r.reads.nanoseconds.Load(),
		Hits: r.reads.hits.Load(), Misses: r.reads.misses.Load(),
	}
}
