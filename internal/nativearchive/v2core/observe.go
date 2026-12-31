package v2core

import (
	"sync/atomic"
	"time"

	"github.com/go-graphite/go-carbon/internal/v2observe"
)

// Observation contains process-lifetime counters and catalog gauges.
// A concurrent collection can see operations at different stages.
type Observation struct {
	SealAttempts, Seals, SealErrors, SealNanoseconds       uint64
	Flushes, FlushedPoints, FlushedBytes, FlushNanoseconds uint64
	Pending                                                L0Stats
	Rollup                                                 RollupObservation
}

// WriterObservation supplies scrape-safe statistics without pinning the
// owner. Its last sample remains available after the writer closes.
type WriterObservation struct {
	now func() time.Time

	sealAttempts, seals, sealErrors, sealNanoseconds       v2observe.Counter
	flushes, flushedPoints, flushedBytes, flushNanoseconds v2observe.Counter
	pending                                                atomic.Pointer[L0Stats]
	rollup                                                 RollupObservation
}

func newWriterObservation(view *ownerView, now func() time.Time) *WriterObservation {
	o := &WriterObservation{now: now, rollup: observeRollups(view)}
	pending := view.l0Stats
	o.pending.Store(&pending)
	return o
}

// Snapshot reads atomics and the fixed rollup state recovered at open.
func (o *WriterObservation) Snapshot() Observation {
	return Observation{
		SealAttempts: o.sealAttempts.Load(), Seals: o.seals.Load(),
		SealErrors: o.sealErrors.Load(), SealNanoseconds: o.sealNanoseconds.Load(),
		Flushes: o.flushes.Load(), FlushedPoints: o.flushedPoints.Load(),
		FlushedBytes: o.flushedBytes.Load(), FlushNanoseconds: o.flushNanoseconds.Load(),
		Pending: *o.pending.Load(), Rollup: o.rollup,
	}
}

func (o *WriterObservation) startSeal() func(error) {
	o.sealAttempts.Add(1)
	started := o.now()
	return func(err error) {
		o.sealNanoseconds.Add(uint64(max(0, o.now().Sub(started))))
		if err != nil {
			o.sealErrors.Add(1)
		}
	}
}

func (o *WriterObservation) flush(started time.Time, segment l0Segment, err error) {
	o.flushNanoseconds.Add(uint64(max(0, o.now().Sub(started))))
	if err == nil {
		o.flushes.Add(1)
		o.flushedPoints.Add(uint64(segment.Rows))
		o.flushedBytes.Add(uint64(segment.Bytes))
	}
}
