package persister

// MigrationMetrics reports conversion and reclaim counters without entering
// the conversion semaphore or waiting for the reclaimer to start or stop.
func (p *Whisper) MigrationMetrics() (out struct {
	IOUsed, IOSlots int
	ReclaimQueued   int64
	Reclaim         DeferredReclaimStats
}, ok bool) {
	out.IOUsed, out.IOSlots = int(p.conversionIO.used.Load()), int(p.conversionIO.limit.Load())
	if r := p.reclaimer(); r != nil {
		out.ReclaimQueued = r.queued.Load()
		out.Reclaim = r.stats()
	}
	return out, true
}
