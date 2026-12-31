package cache

import (
	"fmt"
	"math"
	"time"
)

func (s *cacheSettings) batching() bool {
	return s.writeoutMinPoints > 0 && s.writeoutMaxDelay > 0
}

// SetWriteoutBatching delays small writes until minPoints or maxDelay since
// their first arrival. Both zero disables batching. Existing untracked arrivals
// remain immediately eligible when batching is enabled at runtime.
func (c *Cache) SetWriteoutBatching(minPoints int, maxDelay time.Duration) error {
	if minPoints < 0 || maxDelay < 0 || (minPoints == 0) != (maxDelay == 0) {
		return fmt.Errorf("writeout-min-points and writeout-max-delay must both be positive or both zero")
	}
	s := *c.settings.Load().(*cacheSettings)
	s.writeoutMinPoints, s.writeoutMaxDelay = minPoints, maxDelay
	c.settings.Store(&s)
	c.writeoutQueue.notifyAt(time.Now())
	return nil
}

// SetWriteoutSpread shortens each metric's writeout-min-points and max delay
// by a stable fraction of up to spread. Metrics that start batching together,
// as after a restart, otherwise reach the threshold or the deadline together
// and stay in one synchronized write wave per cycle; with a spread their
// cycles differ and drift apart. A metric's threshold and delay stay within
// [1-spread, 1] times the configured ones. Zero disables it. Reloadable, for
// cached items too.
func (c *Cache) SetWriteoutSpread(spread float64) error {
	if !(spread >= 0 && spread <= maxWriteoutSpread) {
		return fmt.Errorf("writeout-max-delay-spread must be within [0, %g]", maxWriteoutSpread)
	}
	s := *c.settings.Load().(*cacheSettings)
	s.writeoutSpread = spread
	c.settings.Store(&s)
	c.writeoutQueue.notifyAt(time.Now())
	return nil
}

const maxWriteoutSpread = 0.5

// SetWriteoutStartupSpread gives metrics starting together independent first
// deadlines across their usual spread periods. Unlike the ordinary point
// threshold, a startup window always waits for its phase, including when
// restored points already fill a batch. Pressure still bypasses batching.
// Only arrivals before a metric's first slot are shortened; later batches
// retain their usual thresholds and delays, without a metric history table.
// Reloadable; enabling starts with the next eligible arrival, once per cache.
func (c *Cache) SetWriteoutStartupSpread(on bool) {
	s := *c.settings.Load().(*cacheSettings)
	s.writeoutStartupSpread = on
	c.settings.Store(&s)
	c.writeoutQueue.notifyAt(time.Now())
}

// spreadStartup changes only a new, batchable item's first window. A shared
// epoch prevents every later batch getting another short window. Start it
// lazily: urgent log replay or handoff may run long before live input opens.
// The mixed sparse share is independent of the ordinary period's spread;
// using that spread for both phase and period makes the waves converge again.
func (c *Cache) spreadStartup(values *item, s *cacheSettings, now time.Time, held bool) {
	if !s.writeoutPhase.IsZero() {
		// Retain real arrival age; the stable phase supplies the first window too.
		values.setFlag(itemStartup, false)
		return
	}
	if clock := s.startupWriteout; clock != nil {
		if held {
			// Held work starts draining at release over the full window,
			// independently of the ordinary spread and point threshold.
			values.setFlag(itemSparse, false)
			deadline := clock.at.Add(time.Duration(float64(s.writeoutMaxDelay) * float64(values.sparseShare()) / (1 << 16)))
			values.firstArrival = deadline.Add(-s.delayFor(values))
			values.setFlag(itemStartup, true)
		}
		// Post-release arrivals keep their normal batching deadlines.
		return
	}
	if !s.writeoutStartupSpread || values.has(itemSparse) {
		return
	}
	epoch := c.startupAt.Load()
	if epoch == nil {
		epoch = new(time.Time)
		*epoch = now
		if !c.startupAt.CompareAndSwap(nil, epoch) {
			epoch = c.startupAt.Load()
		}
	}
	// A concurrent first arrival may have captured now before the winner.
	// Keep its ordinary window rather than extending its maximum delay.
	if now.Before(*epoch) {
		return
	}
	delay := s.delayFor(values)
	deadline := epoch.Add(time.Duration(float64(delay) * float64(values.sparseShare()) / (1 << 16)))
	if now.Before(deadline) {
		values.firstArrival = deadline.Add(-delay)
		values.setFlag(itemStartup, true)
	}
}

// SetWriteoutRestoreSpread makes points restored after a restart wait for a
// writeout deadline spread over the first max delay, by metric, instead of
// being written at once, when they stay durable meanwhile: dump points the
// input log records, and saved checkpoint metrics the read index already held
// (their source is retired only once they are written). Each such metric is
// then written once, with its first live points, rather than at restore and
// again a cycle later. Reloadable; applies to later restores.
func (c *Cache) SetWriteoutRestoreSpread(on bool) {
	s := *c.settings.Load().(*cacheSettings)
	s.writeoutRestoreSpread = on
	c.settings.Store(&s)
}

// restoreArrival is the first arrival that gives a restored item of values a
// writeout deadline in [now, now+writeoutMaxDelay), placed by the metric's
// spread fraction.
func (s *cacheSettings) restoreArrival(values *item, now time.Time) time.Time {
	if !s.writeoutPhase.IsZero() {
		// Legacy dumps have no arrival age. Do not create another full delay
		// on upgrade: normal writer admission bounds their immediate drain.
		return time.Time{}
	}
	at := time.Duration(float64(s.writeoutMaxDelay) * float64(values.spread) / (1 << 16))
	return now.Add(at - s.delayFor(values))
}

// writeoutSpreadFrac is a metric's fixed share of the writeout spread, in
// units of 1/65536, from an FNV-1a hash of its name.
func writeoutSpreadFrac(metric string) uint16 {
	return uint16(writeoutHash(metric) >> 48)
}

// writeoutHash is the FNV-1a hash of metric. Its top 16 bits are the
// metric's spread share; shards are picked by an unrelated hash.
func writeoutHash(metric string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < len(metric); i++ {
		h ^= uint64(metric[i])
		h *= 1099511628211
	}
	return h
}

// sparseSlot derives a metric's sparseLast slot and sparse share from its
// writeoutHash h. FNV-1a's top bits hardly depend on the last byte, so
// names differing only there, such as numbered series, would share a sparse
// share; a final mix spreads them.
func sparseSlot(h uint64) uint32 {
	h ^= h >> 33
	h *= 0xff51afd7ed558ccd
	h ^= h >> 33
	h *= 0xc4ceb9fe1a85ec53
	h ^= h >> 33
	return uint32(h)
}

// sparseShare is the item's fixed place, in units of 1/65536 of
// writeout-max-delay, of its sparse deadline. It reuses the slot's top bits,
// which only tables of more than 65536 slots also index by.
func (values *item) sparseShare() uint16 {
	return uint16(values.slot >> 16)
}

// SetWriteoutSparseSpread spreads sparse metrics' writes over the whole
// writeout-max-delay instead of its last spread share. A metric is sparse
// when the first point of a new cache item is at least writeout-max-delay
// newer than the last point written from it before: it then holds that one
// point for the whole window, so one write costs the same anywhere in it.
// Its deadline is placed at a stable fraction, by name hash, of [0,
// writeout-max-delay) after its arrival. Metrics that report hourly at the
// same minute are otherwise all written within the window's last spread
// share, an hourly burst of updates. A sparse item that gains more than
// sparseMaxPoints points returns to the dense deadline. Dense metrics, whose
// cost is the number of writes, keep their placement. Each shard remembers
// the last written timestamp per hash slot, 16 bytes per cached item, so a
// metric is recognized from its second write after enabling (or a
// restart); slots shared with a denser metric keep it dense. Reloadable;
// disabling releases the tables and returns sparse items to the dense
// deadline.
func (c *Cache) SetWriteoutSparseSpread(on bool) {
	s := *c.settings.Load().(*cacheSettings)
	if s.writeoutSparseSpread == on {
		return
	}
	s.writeoutSparseSpread = on
	c.settings.Store(&s)
	if !on {
		for _, shard := range c.data {
			shard.mu.Lock()
			shard.sparseLast = nil
			c.syncMemoryLocked(shard)
			shard.mu.Unlock()
		}
	}
	c.writeoutQueue.notifyAt(time.Now())
}

// WriteoutSparseSpread reports whether sparse metrics' writes are spread over
// the whole writeout window (see SetWriteoutSparseSpread).
func (c *Cache) WriteoutSparseSpread() bool {
	return c.settings.Load().(*cacheSettings).writeoutSparseSpread
}

// sparseMaxPoints is the most points a sparse item holds before it is
// treated as dense again. A second point can be a resent duplicate.
const sparseMaxPoints = 2

// sparseSlotsPerItem sizes a shard's sparseLast table against its items. A
// sparse metric whose slot a dense one shares is not recognized, so the
// table must be several times larger than the cached items, which are
// mostly dense.
const sparseSlotsPerItem = 4

// sparseSlots returns the shard's sparseLast table, grown for items cached
// items. Called with the shard locked. Growing copies each slot to every slot
// it splits into, so metrics keep their history; the copies only make other
// metrics look denser.
func (shard *Shard) sparseSlots(items int) []uint32 {
	want := max(64, items*sparseSlotsPerItem)
	if len(shard.sparseLast) >= want {
		return shard.sparseLast
	}
	n := 64
	for n < want {
		n <<= 1
	}
	grown := make([]uint32, n)
	if old := shard.sparseLast; len(old) > 0 {
		for i := range grown {
			grown[i] = old[i&(len(old)-1)]
		}
	}
	shard.sparseLast = grown
	return grown
}

// sparseSince reports whether values, a new item whose first point is at
// first, is sparse: the last point written from its slot is at least maxDelay
// older. Called with the shard locked, which holds items cached items.
func (shard *Shard) sparseSince(values *item, first int64, maxDelay time.Duration, items int) bool {
	slots := shard.sparseSlots(items)
	last := slots[values.slot&uint32(len(slots)-1)]
	window := int64((maxDelay + time.Second - 1) / time.Second)
	return last != 0 && first-int64(last) >= window
}

// noteWritten records the last point of values, which is being popped for
// writing, in its slot. Called with the shard locked.
func (shard *Shard) noteWritten(values *item, s *cacheSettings) {
	if !s.writeoutSparseSpread || values.count() == 0 || values.compact.ts <= 0 {
		return
	}
	slots := shard.sparseSlots(shard.items.len() + 1)
	ts := uint32(min(values.compact.ts, math.MaxUint32))
	if i := values.slot & uint32(len(slots)-1); ts > slots[i] {
		slots[i] = ts
	}
}

// spreadShare is the fraction values' threshold and delay are shortened by.
func (s *cacheSettings) spreadShare(values *item) float64 {
	return s.writeoutSpread * float64(values.spread) / (1 << 16)
}

// minPointsFor returns values' writeout threshold.
func (s *cacheSettings) minPointsFor(values *item) int {
	if s.writeoutSpread == 0 {
		return s.writeoutMinPoints
	}
	return s.writeoutMinPoints - int(float64(s.writeoutMinPoints)*s.spreadShare(values))
}

func (s *cacheSettings) reachedWriteoutThreshold(values *item) bool {
	// Spread is at most one half, so small batches need no threshold calculation.
	n := values.count()
	return n >= s.writeoutMinPoints>>1 && n >= s.minPointsFor(values)
}

// delayFor returns values' max delay since its first arrival.
func (s *cacheSettings) delayFor(values *item) time.Duration {
	if values.has(itemSparse) && s.writeoutSparseSpread && values.count() <= sparseMaxPoints {
		return time.Duration(float64(s.writeoutMaxDelay) * float64(values.sparseShare()) / (1 << 16))
	}
	if s.writeoutSpread == 0 {
		return s.writeoutMaxDelay
	}
	return s.writeoutMaxDelay - time.Duration(float64(s.writeoutMaxDelay)*s.spreadShare(values))
}

// Backlogged lifts the writeout rate for pressure, or ordinary recovery.
// Urgent restoration keeps its lift before input readiness; once the gate
// releases, held recovery keeps the normal rate unless pressure needs it.
func (c *Cache) Backlogged() bool {
	s := c.settings.Load().(*cacheSettings)
	return c.recovering(s) || s.underPressure(c.approxSize()) || c.bytePressure(s)
}

// Recovering reports urgent restoration that bypasses ordinary writeout pacing.
// It shares Backlogged's recovery rule without conflating it with pressure.
func (c *Cache) Recovering() bool {
	return c.recovering(c.settings.Load().(*cacheSettings))
}

func (c *Cache) recovering(s *cacheSettings) bool {
	recovery := c.pending.Load() != nil
	if recovery && s.startupWriteout != nil && s.startupWriteout.released.Load() != nil {
		recovery = false
	}
	return recovery
}

const (
	noRecoveryDrain uint32 = iota
	finiteRecoveryDrain
	captureRecoveryDrain
)

func (c *Cache) batchWrites(s *cacheSettings) bool {
	if !s.batching() || s.underPressure(c.approxSize()) || c.bytePressure(s) {
		return false
	}
	switch c.recoveryDrain.Load() {
	case finiteRecoveryDrain:
		return false
	case captureRecoveryDrain:
		// Expiring reservation credit is replenished by the sampler. Only
		// occupancy pressure can be relieved by writing a partial batch now.
		return !c.recoveryCeilingBlocked()
	default:
		return !c.RecoveryBlocked()
	}
}

// SetRecoveryDrain drains a finite prefix in metric name order.
func (c *Cache) SetRecoveryDrain(on bool) {
	c.setRecoveryDrain(on, finiteRecoveryDrain)
}

// SetCaptureDrain drains while startup replay and intake are both active.
// Give batches time to fill while replay and intake compete for capacity.
func (c *Cache) SetCaptureDrain(on bool) {
	c.setRecoveryDrain(on, captureRecoveryDrain)
}

func (c *Cache) setRecoveryDrain(on bool, mode uint32) {
	if !on {
		mode = noRecoveryDrain
	}
	if c.recoveryDrain.Swap(mode) != mode {
		c.writeoutQueue.notifyAt(time.Now())
	}
}

func (s *cacheSettings) underPressure(size int64) bool {
	// Divide first to avoid overflowing a large configured capacity.
	return s.maxSize > 0 && size > s.maxSize/4*3+s.maxSize%4*3/4
}

// SetWriteoutPacing enables stable eligibility phases for automatic pacing.
// Fixed-rate callers retain the existing relative deadlines and spread. Each
// metric's phase uses an independently mixed hash and repeats every max delay,
// so an early write cannot move its following deadline into a new write wave.
func (c *Cache) SetWriteoutPacing(on bool) {
	s := *c.settings.Load().(*cacheSettings)
	if on == !s.writeoutPhase.IsZero() {
		return
	}
	if on {
		// Wall-clock epoch survives process restarts; the metric hash supplies
		// its phase independently of the time this cache was constructed.
		s.writeoutPhase = time.Unix(0, 0)
	} else {
		s.writeoutPhase = time.Time{}
	}
	c.settings.Store(&s)
	c.writeoutQueue.notifyAt(time.Now())
}

func (s *cacheSettings) phaseDeadline(values *item) time.Time {
	first := values.firstArrival
	return phaseDeadlineAt(first, first.Sub(s.writeoutPhase), s.writeoutMaxDelay, values.sparseShare())
}

func phaseDeadlineAt(first time.Time, sincePhase, period time.Duration, share uint16) time.Time {
	elapsed := sincePhase % period
	if elapsed < 0 {
		elapsed += period
	}
	phase := time.Duration(float64(period) * float64(share) / (1 << 16))
	left := phase - elapsed
	if left <= 0 {
		left += period
	}
	return first.Add(left)
}

// pacedQueueDeadline is used when batching is phased against the Unix epoch.
func pacedQueueDeadline(values *item, s *cacheSettings) time.Time {
	if s.reachedWriteoutThreshold(values) {
		return time.Time{}
	}
	first := values.firstArrival
	if first.IsZero() {
		return time.Time{}
	}

	// Sub uses wall time when either operand lacks a monotonic reading.
	// Whole seconds strictly inside these bounds leave room for nanoseconds.
	// Keep Sub's saturation at either boundary and outside the UnixNano range.
	sec := first.Unix()
	const minSeconds = math.MinInt64 / int64(time.Second)
	const maxSeconds = math.MaxInt64 / int64(time.Second)
	var sinceEpoch time.Duration
	if sec > minSeconds && sec < maxSeconds {
		sinceEpoch = time.Duration(sec)*time.Second + time.Duration(first.Nanosecond())
	} else {
		sinceEpoch = first.Sub(s.writeoutPhase)
	}
	return phaseDeadlineAt(first, sinceEpoch, s.writeoutMaxDelay, values.sparseShare())
}

// Called with the shard locked. Zero means immediately eligible.
func writeoutDeadline(values *item, s *cacheSettings) time.Time {
	return s.writeoutWall(writeoutDeadlineClock(values, s))
}

// writeoutDeadlineClock returns a deadline on the unshifted batching clock.
func writeoutDeadlineClock(values *item, s *cacheSettings) time.Time {
	first := values.firstArrival
	if s.batching() && !s.writeoutPhase.IsZero() && !first.IsZero() {
		if s.reachedWriteoutThreshold(values) {
			return time.Time{}
		}
		return s.phaseDeadline(values)
	}
	if values.has(itemStartup) && (s.writeoutStartupSpread || s.startupWriteout != nil) && !first.IsZero() {
		return first.Add(s.delayFor(values))
	}
	if first.IsZero() || s.reachedWriteoutThreshold(values) {
		return time.Time{}
	}
	return first.Add(s.delayFor(values))
}

// WriteoutReady must also be checked by the persister under its per-metric
// store lock: a queue entry can outlive the batch that originally made it ready.
func (c *Cache) WriteoutReady(metric string) bool {
	return c.writeoutReady(metric, 0)
}

// A stale rich candidate may name a new thin batch after its original batch
// is written. Only a currently rich batch can spend a reserved slot.
func (c *Cache) writeoutReady(metric string, minPoints int) bool {
	s := c.settings.Load().(*cacheSettings)
	batch := c.batchWrites(s)
	shard := c.GetShard(metric)
	shard.mu.RLock()
	p := shard.items.get(metric)
	// Refreshes can retain the same name in two plans. Even without batching,
	// a consumed name must not spend another mandatory writeout admission.
	ready := p != nil && p.count() >= minPoints && (!batch || !time.Now().Before(writeoutDeadline(p, s)))
	shard.mu.RUnlock()
	return ready
}
