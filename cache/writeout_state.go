package cache

import "time"

// WriteoutState is a sampled view of existing batching and capacity state.
// It needs no per-metric history and remains useful with the input log disabled.
type WriteoutState struct {
	// ReplayPoints counts accepted independent durable input, excluding checkpoint claims.
	ReplayPoints uint64
	// LivePoints counts accepted receiver points for this cache lifetime.
	// Restored/recovered points and refused arrivals do not contribute.
	LivePoints                     uint64
	Metrics, Eligible              int64
	Points, MaxPoints              int64
	MaxDelay, MeanDelay, OldestAge time.Duration
	Pressure, Recovering           bool
	// Draining requests completion at the automatic ceiling, within restart CPU
	// admission, while recovery or capture is active.
	Draining bool
	// RecoveryBlocked is a short lease refreshed by actual denied admissions,
	// not a second cache-fill threshold. It also covers legacy recovery callers.
	RecoveryBlocked bool
	// Restored means all checkpoint metrics have been claimed, with the source
	// still awaiting durable confirmations. It includes deferred saved history.
	Restored bool
}

// WriteoutState queries per-shard counts without visiting cached metrics.
// Eligibility is delayed by less than a second; oldest residence age is
// overestimated by less than a second. Point and metric totals are exact under
// each shard lock. Ages refer to first arrival, never sample timestamps.
// A batching-settings reload rebuilds each shard's indexes once, on its next
// sample. Unrelated settings and startup-clock release need no rebuild.
func (c *Cache) WriteoutState() WriteoutState {
	return c.writeoutStateAt(time.Now())
}

func (c *Cache) writeoutStateAt(now time.Time) WriteoutState {
	c.writeoutStateMu.Lock()
	defer c.writeoutStateMu.Unlock()
	s := c.settings.Load().(*cacheSettings)
	drain := c.recoveryDrain.Load()
	state := WriteoutState{
		MaxPoints: s.maxSize, MaxDelay: s.writeoutMaxDelay,
		MeanDelay: time.Duration(float64(s.writeoutMaxDelay) * (1 - s.writeoutSpread/2)),
		Pressure:  c.bytePressure(s), Recovering: c.recovering(s),
		RecoveryBlocked: c.RecoveryBlocked(),
		Draining:        drain != noRecoveryDrain,
	}
	if pending := c.pending.Load(); pending != nil {
		state.Restored = pending.remaining.Load() == 0
	}
	if !s.writeoutPhase.IsZero() {
		state.MeanDelay = s.writeoutMaxDelay
	}
	clockNow, held := s.writeoutTime(now)
	for _, shard := range c.data {
		for {
			shard.mu.RLock()
			if shard.writeout.settings == s {
				break
			}
			shard.mu.RUnlock()
			c.rebuildWriteout(shard, s)
		}
		state.Metrics += int64(shard.items.len())
		state.Points += shard.sizePublished + shard.sizeDelta
		state.LivePoints += shard.livePoints
		state.ReplayPoints += shard.replayPoints
		w := &shard.writeout
		state.Eligible += w.immediate
		if !held {
			state.Eligible += w.deadlines.through(floorSecond(clockNow.Sub(c.writeoutEpoch)))
			if first, ok := w.arrivals.oldest(); ok {
				state.OldestAge = max(state.OldestAge, clockNow.Sub(c.writeoutEpoch.Add(secondDuration(first))))
			}
		}
		shard.mu.RUnlock()
	}
	if (drain == captureRecoveryDrain && !c.batchWrites(s)) ||
		(drain != captureRecoveryDrain && (state.RecoveryBlocked || state.Draining)) {
		state.Eligible = state.Metrics
	}
	return state
}

// WriteoutMaxDelay returns the live batching deadline without scanning metrics.
func (c *Cache) WriteoutMaxDelay() time.Duration {
	return c.settings.Load().(*cacheSettings).writeoutMaxDelay
}
