package carbon

import "time"

const (
	startupAppendBacklog = 8
	startupAppendLatency = 5 * time.Millisecond
	startupReplayRetry   = 250 * time.Microsecond
)

func (s *startupShard) appendPressure() bool {
	if s.pending.Load() > startupAppendBacklog {
		return true
	}
	due := s.appendDue.Load()
	return due != 0 && int64(time.Since(s.owner.started)) >= due
}

// A single reader owns this timer. Replay does no polling or allocation when
// its appender is healthy, and one busy partition cannot park the other readers.
type startupReplayPacer struct {
	owner *startupInput
	timer *time.Timer
}

func (p *startupReplayPacer) wait(shards ...*startupShard) error {
	for {
		if err := p.owner.waitCapture(); err != nil {
			return err
		}
		// A writer at the hard disk reserve needs replay to release space.
		// The exported pause indicator is sticky, so use the active waiters.
		if !captureAppendPressure(shards) || p.owner.diskWaiters.Load() != 0 {
			return nil
		}
		p.owner.replayYields.Add(1)
		if err := p.pause(startupReplayRetry); err != nil {
			return err
		}
	}
}

func captureAppendPressure(shards []*startupShard) bool {
	for _, sh := range shards {
		if sh.appendPressure() {
			return true
		}
	}
	return false
}

// Epochs use a power-of-two shard count. The surviving partition numbers give
// a lower bound on that count if some prefixes were already reclaimed. Match
// all current shards that can contain the historical partition's metric hashes.
func (s *startupInput) historyAppenders(partition, lowerBound int) []*startupShard {
	if partition >= startupMaxShards || len(s.shards) == 0 {
		return nil // A terminal direct fence has no capture appender.
	}
	width := min(lowerBound, len(s.shards))
	var appenders []*startupShard
	for i := partition % width; i < len(s.shards); i += width {
		appenders = append(appenders, s.shards[i])
	}
	return appenders
}

func (p *startupReplayPacer) pause(delay time.Duration) error {
	if p.timer == nil {
		p.timer = time.NewTimer(delay)
	} else {
		p.timer.Reset(delay)
	}
	select {
	case <-p.owner.stop:
		return errStartupReplayStopped
	case <-p.owner.replayStop:
		return errStartupReplayStopped
	case <-p.timer.C:
		return nil
	}
}

func (p *startupReplayPacer) close() {
	if p.timer != nil {
		p.timer.Stop()
	}
}
