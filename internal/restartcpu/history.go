package restartcpu

import (
	"context"
	"encoding/json"
	"math"
	"os"
	"runtime"
	"sort"
	"time"
)

const DefaultHeadroom = 1.5

type sample struct {
	At    time.Time
	Cores float64
}
type history struct {
	Host    string
	Samples []sample // previous median format, retained for migration
	Steady  sample
	Updates float64
}

// SetSteadyRate seeds a known predecessor rate before consumers start.
func (b *Budget) SetSteadyRate(rate float64) {
	if finitePositive(rate) {
		b.steadyRate = rate
	}
}
func (b *Budget) SteadyRate() float64 { return b.steadyRate }
func (b *Budget) Source() string      { return b.source }

// SetHistoryState supplies queued points and whether restoration is complete
// and cache pressure is absent. Sampling requires a non-growing queue across a
// complete minute; a quiet batching phase need not meet the writeout floor.
// SetDrain independently controls how long restart admission stays active.
func (b *Budget) SetHistoryState(state func() (int64, bool)) {
	if state == nil {
		b.historyState.Store(nil)
	} else {
		b.historyState.Store(&state)
	}
}

// Stop joins the sampler and its final atomic save. A handoff successor may
// already be running. It is safe to repeat. Failure only loses an accelerator.
func (b *Budget) Stop() error {
	if b == nil || b.samplerStop == nil {
		return nil
	}
	b.samplerStop()
	<-b.samplerDone
	b.historyState.Store(nil) // Release the cache captured by the sampler.
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.historyErr
}

// Start multiplies a recent host-local steady EWMA by headroom, with configured
// cores as a minimum allowance. With neither history nor configured cores, it
// uses a finite host-derived allowance. The caller validates headroom in 1..4.
func Start(ctx context.Context, path string, cores, headroom float64) *Budget {
	return startHistory(ctx, path, cores, headroom, CPU)
}

func startHistory(ctx context.Context, path string, cores, headroom float64, read func() float64) *Budget {
	return startHistoryWithSave(ctx, path, cores, headroom, read, saveHistory)
}

func startHistoryWithSave(ctx context.Context, path string, cores, headroom float64, read func() float64, saveFile func(string, []byte) error) *Budget {
	host, _ := os.Hostname()
	h := history{Host: host}
	if data, err := os.ReadFile(path); err == nil {
		var old history
		if json.Unmarshal(data, &old) == nil && old.Host == host {
			h = old
		}
	}
	now := time.Now()
	fresh := h.Steady.At.After(now.Add(-24*time.Hour)) && !h.Steady.At.After(now) && finitePositive(h.Steady.Cores)
	savedCores := median(h.Samples, now)
	if fresh {
		savedCores = h.Steady.Cores
	}
	source := "history"
	if savedCores > 0 {
		if allowance := headroom * savedCores; cores > allowance {
			// Load may have increased since the last qualified steady minute.
			// An explicit minimum also survives a predecessor's final save.
			source = "configured"
		} else {
			cores = allowance
		}
	} else {
		source = "fallback"
		if cores == 0 {
			cores = fallbackCores()
		}
	}
	b := NewWithCPU(cores, read)
	b.source = source
	if fresh {
		b.SetSteadyRate(h.Updates)
	}
	ctx, b.samplerStop = context.WithCancel(ctx)
	b.samplerDone = make(chan struct{})
	go func() {
		defer close(b.samplerDone)
		save := func() {
			data, err := json.Marshal(h)
			if err == nil {
				err = saveFile(path, data)
			}
			b.mu.Lock()
			b.historyErr = err
			b.mu.Unlock()
		}
		defer save()
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		last, used, written := time.Now(), read(), b.Updates()
		eligible := false
		var previousPoints int64
		for {
			select {
			case at := <-ticker.C:
				next, count := read(), b.Updates()
				b.mu.Lock()
				floor, rate := b.floor, b.rate
				b.mu.Unlock()
				steady := b.warmed.Load()
				points, growing := int64(0), false
				if state := b.historyState.Load(); state != nil {
					var ready bool
					points, ready = (*state)()
					steady = steady && ready
					growing = points > previousPoints
				} else {
					// Callers without queue observations retain the conservative
					// throughput and admission-drain checks.
					meetingFloor := floor <= 0 || rate >= .95*floor
					drained := b.drained.Load()
					steady = steady && meetingFloor && (drained == nil || (*drained)())
				}
				// Both endpoints exclude warming and held restoration. One complete
				// minute is sufficient. Queue growth excludes a throughput shortfall
				// without mistaking normal batching gaps for unfinished recovery.
				if eligible && steady && !growing {
					value := (next - used) / at.Sub(last).Seconds()
					rate := float64(count-written) / at.Sub(last).Seconds()
					if finitePositive(value) {
						if fresh {
							h.Steady.Cores += .2 * (value - h.Steady.Cores)
						} else {
							h.Steady.Cores, h.Updates = value, 0
							fresh = true
						}
						// Quiet batching minutes can refresh CPU history without
						// shrinking the next restart's throughput ceiling. Learn
						// confirmed throughput only from a minute meeting the floor.
						if finitePositive(rate) && rate >= .95*floor {
							if finitePositive(h.Updates) {
								h.Updates += .2 * (rate - h.Updates)
							} else {
								h.Updates = rate
							}
						}
						h.Steady.At = at
						save()
					}
				}
				eligible = steady
				previousPoints = points
				last, used, written = at, next, count
			case <-ctx.Done():
				return
			}
		}
	}()
	return b
}

func saveHistory(path string, data []byte) error {
	f, err := os.OpenFile(path+".tmp", os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	if _, err = f.Write(data); err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err == nil {
		err = closeErr
	}
	if err == nil {
		err = os.Rename(path+".tmp", path)
	}
	if err != nil {
		_ = os.Remove(path + ".tmp")
	}
	return err
}

func fallbackCores() float64                   { return derivedAllowance(runtime.NumCPU(), runtime.GOMAXPROCS(0)) }
func derivedAllowance(cpus, procs int) float64 { return float64(min(max(1, procs), max(1, cpus/12))) }

func finitePositive(value float64) bool {
	return value > 0 && !math.IsNaN(value) && !math.IsInf(value, 0)
}

func median(samples []sample, now time.Time) float64 {
	values := make([]float64, 0, 30)
	for _, s := range samples {
		if s.At.After(now.Add(-31*time.Minute)) && !s.At.After(now) && finitePositive(s.Cores) {
			values = append(values, s.Cores)
		}
	}
	if len(values) < 30 {
		return 0
	}
	sort.Float64s(values)
	return (values[14] + values[15]) / 2
}
