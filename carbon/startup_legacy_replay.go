package carbon

import (
	"bufio"
	"math"
	"runtime"
	"strings"
	"sync"

	"github.com/go-graphite/go-carbon/points"
	"github.com/zeebo/xxh3"
)

// legacyReplayWorkers bounds the workers that apply one legacy points stream
// (startup cache snapshots and pre-segment tails). One goroutine applied about
// 4M points/s on a 192-core store, below its live capture rate.
func legacyReplayWorkers() int { return min(16, max(1, runtime.GOMAXPROCS(0)/8)) }

const legacyReplayBatch = 256

type legacyReplayRecord struct {
	p     *points.Points
	start int64
}

// replayLegacyParallel decodes a legacy points stream once and applies its
// records on workers. Each metric name goes to one worker, so a metric's records
// keep their stream order; tagged names, whose spellings may normalize to one
// cache key, all go to worker 0 and keep their interleaving. apply reports
// whether it applied the record; a worker stops applying after its first
// refusal. frontier is called only with positions whose earlier records have all
// been applied: at least every checkpoint bytes while running, and once more when
// the stream ends, fails or stops, so a graceful stop saves exactly the applied
// prefix. Records that other workers applied past that prefix are re-applied,
// unchanged, on resume. consumed reports the position after the current record.
func replayLegacyParallel(r *bufio.Reader, workers int, checkpoint int64, consumed func() int64, apply func(*points.Points) bool, cancelled func() bool, frontier func(int64)) (int, error) {
	if workers < 1 {
		workers = 1
	}
	type batch []legacyReplayRecord
	queues := make([]chan batch, workers)
	// refused[i] is the start of worker i's first unapplied record. A worker
	// writes it before finishing that batch, and the decoder reads it only after
	// outstanding.Wait or running.Wait.
	refused := make([]int64, workers)
	var outstanding, running sync.WaitGroup
	for i := range queues {
		queues[i] = make(chan batch, 8)
		refused[i] = math.MaxInt64
		q := queues[i]
		running.Go(func() {
			for b := range q {
				for _, rec := range b {
					if refused[i] == math.MaxInt64 && !apply(rec.p) {
						refused[i] = rec.start
					}
				}
				outstanding.Done()
			}
		})
	}
	pending := make([]batch, workers)
	send := func(i int) {
		if len(pending[i]) == 0 {
			return
		}
		outstanding.Add(1)
		queues[i] <- pending[i]
		pending[i] = make(batch, 0, legacyReplayBatch)
	}
	drain := func() {
		for i := range pending {
			send(i)
		}
		outstanding.Wait()
	}
	loaded := 0
	prev := consumed()
	published, skipped := prev, int64(math.MaxInt64)
	// safe returns the largest position up to end whose earlier records were
	// all applied. It is valid only after drain.
	safe := func(end int64) int64 {
		end = min(end, skipped)
		for _, s := range refused {
			end = min(end, s)
		}
		return end
	}
	err := points.ReadBinary(r, func(p *points.Points) {
		start, end := prev, consumed()
		prev = end
		if skipped != math.MaxInt64 || cancelled() {
			skipped = min(skipped, start)
			return
		}
		i := 0
		if workers > 1 && strings.IndexByte(p.Metric, ';') < 0 {
			i = int(xxh3.HashString(p.Metric) % uint64(workers))
		}
		pending[i] = append(pending[i], legacyReplayRecord{p: p, start: start})
		if len(pending[i]) >= legacyReplayBatch {
			send(i)
		}
		loaded += len(p.Data)
		if end-published >= checkpoint {
			drain()
			if pos := safe(end); pos > published {
				frontier(pos)
				published = pos
			}
		}
	})
	drain()
	for _, q := range queues {
		close(q)
	}
	running.Wait()
	// prev, not consumed(): a failed read may have consumed part of a record.
	if pos := safe(prev); pos > published {
		frontier(pos)
	}
	return loaded, err
}
