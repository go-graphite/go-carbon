package prometheus

import (
	"runtime"
	"sync"

	"github.com/go-graphite/go-carbon/internal/prom"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	writeShardBytes = 128 << 10
	maxWriteShards  = 4
)

func (c *writeSeriesCollector) decodeFloats(body []byte, rich, exemplars bool) error {
	if len(body) >= 2*writeShardBytes {
		n := min(maxWriteShards, len(body)/writeShardBytes, runtime.GOMAXPROCS(0))
		if n > 1 {
			if split, err := c.decodeFloatsSharded(body, rich, exemplars, n); split {
				return err
			}
		}
	}
	c.reserveFloats(body)
	return decodeWrite(body, rich, exemplars, &c.rule, c.add)
}

type writeSpan struct {
	end, series int
	rule        bool
}

// Find boundaries without walking the series contents. Leave unusual
// envelopes to decodeWrite, which also decides the precedence of errors
// and typed fallbacks. Each span carries the Source state at its start.
func splitWrite(body []byte, rich, rule bool, spans []writeSpan) (int, int) {
	i, series, total := 0, 0, 0
	startRule := rule
	target := len(body) / len(spans)
	for off := 0; off < len(body); {
		tag := body[off]
		rest := body[off+1:]
		var n int
		switch tag {
		case 0x0a:
			_, n = consumeWriteBytes(rest)
			series++
			total++
			// Keep the request-wide reservation within the serial limit.
			if total > 4096 {
				return 0, 0
			}
		case 0x10:
			var source uint64
			source, n = protowire.ConsumeVarint(rest)
			if rich {
				rule = source == 1
			}
		case 0x1a:
			if rich {
				return 0, 0
			}
			_, n = consumeWriteBytes(rest)
		default:
			return 0, 0
		}
		if n < 0 {
			return 0, 0
		}
		off += 1 + n
		if series > 0 && off >= target && len(body)-off >= writeShardBytes/2 && i+1 < len(spans) {
			spans[i] = writeSpan{end: off, series: series, rule: startRule}
			i++
			series, startRule = 0, rule
			target = off + (len(body)-off)/(len(spans)-i)
		}
	}
	spans[i] = writeSpan{end: len(body), series: series, rule: startRule}
	return i + 1, total
}

type writeShard struct {
	collector writeSeriesCollector
	body      []byte
	err       error
}

func (s *writeShard) decode(rich, exemplars bool) {
	c := &s.collector
	s.err = decodeWrite(s.body, rich, exemplars, &c.rule, c.add)
}

type writeShardJob struct {
	shard           *writeShard
	rich, exemplars bool
	done            *sync.WaitGroup
}

// The receiver shares idle workers across requests. An unbuffered handoff
// avoids queuing behind another request when the pool is busy.
var writeShardWorkers = sync.OnceValue(func() chan writeShardJob {
	jobs := make(chan writeShardJob)
	for range min(32, runtime.GOMAXPROCS(0)-1) {
		go func() {
			for job := range jobs {
				job.shard.decode(job.rich, job.exemplars)
				job.done.Done()
			}
		}()
	}
	return jobs
})

func (c *writeSeriesCollector) decodeFloatsSharded(body []byte, rich, exemplars bool, maxShards int) (bool, error) {
	var spans [maxWriteShards]writeSpan
	n, total := splitWrite(body, rich, c.rule, spans[:maxShards])
	if n < 2 || spans[n-1].series == 0 {
		return false, nil
	}

	// Each collector appends into its own capacity-limited slice. With no
	// rejected or empty series the collected batch already sits in order.
	batch := make([]prom.WriteSeries, total)
	var shards [maxWriteShards]writeShard
	var offset, first int
	for i, span := range spans[:n] {
		end := first + span.series
		shard := &shards[i]
		shard.collector = *c
		shard.collector.rule = span.rule
		shard.collector.batch = batch[first:first:end]
		shard.body = body[offset:span.end]
		first, offset = end, span.end
	}

	workers := writeShardWorkers()
	var done sync.WaitGroup
	var local [maxWriteShards]bool
	done.Add(n - 1)
	for i := 1; i < n; i++ {
		select {
		case workers <- writeShardJob{&shards[i], rich, exemplars, &done}:
		default:
			local[i] = true
			done.Done()
		}
	}
	shards[0].decode(rich, exemplars)
	for i := 1; i < n; i++ {
		if local[i] {
			shards[i].decode(rich, exemplars)
		}
	}
	done.Wait()

	c.batch = batch[:0]
	var err error
	for i := range n {
		s := &shards[i]
		c.batch = append(c.batch, s.collector.batch...)
		c.rule = s.collector.rule
		if c.rejected == nil {
			c.rejected = s.collector.rejected
		}
		if s.err != nil {
			err = s.err
			break
		}
	}
	clear(batch[len(c.batch):])
	return true, err
}
