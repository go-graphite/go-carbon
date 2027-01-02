package prometheus

import (
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/prometheus/prompb"
	"google.golang.org/protobuf/encoding/protowire"
)

// spec: A 1 MiB Prometheus remote write uses up to 4 decode lanes without exceeding available execution threads, and uses more than one lane when at least two threads are available.
func TestPerfWriteDecodeShardBounds(t *testing.T) {
	now := time.Now()
	series := prompb.TimeSeries{
		Labels:  []prompb.Label{{Name: "__name__", Value: "metric"}},
		Samples: []prompb.Sample{{Timestamp: now.UnixMilli(), Value: 1}},
	}
	row, err := series.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	row = protowire.AppendBytes(protowire.AppendTag(row, 15, protowire.BytesType), make([]byte, 4<<10))
	const rows = 256
	body := make([]byte, 0, 1<<20)
	for range rows {
		body = protowire.AppendBytes(protowire.AppendTag(body, 1, protowire.BytesType), row)
	}
	previousWorkers := writeShardWorkers
	previousProcs := runtime.GOMAXPROCS(0)
	jobs := make(chan writeShardJob, rows)
	finished := make(chan struct{})
	var dispatched atomic.Int64
	go func() {
		defer close(finished)
		for job := range jobs {
			dispatched.Add(1)
			job.shard.decode(job.rich, job.exemplars)
			job.done.Done()
		}
	}()
	writeShardWorkers = func() chan writeShardJob { return jobs }
	t.Cleanup(func() {
		writeShardWorkers = previousWorkers
		runtime.GOMAXPROCS(previousProcs)
		close(jobs)
		<-finished
	})
	for _, threads := range []int{1, 2, 8} {
		runtime.GOMAXPROCS(threads)
		dispatched.Store(0)
		collector := newWriteCollector("test", now, 100, false, nil)
		if err := collector.decodeFloats(body, false, false); err != nil || len(collector.batch) != rows {
			t.Fatalf("decoded %d of %d series: %v", len(collector.batch), rows, err)
		}
		lanes := 1 + dispatched.Load()
		if lanes < int64(min(threads, 2)) || lanes > int64(min(threads, 4)) {
			t.Fatalf("%d decode lanes with %d execution threads", lanes, threads)
		}
	}
}
