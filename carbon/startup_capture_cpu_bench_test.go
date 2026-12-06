//go:build darwin || linux

package carbon

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/cache"
	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/points"
	"github.com/zeebo/xxh3"
)

const captureCPUFixturePartitions = 64

type captureCPUFixtureBatch struct {
	raw   []byte
	count int
}

// BenchmarkStartupCaptureCPU exercises the capture format and cache admission
// with about 16k series per dictionary, beyond the old 4096-entry name memo.
// Use -benchtime=1x on each revision. Warm batches become due at the offered
// rate. Batches that miss their deadline queue for encode. Local replay starts
// with a full backlog so its rate can be measured independently.
func BenchmarkStartupCaptureCPU(b *testing.B) {
	const names = 1 << 20 // scaled from roughly 12 million resident names
	const offered = 16_500_000
	dir := b.TempDir()
	run := func(do func(int)) {
		var wg sync.WaitGroup
		for i := range captureCPUFixturePartitions {
			wg.Go(func() { do(i) })
		}
		wg.Wait()
	}
	b.ReportAllocs()
	b.StopTimer()
	var encodeCPU, encodeElapsed, encodeWall, replayCPU, replayWall time.Duration
	var warmPoints, replayPoints, rawBytes, wireBytes int64
	for range b.N {
		core := cache.New()
		core.SetMaxSize(0)
		core.SetTagsEnabled(true)
		core.SetRecoveryMemory(func() (uint64, bool) { return 64 << 30, true })
		sink := &startupSink{admission: core, add: core.AddRecoveredFrom, liveAdd: core.AddCapturedFrom, groupedAdd: core.AddRecoveryMetric}
		var byPartition [captureCPUFixturePartitions][]string
		for i := range names {
			length := captureCPUNameLength(i % 100)
			prefix := fmt.Sprintf("services.namespace-%03d.workload-%05d.instance-%08x.", i%101, i%6431, i)
			name := prefix + strings.Repeat("container.metrics.resources.", 16)[:length-len(prefix)]
			part := xxh3.HashString(name) % captureCPUFixturePartitions
			byPartition[part] = append(byPartition[part], name)
			if i%25 != 0 {
				core.AddRecovered(points.OnePoint(name, 0, 1700000000))
			}
		}
		resident := core.Size()
		type partition struct {
			batches []captureCPUFixtureBatch
			file    *os.File
			writer  *inputlog.SegmentWriter
			points  int
			end     int64
			elapsed time.Duration
		}
		var parts [captureCPUFixturePartitions]partition
		run(func(i int) {
			p := &parts[i]
			f, err := os.Create(filepath.Join(dir, fmt.Sprintf("partition-%02d", i)))
			if err != nil {
				b.Error(err)
				return
			}
			p.file = f
			p.writer, err = inputlog.NewSegmentWriter(f, 1)
			if err != nil {
				b.Error(err)
				return
			}
			rng := rand.New(rand.NewPCG(uint64(i), 42))
			shuffle := func() {
				rng.Shuffle(len(byPartition[i]), func(a, b int) {
					byPartition[i][a], byPartition[i][b] = byPartition[i][b], byPartition[i][a]
				})
			}
			shuffle()
			for _, batch := range captureCPUBatches(byPartition[i], len(byPartition[i]), 0) {
				n, err := p.writer.AppendBinary(batch.raw, batch.count, nil)
				if err != nil {
					b.Error(err)
					return
				}
				p.end += n
			}
			shuffle()
			// Give every eighth partition a 25% hotter stream.
			count := len(byPartition[i])
			if i%8 == 0 {
				count += count / 4
			}
			p.batches = captureCPUBatches(byPartition[i], count, 1)
			p.points = count
		})
		if b.Failed() {
			b.FailNow()
		}
		var offeredPoints int
		for i := range parts {
			offeredPoints += parts[i].points
		}
		offerWindow := time.Duration(offeredPoints) * time.Second / offered
		runtime.GC()
		b.StartTimer()
		start := captureCPUTime()
		offerStart := time.Now()
		run(func(i int) {
			p := &parts[i]
			sent := 0
			for _, batch := range p.batches {
				due := offerStart.Add(offerWindow * time.Duration(sent) / time.Duration(p.points))
				if wait := time.Until(due); wait > 0 {
					time.Sleep(wait)
				}
				sent += batch.count
				at := time.Now()
				n, err := p.writer.AppendBinary(batch.raw, batch.count, func(int64) error {
					p.elapsed += time.Since(at)
					return nil
				})
				if err != nil {
					b.Error(err)
					return
				}
				p.end += n
			}
		})
		encodeWall += time.Since(offerStart)
		encodeCPU += captureCPUTime() - start
		b.StopTimer()
		for i := range parts {
			p := &parts[i]
			p.writer.Close()
			warmPoints += int64(p.points)
			encodeElapsed += p.elapsed
			wireBytes += p.end
			for _, batch := range p.batches {
				rawBytes += int64(len(batch.raw))
			}
			p.batches = nil
		}
		runtime.GC()
		b.StartTimer()
		at, start := time.Now(), captureCPUTime()
		run(func(i int) {
			p := &parts[i]
			n := len(byPartition[i]) + p.points
			if err := replayCaptureTestSegment(p.file, p.end, n, sink); err != nil {
				b.Error(err)
			}
		})
		replayCPU += captureCPUTime() - start
		replayWall += time.Since(at)
		b.StopTimer()
		var count int64
		for i := range parts {
			p := &parts[i]
			if err := p.file.Close(); err != nil {
				b.Fatal(err)
			}
			count += int64(len(byPartition[i]) + p.points)
		}
		if got := core.Size() - resident; got != count {
			b.Fatalf("applied %d points, want %d", got, count)
		}
		replayPoints += count
	}
	// Process CPU includes the writes. Encode elapsed stops before the write/sync.
	b.ReportMetric(float64(encodeCPU.Nanoseconds())/float64(warmPoints)/1e3, "encode-cpu-us/point")
	b.ReportMetric(float64(encodeElapsed.Nanoseconds())/float64(warmPoints)/1e3, "encode-elapsed-us/point")
	b.ReportMetric(float64(replayCPU.Nanoseconds())/float64(replayPoints)/1e3, "replay-cpu-us/point")
	b.ReportMetric(float64(warmPoints)/encodeWall.Seconds()/1e6, "captured-Mpoint/s")
	b.ReportMetric(float64(replayPoints)/replayWall.Seconds()/1e6, "replay-Mpoint/s")
	b.ReportMetric(float64(rawBytes)/float64(warmPoints), "raw-B/point")
	b.ReportMetric(float64(wireBytes)/float64(replayPoints), "wire-B/point")
	b.ReportMetric(float64(offered)/1e6, "offered-Mpoint/s")
}

// The buckets approximate a long-name workload with a 269-byte raw
// record mean, including binary framing and the value/timestamp.
func captureCPUNameLength(percentile int) int {
	switch {
	case percentile < 5:
		return 88
	case percentile < 20:
		return 148
	case percentile < 65:
		return 226
	case percentile < 90:
		return 314
	default:
		return 438
	}
}

func captureCPUBatches(names []string, count, round int) []captureCPUFixtureBatch {
	const batchSize = 2048
	batches := make([]captureCPUFixtureBatch, 0, (count+batchSize-1)/batchSize)
	for start := 0; start < count; start += batchSize {
		end := min(count, start+batchSize)
		raw := make([]byte, 0, (end-start)*269)
		for j := start; j < end; j++ {
			name := names[j%len(names)]
			value := math.Float64bits(float64(j%1000) * 0.125)
			raw = binary.AppendVarint(raw, int64(len(name)))
			raw = append(raw, name...)
			raw = binary.AppendVarint(raw, 1)
			raw = binary.AppendVarint(raw, int64(value))
			raw = binary.AppendVarint(raw, 1700000060+int64(round)*60)
		}
		batches = append(batches, captureCPUFixtureBatch{raw: raw, count: end - start})
	}
	return batches
}

func captureCPUTime() time.Duration {
	var usage syscall.Rusage
	_ = syscall.Getrusage(syscall.RUSAGE_SELF, &usage)
	return time.Duration(usage.Utime.Nano() + usage.Stime.Nano())
}
