package inputlog

import (
	"fmt"
	"math/rand/v2"
	"os"
	"testing"
	"time"

	testseries "github.com/go-graphite/go-carbon/internal/testutil/series"
	"github.com/go-graphite/go-carbon/points"
	"github.com/klauspost/compress/zstd"
)

func BenchmarkJournalEncode(b *testing.B) {
	for _, size := range []int{128, 512, 2000} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			batches := journalEncodeBatches(size)
			enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderCRC(false))
			if err != nil {
				b.Fatal(err)
			}
			defer enc.Close()
			l := Log{enc: enc}
			var part partitionBuffer
			part.enc.compactArrival = true
			var scratch workerBuffer
			part.enc.begin(1)
			encode := func(batch *Batch, emit func([]byte, int) []byte) {
				part.out, part.frames = part.out[:0], part.frames[:0]
				part.enc.addBatch(&scratch.streamScratch, batch)
				scratch.raw = part.enc.flush(&scratch.streamScratch, scratch.raw, emit)
			}
			emit := func(raw []byte, n int) []byte {
				l.compress(&part, 0, raw, n)
				return raw
			}
			// Warm the segment's dictionary and scratch as in a steady log.
			for i := range batches {
				encode(&batches[i], emit)
			}
			var bytes, preBytes int
			var prePayload []byte
			for i := range batches {
				encode(&batches[i], func(raw []byte, n int) []byte {
					// Before arrival metadata, the same point columns and frame
					// header were written without an age column.
					prePayload = enc.EncodeAll(raw, prePayload[:0])
					preBytes += frameHeaderSize + len(prePayload)
					return emit(raw, n)
				})
				bytes += len(part.out) + frameHeaderSize*len(part.frames)
			}
			i := 0
			b.ReportAllocs()
			for b.Loop() {
				encode(&batches[i%len(batches)], emit)
				i++
			}
			b.ReportMetric(float64(bytes)/float64(size*len(batches)), "log-B/point")
			b.ReportMetric(float64(preBytes)/float64(size*len(batches)), "pre-B/point")
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*size), "ns/point")
		})
	}
}

func journalEncodeBatches(size int) []Batch {
	const base = 1_790_000_000
	rng := rand.New(rand.NewPCG(4, 17))
	groups := size * 3 / 5
	names := make([]string, groups)
	refs := make([]*StreamRef, groups)
	for id := range names {
		names[id] = fmt.Sprintf("servers.host-%05d.requests.completed", id)
	}
	batches := make([]Batch, 64)
	for cycle := range batches {
		batch := &batches[cycle]
		// Around 60% as many age groups as points. Arrivals are generally
		// stable across cycles, with staggered writeout and nanosecond jitter.
		for i := range groups {
			id := (i + cycle*3) % groups
			if refs[id] == nil || cycle%16 == id%16 {
				refs[id] = NewStreamRef(names[id])
				if id%19 != 0 {
					at := int64(base+cycle-id%7) * int64(time.Second)
					refs[id].Arrival.Store(at + rng.Int64N(int64(time.Second)))
				}
			}
			kind := (id % 100) / 30 // counters, gauges, and full-mantissa values
			batch.Append(refs[id], testseries.Value(kind, id, cycle), int64(base+cycle*2-id%3))
			if id < size-groups {
				batch.Append(refs[id], testseries.Value(kind, id, cycle+1), int64(base+cycle*2+1-id%3))
			}
		}
	}
	return batches
}

func BenchmarkSegmentTaggedBatch(b *testing.B) {
	var records []*points.Points
	for i := range 8192 {
		records = append(records, points.OnePoint(fmt.Sprintf("metric.%03d;a=first;z=last", i%256), float64(i), int64(i%8)))
	}
	f, err := os.CreateTemp(b.TempDir(), "segment")
	if err != nil {
		b.Fatal(err)
	}
	defer f.Close()
	w, err := NewSegmentWriter(f, 1)
	if err != nil {
		b.Fatal(err)
	}
	defer w.Close()
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err = w.Append(records, nil); err != nil {
			b.Fatal(err)
		}
	}
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*8192), "ns/point")
}
