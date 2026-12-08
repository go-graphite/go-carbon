package carbon

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"math"
	"sync"
	"testing"

	"github.com/go-graphite/go-carbon/points"
)

func legacyStream(t testing.TB) ([]byte, []*points.Points, []int64) {
	var raw []byte
	var records []*points.Points
	var ends []int64
	for i := range 20000 {
		name := fmt.Sprintf("app.host%03d.metric%d", i%997, i%5)
		if i%13 == 0 {
			name = fmt.Sprintf("tagged;b=%d;a=1", i%7) // tagged spellings stay in stream order
		}
		// Same-timestamp corrections: order decides the final value.
		p := points.OnePoint(name, math.Float64frombits(uint64(i)*0x9e3779b97f4a7c15), int64(1700000000+i%3))
		if i%11 == 0 {
			p.Add(float64(i), int64(1700000000+i%3))
		}
		raw = p.AppendBinary(raw)
		records = append(records, p)
		ends = append(ends, int64(len(raw)))
	}
	return raw, records, ends
}

func TestReplayLegacyParallelKeepsPerMetricOrderAndSafeFrontier(t *testing.T) {
	raw, records, ends := legacyStream(t)
	want := map[string][]points.Point{}
	var tagged []string
	for _, p := range records {
		want[p.Metric] = append(want[p.Metric], p.Data...)
	}
	for _, p := range records {
		if bytes.IndexByte([]byte(p.Metric), ';') >= 0 {
			tagged = append(tagged, p.Metric)
		}
	}
	for _, workers := range []int{1, 4, 16} {
		t.Run(fmt.Sprint(workers), func(t *testing.T) {
			section := io.NewSectionReader(bytes.NewReader(raw), 0, int64(len(raw)))
			buffer := bufio.NewReaderSize(section, 1<<20)
			consumed := func() int64 {
				pos, _ := section.Seek(0, io.SeekCurrent)
				return pos - int64(buffer.Buffered())
			}
			var mu sync.Mutex
			got := map[string][]points.Point{}
			var gotTagged []string
			applied := 0
			apply := func(p *points.Points) bool {
				mu.Lock()
				defer mu.Unlock()
				got[p.Metric] = append(got[p.Metric], p.Data...)
				if bytes.IndexByte([]byte(p.Metric), ';') >= 0 {
					gotTagged = append(gotTagged, p.Metric)
				}
				applied++
				return true
			}
			var frontiers []int64
			frontier := func(pos int64) {
				mu.Lock()
				n := applied
				mu.Unlock()
				// Every record ending at or before pos must already be applied.
				need := 0
				for need < len(ends) && ends[need] <= pos {
					need++
				}
				if n < need {
					t.Fatalf("frontier %d published with %d of %d earlier records applied", pos, n, need)
				}
				frontiers = append(frontiers, pos)
			}
			loaded, err := replayLegacyParallel(buffer, workers, 4096, consumed, apply, func() bool { return false }, frontier)
			if err != nil {
				t.Fatal(err)
			}
			total := 0
			for _, p := range records {
				total += len(p.Data)
			}
			if loaded != total || applied != len(records) {
				t.Fatalf("loaded %d/%d points, applied %d/%d records", loaded, total, applied, len(records))
			}
			if len(frontiers) < 10 || frontiers[len(frontiers)-1] != int64(len(raw)) {
				t.Fatalf("frontiers %d, last %v want %d", len(frontiers), frontiers[len(frontiers)-1:], len(raw))
			}
			for name, w := range want {
				g := got[name]
				if len(g) != len(w) {
					t.Fatalf("%s: %d points want %d", name, len(g), len(w))
				}
				for i := range w {
					if g[i].Timestamp != w[i].Timestamp || math.Float64bits(g[i].Value) != math.Float64bits(w[i].Value) {
						t.Fatalf("%s[%d]: %v want %v", name, i, g[i], w[i])
					}
				}
			}
			if fmt.Sprint(gotTagged) != fmt.Sprint(tagged) {
				t.Fatal("tagged spellings lost their interleaving")
			}
		})
	}
}

func TestReplayLegacyParallelStopPublishesNoUnappliedFrontier(t *testing.T) {
	raw, _, ends := legacyStream(t)
	section := io.NewSectionReader(bytes.NewReader(raw), 0, int64(len(raw)))
	buffer := bufio.NewReaderSize(section, 1<<20)
	consumed := func() int64 {
		pos, _ := section.Seek(0, io.SeekCurrent)
		return pos - int64(buffer.Buffered())
	}
	var mu sync.Mutex
	applied, stopped := 0, false
	stop := func() bool { mu.Lock(); defer mu.Unlock(); return stopped }
	apply := func(*points.Points) bool {
		mu.Lock()
		defer mu.Unlock()
		if stopped {
			return false
		}
		applied++
		if applied == 7000 {
			stopped = true
		}
		return true
	}
	last := int64(0)
	frontier := func(pos int64) { last = pos }
	if _, err := replayLegacyParallel(buffer, 8, 4096, consumed, apply, stop, frontier); err != nil {
		t.Fatal(err)
	}
	need := 0
	for need < len(ends) && ends[need] <= last {
		need++
	}
	if last == 0 || last == int64(len(raw)) || need > applied {
		t.Fatalf("frontier %d covers %d records, only %d applied before the stop", last, need, applied)
	}
}

func BenchmarkReplayLegacyParallel(b *testing.B) {
	raw, _, _ := legacyStream(b)
	for _, workers := range []int{1, 8} {
		b.Run(fmt.Sprint(workers), func(b *testing.B) {
			for range b.N {
				section := io.NewSectionReader(bytes.NewReader(raw), 0, int64(len(raw)))
				buffer := bufio.NewReaderSize(section, 1<<20)
				consumed := func() int64 { pos, _ := section.Seek(0, io.SeekCurrent); return pos - int64(buffer.Buffered()) }
				var sink sync.Map
				_, _ = replayLegacyParallel(buffer, workers, 64<<20, consumed, func(p *points.Points) bool {
					for range 200 { // stand-in for the per-record cache insert cost
						_ = math.Sqrt(float64(len(p.Metric)))
					}
					sink.Store(p.Metric, p)
					return true
				}, func() bool { return false }, func(int64) {})
			}
		})
	}
}
