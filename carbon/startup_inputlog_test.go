//go:build unix

package carbon

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/cache"
	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/tags"
)

func inputlogCaptureFixture(t testing.TB, frames ...[]byte) []byte {
	t.Helper()
	f, err := os.CreateTemp(t.TempDir(), "segment-*.log")
	if err != nil {
		t.Fatal(err)
	}
	writer, err := inputlog.NewSegmentWriter(f, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	for _, raw := range frames {
		var records []*points.Points
		if err := points.ReadBinary(bytes.NewReader(raw), func(p *points.Points) { records = append(records, p) }); err != nil {
			t.Fatal(err)
		}
		if _, err := writer.Append(records, nil); err != nil {
			t.Fatal(err)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	// The ordinary input-log recovery path must understand every capture segment,
	// including replay-from and dictionary references from later appends.
	log, err := inputlog.Open(filepath.Dir(f.Name()), inputlog.Options{})
	if err != nil {
		t.Fatal(err)
	}
	want := 0
	for _, raw := range frames {
		_ = points.ReadBinary(bytes.NewReader(raw), func(p *points.Points) { want += len(p.Data) })
	}
	stats, err := log.Replay(func(*points.Points) {})
	if err != nil || stats.Points != int64(want) || stats.Corrupt != 0 {
		t.Fatalf("ordinary journal replay: %+v %v want %d", stats, err, want)
	}
	if err := log.Close(); err != nil {
		t.Fatal(err)
	}
	wire, err := os.ReadFile(f.Name())
	if err != nil {
		t.Fatal(err)
	}
	return wire
}

func TestInputlogCaptureCursorAndAliases(t *testing.T) {
	core := cache.New()
	core.SetMaxSize(0)
	core.SetTagsEnabled(true)
	names := []string{"metric;b=2;a=1", "other", "metric;a=1;b=2", "metric;b=2;a=1"}
	bits := []uint64{0x7ff8000000000042, 1 << 63, 1, 0xfff0000000000000}
	var raw []byte
	for i, name := range names {
		raw = points.OnePoint(name, math.Float64frombits(bits[i]), -7).AppendBinary(raw)
	}
	wire := inputlogCaptureFixture(t, raw, raw)
	file, err := os.CreateTemp(t.TempDir(), "capture")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	if _, err = file.Write(wire); err != nil {
		t.Fatal(err)
	}
	reader, err := inputlog.NewSegmentReplay(file)
	if err != nil {
		t.Fatal(err)
	}
	_, cursor, _, err := reader.Next(int64(len(wire)))
	if err != nil {
		t.Fatal(err)
	}
	reader.Close()
	// Every possible truncation must replay only whole verified frames.
	for cut := 64; cut < len(wire); cut++ {
		r, err := inputlog.NewSegmentReplay(bytes.NewReader(wire[:cut]))
		if err != nil {
			t.Fatal(err)
		}
		for {
			_, end, _, e := r.Next(int64(cut))
			if e != nil {
				break
			}
			if end > int64(cut) {
				t.Fatal("torn frame applied")
			}
		}
		r.Close()
	}
	// Decode a resumed dictionary prefix but apply only complete frames after it.
	var stream cache.RecoveryStream
	seg := &startupSegment{file: file, source: stream.Next()}
	seg.size.Store(int64(len(wire)))
	sink := &startupSink{admission: core, add: core.AddRecoveredFrom, groupedAdd: core.AddRecoveryMetric}
	_, err = batchReplayOwner().replayInputSegment(seg, sink, cursor, func(int64, int) {})
	if err != nil {
		t.Fatal(err)
	}
	// First append has several tag-barrier frames; resume skipped its first one.
	got := core.Get("metric;a=1;b=2")
	want := []uint64{bits[2], bits[3], bits[0], bits[2], bits[3]}
	if len(got) != len(want) {
		t.Fatalf("alias cursor result: %+v", got)
	}
	for i, p := range got {
		if p.Timestamp != -7 || math.Float64bits(p.Value) != want[i] {
			t.Fatalf("alias order/bits: %+v", got)
		}
	}
}

func TestInputlogCaptureDictionaryAndCacheIdentity(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "capture")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	writer, err := inputlog.NewSegmentWriter(file, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()

	core := cache.New()
	core.SetMaxSize(0)
	core.SetTagsEnabled(true)
	core.SetRecoveryMemory(func() (uint64, bool) { return 16 << 30, true })
	sink := &startupSink{admission: core, add: core.AddRecoveredFrom, liveAdd: core.AddCapturedFrom, groupedAdd: core.AddRecoveryMetric}
	names := []string{"counter.output", "tags;z=2;a=1", "counter.offset", "tags;a=1;z=2", "counter.output", "tags;z=2;a=1"}
	bits := []uint64{0x7ff8000000000042, 1 << 63, 1, 0xfff0000000000000, 0, 0x7ff0000000000000}
	want := make(map[string][]points.Point)
	core.AddRecovered(points.OnePoint(names[0], 19, -10))
	want[names[0]] = []points.Point{{Timestamp: -10, Value: 19}}

	var raw []byte
	var frontier int64
	var count int
	for batch := range 3 {
		raw = raw[:0]
		n := 0
		for i, name := range names {
			p := points.OnePoint(name, math.Float64frombits(bits[(i+batch)%len(bits)]), -7)
			if i == 2 {
				p.Add(math.Float64frombits(bits[(i+1)%len(bits)]), -8)
			}
			raw = p.AppendBinary(raw)
			n += len(p.Data)
			canonical, err := tags.Normalize(name)
			if err != nil {
				t.Fatal(err)
			}
			want[canonical] = append(want[canonical], p.Data...)
		}
		written, err := writer.AppendBinary(raw, n, nil)
		if err != nil {
			t.Fatal(err)
		}
		frontier += written
		count += n
		clear(raw) // The next append reuses the receiver's buffer.
	}
	if err := replayCaptureTestSegment(file, frontier, count, sink); err != nil {
		t.Fatal(err)
	}
	if got := core.Size(); got != int64(count+1) {
		t.Fatalf("cache has %d points, want %d", got, count+1)
	}
	for name, expected := range want {
		got := core.Get(name)
		if len(got) != len(expected) {
			t.Fatalf("%s has %d points, want %d", name, len(got), len(expected))
		}
		for i, p := range got {
			if p.Timestamp != expected[i].Timestamp || math.Float64bits(p.Value) != math.Float64bits(expected[i].Value) {
				t.Fatalf("%s point %d: got %+v, want %+v", name, i, p, expected[i])
			}
		}
	}
}

func replayCaptureTestSegment(file *os.File, frontier int64, count int, sink *startupSink) error {
	owner := &startupInput{replayStop: make(chan struct{})}
	sh := &startupShard{owner: owner, requests: make(chan startupAppend)}
	var stream cache.RecoveryStream
	seg := &startupSegment{file: file, source: stream.NextCaptured()}
	seg.size.Store(frontier)
	sh.applied.Store(&startupPosition{segment: seg})
	done := make(chan struct{})
	go func() {
		defer close(done)
		sh.replay(sink)
	}()
	select {
	case <-sh.requests:
		close(owner.replayStop)
		<-done
	case <-done:
		if failure := sh.err.Load(); failure != nil {
			return failure.err
		}
	}
	if sh.applied.Load().offset != frontier || owner.replayedPoints.Load() != int64(count) {
		return fmt.Errorf("replayed %d points through offset %d, want %d through %d",
			owner.replayedPoints.Load(), sh.applied.Load().offset, count, frontier)
	}
	return nil
}
