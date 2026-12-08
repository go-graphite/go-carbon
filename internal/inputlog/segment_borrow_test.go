package inputlog

import (
	"fmt"
	"io"
	"math"
	"os"
	"testing"
	"unsafe"

	"github.com/go-graphite/go-carbon/points"
)

// Borrowed replay records must decode the identical points, in order, as the
// writer received them, across many frames, Next calls and appends.
func TestSegmentReplayBorrowedRecordsDifferential(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "segment")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w, err := NewSegmentWriter(f, 7)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	bits := []uint64{0, 1 << 63, 1, 0x7ff8000000000042, 0x7ff0000000000000, 0xfff0000000000000, math.Float64bits(1.5)}
	want := map[string][]points.Point{}
	var order []string
	for batch := range 6 {
		var records []*points.Points
		for i := range 3000 {
			name := fmt.Sprintf("app.host%03d.metric%d", (i*7+batch)%700, i%3)
			p := points.OnePoint(name, math.Float64frombits(bits[(i+batch)%len(bits)]), int64(1700000000+batch*60+i%5))
			if i%11 == 0 {
				p.Add(float64(i), int64(1700000001+batch*60))
			}
			records = append(records, p)
			if _, ok := want[name]; !ok {
				order = append(order, name)
			}
			want[name] = append(want[name], p.Data...)
		}
		if _, err = w.Append(records, nil); err != nil {
			t.Fatal(err)
		}
	}
	info, _ := f.Stat()
	r, err := NewSegmentReplay(f)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	got := map[string][]points.Point{}
	frames := 0
	for {
		records, _, _, err := r.NextBorrowed(info.Size())
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		frames++
		for _, p := range records {
			if cap(p.Data) != len(p.Data) {
				t.Fatalf("%s: borrowed data must not expose the next group's points", p.Metric)
			}
			got[p.Metric] = append(got[p.Metric], p.Data...)
		}
	}
	if frames < 2 {
		t.Fatalf("fixture must span several frames, got %d", frames)
	}
	if len(got) != len(want) {
		t.Fatalf("names: got %d want %d", len(got), len(want))
	}
	for _, name := range order {
		g, e := got[name], want[name]
		if len(g) != len(e) {
			t.Fatalf("%s: got %d points want %d", name, len(g), len(e))
		}
		for i := range e {
			if g[i].Timestamp != e[i].Timestamp || math.Float64bits(g[i].Value) != math.Float64bits(e[i].Value) {
				t.Fatalf("%s[%d]: got %v want %v", name, i, g[i], e[i])
			}
		}
	}
}

func TestSegmentWriterNameReturnsDictionarySpelling(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "segment")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w, err := NewSegmentWriter(f, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	if _, ok := w.Name([]byte("a.b")); ok {
		t.Fatal("empty segment knows a name")
	}
	records := []*points.Points{points.OnePoint("a.b", 1, 10), points.OnePoint("tag;x=1", 2, 10)}
	if _, err := w.Append(records, nil); err != nil {
		t.Fatal(err)
	}
	for _, p := range records {
		got, ok := w.Name([]byte(p.Metric))
		if !ok || got != p.Metric || unsafe.StringData(got) != unsafe.StringData(p.Metric) {
			t.Fatalf("%q: got %q %v, want the written string itself", p.Metric, got, ok)
		}
	}
	if _, ok := w.Name([]byte("a.c")); ok {
		t.Fatal("unknown name found")
	}
	if n := testing.AllocsPerRun(100, func() { w.Name([]byte("a.b")) }); n != 0 {
		t.Fatalf("dictionary hit allocates %v", n)
	}
}

func TestCaptureNamesReuseSegmentDictionary(t *testing.T) {
	f, err := os.CreateTemp(t.TempDir(), "segment")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	w, err := NewSegmentWriter(f, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	const name = "tagged.metric;x=1;y=2"
	raw := points.OnePoint(name, 1, 10).AppendBinary(nil)
	if _, err := w.AppendBinary(raw, 1, nil); err != nil {
		t.Fatal(err)
	}
	owned, ok := w.Name([]byte(name))
	if !ok || owned != name {
		t.Fatalf("dictionary lookup got %q, %t", owned, ok)
	}
	clear(w.taggedNames)
	w.taggedBytes = 0
	if _, err := w.AppendBinary(raw, 1, nil); err != nil {
		t.Fatal(err)
	}
	if len(w.taggedNames) != 0 || w.taggedBytes != 0 {
		t.Fatal("capture copied a name already owned by the segment dictionary")
	}
}
