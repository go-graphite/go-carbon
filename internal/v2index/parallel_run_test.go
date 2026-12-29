package v2index

import (
	"fmt"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

// serialPublishA is the previous Publish encoding: serial check and encode.
func serialPublishA(names []string) *run {
	for _, name := range names {
		if name == "" || strings.ContainsAny(name, "/\x00") || strings.HasPrefix(name, ".") || strings.HasSuffix(name, ".") || strings.Contains(name, "..") {
			panic("invalid")
		}
	}
	return serialRun(names)
}

func serialRun(names []string) *run {
	var w levelWriter
	w.r.data = make([]byte, 0, len(names)*16)
	for _, name := range names {
		w.add([]byte(name))
	}
	return w.finish()
}

func scaleNames(n int) []string {
	names := make([]string, n)
	for i := range names {
		names[i] = fmt.Sprintf("restart.host%04d.metric.%07d", i/1000, i)
	}
	return names
}

// The startup publication encodes block-aligned spans in parallel; the joined
// run must equal the serial encoding byte for byte and enumerate the same names.
func TestParallelRunMatchesSerial(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(7))
	for _, n := range []int{0, 1, blockNames, parallelMin*2 - 1, parallelMin*7 + 13} {
		names := scaleNames(n)
		if spans := parallelSpans(n, blockNames); n >= 2*parallelMin && len(spans) < 2 {
			t.Fatalf("n=%d not split: %v", n, spans)
		}
		got, want := newRun(names), serialRun(names)
		if got.n != want.n || !slices.Equal(got.data, want.data) || !slices.Equal(got.blocks, want.blocks) {
			t.Fatalf("n=%d parallel run differs from serial (n %d/%d, data %d/%d, blocks %d/%d)", n, got.n, want.n, len(got.data), len(want.data), len(got.blocks), len(want.blocks))
		}
		var c Catalog
		if err := c.Publish(1, names); err != nil {
			t.Fatal(err)
		}
		if !c.Snapshot().EqualNames(names) {
			t.Fatalf("n=%d published names differ", n)
		}
	}
	// Validation and order checks cover every span, not just the first.
	names := scaleNames(parallelMin * 7)
	bad := slices.Clone(names)
	bad[len(bad)-1] = "tail..bad"
	if _, err := sortedNames(bad); err == nil {
		t.Fatal("invalid name in the last span accepted")
	}
	swapped := slices.Clone(names)
	swapped[len(swapped)-1], swapped[len(swapped)-2] = swapped[len(swapped)-2], swapped[len(swapped)-1]
	if out, err := sortedNames(swapped); err != nil || !slices.Equal(out, names) {
		t.Fatal("unsorted last span not sorted")
	}
}

// V2_PUBLISH_NAMES=1000000,4000000 times serial (A) against parallel publication.
func TestPublishTiming(t *testing.T) {
	raw := os.Getenv("V2_PUBLISH_NAMES")
	if raw == "" {
		t.Skip("set V2_PUBLISH_NAMES")
	}
	for _, f := range slices.Collect(splitComma(raw)) {
		n, err := strconv.Atoi(f)
		if err != nil {
			t.Fatal(err)
		}
		names := scaleNames(n)
		// Startup publishes once, cold: time first runs, alternating arms.
		var serial, parallel []time.Duration
		for range 3 {
			runtime.GC()
			start := time.Now()
			_ = serialPublishA(names)
			serial = append(serial, time.Since(start))
			runtime.GC()
			start = time.Now()
			var c Catalog
			if err := c.Publish(1, names); err != nil {
				t.Fatal(err)
			}
			parallel = append(parallel, time.Since(start))
		}
		slices.Sort(serial)
		slices.Sort(parallel)
		t.Logf("PUBLISH names=%d procs=%d serialA median=%s (%d ns/name) parallel median=%s (%d ns/name)", n, runtime.GOMAXPROCS(0), serial[1].Round(time.Millisecond), serial[1].Nanoseconds()/int64(n), parallel[1].Round(time.Millisecond), parallel[1].Nanoseconds()/int64(n))
	}
}

func splitComma(s string) func(func(string) bool) {
	return func(yield func(string) bool) {
		for len(s) > 0 {
			i := 0
			for i < len(s) && s[i] != ',' {
				i++
			}
			if !yield(s[:i]) {
				return
			}
			s = s[min(i+1, len(s)):]
		}
	}
}
