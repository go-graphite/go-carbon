package cache

import (
	"io"
	"strings"
	"testing"
	"unsafe"

	"github.com/go-graphite/go-carbon/points"
)

// Capture replay charges no extra name bytes for an active metric and covers the headers and name of a missing metric with at most 1 KiB of overhead beyond its name length.
func TestPerfCaptureReplayNamePrice(t *testing.T) {
	core := New()
	defer core.Stop()
	check := func(name string, minimum, maximum int64) {
		t.Helper()
		for _, price := range []int64{
			core.RecoveryMetricBytes([]byte(name)),
			core.ResolveRecoveryMetric([]byte(name)).OverheadBytes(),
			core.ResolveRecoveryMetricString(name).OverheadBytes(),
		} {
			if price < minimum || price > maximum {
				t.Errorf("metric name price is %d bytes for a %d-byte name, want %d–%d", price, len(name), minimum, maximum)
			}
		}
	}
	for _, name := range []string{"capture.short", "capture." + strings.Repeat("name.", 512) + "long"} {
		minimum := int64(unsafe.Sizeof(item{})+unsafe.Sizeof(points.Points{})) + int64(len(name))
		maximum := 1<<10 + int64(len(name))
		check(name, minimum, maximum)
		core.AddRecovered(points.OnePoint(name, 1, 1))
		check(name, 0, 0)
		if _, ok := core.PopNotConfirmed(name); !ok {
			t.Fatal("active metric missing from writeout")
		}
		check(name, minimum, maximum)
	}
}

type perfDumpWriter func([]byte) (int, error)

func (write perfDumpWriter) Write(data []byte) (int, error) { return write(data) }

// Both cache dump formats allow 1 concurrent reader of the same shard while writing a record.
func TestPerfDumpAllowsShardReader(t *testing.T) {
	core := New()
	t.Cleanup(core.Stop)
	const name = "dump.metric"
	core.Add(points.OnePoint(name, 42, 17))
	shard := core.GetShard(name)
	for format, dump := range map[string]func(io.Writer) error{"text": core.Dump, "binary": core.DumpBinary} {
		writes, reads := 0, 0
		if err := dump(perfDumpWriter(func(data []byte) (int, error) {
			writes++
			if shard.mu.TryRLock() {
				reads++
				shard.mu.RUnlock()
			}
			return len(data), nil
		})); err != nil {
			t.Fatal(err)
		}
		if writes == 0 || reads != writes {
			t.Fatalf("%s dump allowed %d shard reads during %d writes", format, reads, writes)
		}
	}
}

// The binary cache dump makes 1 write per metric record for 8 three-point series.
func TestPerfBinaryDumpWrites(t *testing.T) {
	core := New()
	t.Cleanup(core.Stop)
	const metrics = 8
	for suffix := range metrics {
		name := "dump.metric." + string(rune('a'+suffix))
		for point := range int64(3) {
			core.Add(points.OnePoint(name, 42, point+1))
		}
	}
	writes := 0
	if err := core.DumpBinary(perfDumpWriter(func(data []byte) (int, error) {
		writes++
		return len(data), nil
	})); err != nil {
		t.Fatal(err)
	}
	if writes != metrics {
		t.Fatalf("binary dump made %d writes for %d metrics", writes, metrics)
	}
}
