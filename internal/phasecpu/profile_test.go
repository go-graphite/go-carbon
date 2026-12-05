package phasecpu

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"runtime/pprof"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/protobuf/encoding/protowire"
)

func msg(n protowire.Number, b []byte) []byte {
	return protowire.AppendBytes(protowire.AppendTag(nil, n, protowire.BytesType), b)
}
func num(n protowire.Number, v uint64) []byte {
	return protowire.AppendVarint(protowire.AppendTag(nil, n, protowire.VarintType), v)
}
func zipped(b []byte) []byte {
	var buf bytes.Buffer
	w := gzip.NewWriter(&buf)
	_, _ = w.Write(b)
	_ = w.Close()
	return buf.Bytes()
}
func fixture(labels ...[2]string) []byte {
	table := []string{"", "samples", "count", "cpu", "nanoseconds"}
	label := func(key, value string) []byte {
		k, v := len(table), len(table)+1
		table = append(table, key, value)
		return msg(3, append(num(1, uint64(k)), num(2, uint64(v))...))
	}
	var sample []byte
	sample = append(sample, msg(2, append(protowire.AppendVarint(nil, 7), protowire.AppendVarint(nil, 70000000)...))...)
	for _, l := range labels {
		sample = append(sample, label(l[0], l[1])...)
	}
	var raw []byte
	raw = append(raw, msg(1, append(num(1, 1), num(2, 2)...))...)
	raw = append(raw, msg(1, append(num(1, 3), num(2, 4)...))...)
	raw = append(raw, msg(2, sample)...)
	for _, s := range table {
		raw = append(raw, msg(6, []byte(s))...)
	}
	return zipped(raw)
}
func TestDecodePhasePrecedenceAndUnknown(t *testing.T) {
	for _, tt := range []struct {
		labels [][2]string
		want   Phase
	}{
		{nil, Other},
		{[][2]string{{"go_carbon_phase", "cache_insert"}}, CacheInsert},
		{[][2]string{{"go_carbon_phase", "writeout_warm_first"}}, WriteoutWarmFirst},
		{[][2]string{{"go_carbon_phase", "dynamic_metric_name"}}, Other},
		{[][2]string{{"go_carbon_phase", "receiver_tcp"}, {"persister_stage", "route"}}, Persister},
		{[][2]string{{"go_carbon_phase", "persister"}, {"persister_stage", "commit"}, {"pebble", "flush"}}, PebbleFlush},
		{[][2]string{{"pebble", "compact"}}, PebbleCompaction},
		{[][2]string{{"pebble", "wal-sync"}}, PebbleWAL},
	} {
		got, err := decode(fixture(tt.labels...))
		if err != nil {
			t.Fatal(err)
		}
		for p, v := range got {
			want := uint64(0)
			if Phase(p) == tt.want {
				want = 70000000
			}
			if v != want {
				t.Fatalf("labels %v phase %v: got %d want %d", tt.labels, Phase(p), v, want)
			}
		}
	}
}
func TestDecodeRejectsMalformed(t *testing.T) {
	for _, b := range [][]byte{nil, []byte("invalid"), zipped([]byte{0x12, 0xff}), zipped(nil)} {
		if _, err := decode(b); err == nil {
			t.Fatal("accepted malformed profile")
		}
	}
}
func TestLabelsInherited(t *testing.T) {
	Set(ReceiverTCP)
	defer Set(Other)
	ready, done := make(chan struct{}), make(chan struct{})
	go func() { close(ready); <-done }()
	<-ready
	var buf bytes.Buffer
	_ = pprof.Lookup("goroutine").WriteTo(&buf, 1)
	close(done)
	if !strings.Contains(buf.String(), `"go_carbon_phase":"receiver_tcp"`) {
		t.Fatal("goroutine label missing")
	}
}

func TestDutyBudget(t *testing.T) {
	for _, tt := range []struct {
		interval, window time.Duration
		valid            bool
	}{
		{time.Minute, time.Second, true}, {50 * time.Second, time.Second, false},
		{time.Minute, 1200 * time.Millisecond, false}, {2 * time.Minute, 2 * time.Second, true},
		{30 * time.Second, 500 * time.Millisecond, true}, {time.Minute, 0, false}, {0, time.Second, false},
	} {
		if err := Validate(tt.interval, tt.window); (err == nil) != tt.valid {
			t.Fatalf("interval %s window %s: %v", tt.interval, tt.window, err)
		}
	}
}

func TestProfilerLifecycleAndConflict(t *testing.T) {
	if _, err := Start(time.Second); err == nil {
		t.Fatal("accepted short interval")
	}
	p, err := Start(MinInterval)
	if err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(p)
	if _, err = reg.Gather(); err != nil {
		t.Fatal(err)
	}
	if _, err = Start(MinInterval); err == nil {
		t.Fatal("accepted duplicate profiler")
	}
	p.Stop()
	p.Stop()
	next, err := Start(MinInterval)
	if err != nil {
		t.Fatal(err)
	}
	next.Stop()
	var buf bytes.Buffer
	if err = pprof.StartCPUProfile(&buf); err != nil {
		t.Fatal(err)
	}
	p.capture(time.Second, time.Millisecond)
	if p.failures.Load() != 1 {
		t.Fatal("conflicting profile not counted")
	}
	pprof.StopCPUProfile()
	// The conflict did not stop the owner's CPU profiler.
	if _, err = decode(buf.Bytes()); err != nil {
		t.Fatal(err)
	}
}
func TestCaptureRealLabels(t *testing.T) {
	p := &Profiler{stop: make(chan struct{})}
	var wg sync.WaitGroup
	for _, phase := range []Phase{ReceiverTCP, CacheInsert} {
		wg.Go(func() {
			pprof.Do(context.Background(), pprof.Labels("go_carbon_phase", phase.String()), func(context.Context) {
				b := make([]byte, 256<<10)
				for range 2048 {
					sum := sha256.Sum256(b)
					copy(b, sum[:])
				}
			})
		})
	}
	p.capture(time.Second, time.Second)
	wg.Wait()
	if p.windows.Load() != 1 {
		t.Fatalf("capture failed: %d", p.failures.Load())
	}
	for _, phase := range []Phase{ReceiverTCP, CacheInsert} {
		if p.sampled[phase].Load() == 0 {
			t.Fatalf("no samples for %s", phase)
		}
	}
}
func TestDecodePhaseFromStack(t *testing.T) {
	const root = "github.com/go-graphite/go-carbon/"
	const pebble = "github.com/cockroachdb/pebble."
	const gc = "runtime.gcBgMarkWorker"
	const index = root + "carbonserver.(*CarbonserverListener).fileListUpdater"
	const persister = root + "persister.(*Whisper).worker"
	const cacheInsert = root + "cache.(*Cache).AddPoint"
	for _, tt := range []struct {
		name   string
		stack  [][]string
		labels [][2]string
		want   Phase
	}{
		{name: "state cache", stack: [][]string{{root + "internal/chunkstore.(*stateCache).locked"}}, want: MetadataCache},
		{name: "metadata decoding", stack: [][]string{{root + "internal/chunkstore.decodeStateRecord"}}, want: MetadataCache},
		{name: "cache insert", stack: [][]string{{cacheInsert}}, want: CacheInsert},
		{name: "internal cache insert", stack: [][]string{{root + "cache.(*Cache).add"}}, want: CacheInsert},
		{name: "queue get", stack: [][]string{{root + "cache.(*WriteoutQueue).get"}}, want: WriteoutQueue},
		{name: "queue scan", stack: [][]string{{root + "cache.(*Cache).makeQueueAt"}}, want: WriteoutQueue},
		{name: "GC worker", stack: [][]string{{"runtime.scanSpan"}, {gc}}, want: RuntimeGC},
		{name: "GC assist", stack: [][]string{{"runtime.gcAssistAlloc", "runtime.mallocgc"}, {persister}}, want: RuntimeGC},
		{name: "GC sweep", stack: [][]string{{"runtime.sweepone"}}, want: RuntimeGC},
		{name: "scheduler", stack: [][]string{{"runtime.runqgrab"}, {"runtime.findRunnable"}}, want: RuntimeScheduler},
		{name: "scavenger", stack: [][]string{{"runtime.madvise"}, {"runtime.bgscavenge"}}, want: RuntimeScavenger},
		{name: "Pebble ingest", stack: [][]string{{pebble + "(*DB).ingestApply"}}, want: PebbleIngest},
		{name: "Pebble compaction without label", stack: [][]string{{pebble + "(*DB).compact1"}}, want: PebbleCompaction},
		{name: "Pebble flush without label", stack: [][]string{{pebble + "(*DB).flush1"}}, want: PebbleFlush},
		{name: "persister without label", stack: [][]string{{"runtime.mallocgc"}, {persister}}, want: Persister},
		{name: "index without label", stack: [][]string{{index}}, want: Index},
		{name: "unknown frame", stack: [][]string{{"unrelated.decodeStateRecord"}}, want: Other},
		{name: "allocation alone stays other", stack: [][]string{{"runtime.mallocgc"}}, want: Other},
		{
			name:   "caller label before fallback",
			stack:  [][]string{{"runtime.gcAssistAlloc"}, {persister}},
			labels: [][2]string{{"go_carbon_phase", "carbonserver_render"}},
			want:   Render,
		},
		{
			name:  "explicit other permits fallback",
			stack: [][]string{{gc}}, labels: [][2]string{{"go_carbon_phase", "other"}}, want: RuntimeGC,
		},
		{
			name:  "stage label before fallback",
			stack: [][]string{{gc}}, labels: [][2]string{{"persister_stage", "commit"}}, want: Persister,
		},
		{
			name:  "Pebble label before frames",
			stack: [][]string{{gc}, {cacheInsert}}, labels: [][2]string{{"pebble", "flush"}}, want: PebbleFlush,
		},
		{
			name:  "existing frame after fallback in stack",
			stack: [][]string{{gc}, {cacheInsert}}, labels: [][2]string{{"go_carbon_phase", "receiver_tcp"}},
			want: CacheInsert,
		},
		{
			name:  "existing frame after fallback in inline location",
			stack: [][]string{{gc, cacheInsert}}, want: CacheInsert,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			for _, packed := range []bool{false, true} {
				got, err := decode(stackFixture(tt.stack, tt.labels, packed))
				if err != nil {
					t.Fatal(err)
				}
				var want [numPhases]uint64
				want[tt.want] = 20000000
				if got != want {
					t.Fatalf("packed=%v: got %v, want %v", packed, got, want)
				}
			}
		})
	}
}

func stackFixture(stack [][]string, labels [][2]string, packed bool) []byte {
	table := []string{"", "cpu", "nanoseconds"}
	addString := func(s string) uint64 {
		table = append(table, s)
		return uint64(len(table) - 1)
	}

	raw := msg(1, append(num(1, 1), num(2, 2)...))
	sample := num(2, 20000000)
	var ids []byte
	var function uint64
	for i, frames := range stack {
		loc := uint64(i + 1)
		if packed {
			ids = protowire.AppendVarint(ids, loc)
		} else {
			sample = append(sample, num(1, loc)...)
		}

		location := num(1, loc)
		for _, name := range frames {
			function++
			raw = append(raw, msg(5, append(num(1, function), num(2, addString(name))...))...)
			location = append(location, msg(4, num(1, function))...)
		}
		raw = append(raw, msg(4, location)...)
	}
	if packed {
		sample = append(sample, msg(1, ids)...)
	}
	for _, label := range labels {
		sample = append(sample, msg(3, append(num(1, addString(label[0])), num(2, addString(label[1]))...))...)
	}
	raw = append(raw, msg(2, sample)...)
	for _, s := range table {
		raw = append(raw, msg(6, []byte(s))...)
	}
	return zipped(raw)
}
