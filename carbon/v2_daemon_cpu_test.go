package carbon

import (
	"math"
	"net"
	"os"
	"runtime"
	"runtime/pprof"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/persister"
)

const (
	v2CPUNames       = 1_000_000
	v2CPURate        = 26_933 // 1.616 points per name per event minute
	v2CPUConnections = 8
	v2CPUBatchPeriod = 100 * time.Millisecond
)

// TestV2DaemonWriteCPU measures the app process, with a paced plaintext load
// generator in a child test process. Run only on a dedicated test host:
//
//	V2_DAEMON_CPU=1 go test -count=1 -v -run '^TestV2DaemonWriteCPU$' ./carbon
//
// V2_DAEMON_CPU_PROFILE optionally writes a CPU profile of the same steady window.
func TestV2DaemonWriteCPU(t *testing.T) {
	if os.Getenv("V2_DAEMON_CPU") != "1" {
		t.Skip("set V2_DAEMON_CPU=1 for the paced daemon measurement")
	}
	warmup := v2CPUTime(t, "V2_DAEMON_CPU_WARMUP", 80*time.Second)
	window := v2CPUTime(t, "V2_DAEMON_CPU_WINDOW", 160*time.Second)
	root := t.TempDir()
	app := v2TestApp(t, root)
	setV2Mode(app, v2Only)
	c := app.Config
	c.Common.MaxCPU = runtime.GOMAXPROCS(0)
	c.Common.MetricInterval = &Duration{time.Hour}
	c.Common.MetricEndpoint = "local"
	c.V2.Producers, c.V2.Shards = 0, 0 // same one-per-P geometry as the kit
	c.V2.IDKeys = true
	c.V2.L0Dir = root + "/l0"
	c.V2.SealInterval = &Duration{10 * time.Second}
	c.V2.SealMaxRows = 2_097_152
	c.Carbonserver.QueryCacheEnabled = false
	c.Carbonserver.FindCacheEnabled = false
	c.Prometheus.Enabled = false
	// All generated names match the kit's ten-secondly schema and average
	// aggregation rule, with xFilesFactor zero.
	schema := root + "/bench-schemas.conf"
	if err := os.WriteFile(schema, []byte("[ten_secondly]\npattern = .*\nretentions = 10s:2d,1m:14d,30m:2y\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var err error
	c.Whisper.Schemas, err = persister.ReadWhisperSchemas(schema)
	if err != nil {
		t.Fatal(err)
	}
	aggregation := root + "/bench-aggregation.conf"
	if err := os.WriteFile(aggregation, []byte("[average]\npattern = .*\naggregationMethod = average\nxFilesFactor = 0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	c.Whisper.Aggregation, err = persister.ReadWhisperAggregation(aggregation)
	if err != nil {
		t.Fatal(err)
	}
	if err := app.Start(); err != nil {
		t.Fatal(err)
	}
	defer app.Stop()

	start := time.Now().Add(2 * time.Second)
	end := start.Add(warmup + window + time.Second)
	cmd := testCommand(t, "-test.run=^TestV2DaemonWriteCPULoad$")
	cmd.Env = append(os.Environ(),
		"V2_DAEMON_CPU_TARGET="+app.v2.server.Addr().String(),
		"V2_DAEMON_CPU_START="+start.Format(time.RFC3339Nano),
		"V2_DAEMON_CPU_END="+end.Format(time.RFC3339Nano),
	)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	loadDone := make(chan error, 1)
	go func() { loadDone <- cmd.Wait() }()
	defer func() {
		if loadDone != nil {
			_ = cmd.Process.Kill()
			<-loadDone
		}
	}()
	wait := func(until time.Time) {
		t.Helper()
		timer := time.NewTimer(time.Until(until))
		defer timer.Stop()
		select {
		case err := <-loadDone:
			loadDone = nil
			t.Fatalf("load generator ended before the window: %v", err)
		case <-app.v2.server.Done():
			t.Fatalf("receiver stopped: %+v", app.v2.server.Stats())
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		case <-timer.C:
		}
	}
	wait(start.Add(warmup))
	if got := app.v2.catalog.Snapshot().Len(); got != v2CPUNames {
		t.Fatalf("warm catalog has %d names, want %d", got, v2CPUNames)
	}
	stopProfile := func() {}
	if path := os.Getenv("V2_DAEMON_CPU_PROFILE"); path != "" {
		f, err := os.Create(path)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if err := pprof.StartCPUProfile(f); err != nil {
			t.Fatal(err)
		}
		stopProfile = sync.OnceFunc(pprof.StopCPUProfile)
		defer stopProfile()
	}
	partStats := func() (runs, bytes uint64) {
		for _, s := range app.v2.store.Core.PartGCStats() {
			if s.Error != "" {
				t.Fatal(s.Error)
			}
			runs += s.MergeRuns
			bytes += s.MergeReadBytes
		}
		return runs, bytes
	}
	var mem0, mem1 runtime.MemStats
	runtime.ReadMemStats(&mem0)
	merges0, mergeBytes0 := partStats()
	core0 := app.v2.store.Core.Observe()
	accepted0 := app.v2.server.Stats().Accepted
	cpu0, _ := v2CPUUsage(t)
	measuredStart := time.Now()
	wait(start.Add(warmup + window))
	measuredEnd := time.Now()
	cpu1, maxRSS := v2CPUUsage(t)
	stats := app.v2.server.Stats()
	core1 := app.v2.store.Core.Observe()
	merges1, mergeBytes1 := partStats()
	runtime.ReadMemStats(&mem1)
	stopProfile()

	accepted := stats.Accepted - accepted0
	elapsed := measuredEnd.Sub(measuredStart).Seconds()
	if math.Abs(float64(accepted)/elapsed/v2CPURate-1) > 0.02 || stats.Connections != v2CPUConnections {
		t.Fatalf("expected %d points/s across %d connections over %.2fs, accepted %d: %+v", v2CPURate, v2CPUConnections, elapsed, accepted, stats)
	}
	committed := core1.CommittedPoints - core0.CommittedPoints
	if core1.DurableSeals == core0.DurableSeals || math.Abs(float64(committed)-float64(accepted)) > v2CPURate*12 {
		t.Fatalf("durable seals or committed points did not keep pace: accepted=%d committed=%d before=%+v after=%+v", accepted, committed, core0, core1)
	}
	t.Logf("V2_DAEMON_CPU when=%s names=%d cpus=%d connections=%d window_s=%.3f accepted=%d committed=%d cpu_s=%.6f cpu_s_per_million=%.6f seals=%d merges=%d merge_read_bytes=%d buffered_start=%d buffered_end=%d alloc_bytes_per_point=%.3f alloc_objects_per_point=%.3f gc_cycles=%d max_rss_kib=%d",
		measuredEnd.Format(time.RFC3339), v2CPUNames, c.Common.MaxCPU, stats.Connections, elapsed, accepted, committed, cpu1-cpu0, (cpu1-cpu0)*1e6/float64(accepted),
		core1.DurableSeals-core0.DurableSeals, merges1-merges0, mergeBytes1-mergeBytes0, core0.BufferedPoints, core1.BufferedPoints,
		float64(mem1.TotalAlloc-mem0.TotalAlloc)/float64(accepted), float64(mem1.Mallocs-mem0.Mallocs)/float64(accepted), mem1.NumGC-mem0.NumGC, maxRSS)

	err = <-loadDone
	loadDone = nil
	if err != nil {
		t.Fatal(err)
	}
	total := v2CPULoadPoints(int(end.Sub(start) / v2CPUBatchPeriod))
	deadline := time.NewTimer(5 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(20 * time.Millisecond)
	defer tick.Stop()
	for stats = app.v2.server.Stats(); stats.Accepted < uint64(total); stats = app.v2.server.Stats() {
		select {
		case <-tick.C:
		case <-deadline.C:
			t.Fatalf("accepted %d of %d offered points: %+v", stats.Accepted, total, stats)
		case <-app.v2.server.Done():
			t.Fatalf("receiver stopped: %+v", stats)
		}
	}
	if stats.Accepted != uint64(total) || stats.Rejected+stats.ParseErrors+stats.TransportErrors+stats.SinkErrors != 0 ||
		app.v2.metrics.rejectedNames.Load()+app.v2.metrics.futureDropped.Load()+app.Cache.NameTooLongRejectedPoints() != 0 {
		t.Fatalf("did not accept all %d offered points: %+v", total, stats)
	}
}

func v2CPUTime(t *testing.T, key string, fallback time.Duration) time.Duration {
	t.Helper()
	if value := os.Getenv(key); value != "" {
		d, err := time.ParseDuration(value)
		if err != nil || d < 40*time.Second || d%time.Second != 0 {
			t.Fatalf("%s must be a whole number of seconds, at least 40s", key)
		}
		return d
	}
	return fallback
}

func v2CPUUsage(t *testing.T) (float64, int64) {
	t.Helper()
	var usage syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &usage); err != nil {
		t.Fatal(err)
	}
	return float64(usage.Utime.Nano()+usage.Stime.Nano()) / 1e9, usage.Maxrss
}

func v2CPULoadPoints(batches int) int {
	return batches * v2CPURate / int(time.Second/v2CPUBatchPeriod)
}

func TestV2DaemonWriteCPULoad(t *testing.T) {
	addr := os.Getenv("V2_DAEMON_CPU_TARGET")
	if addr == "" {
		t.Skip("daemon measurement load child")
	}
	start, err := time.Parse(time.RFC3339Nano, os.Getenv("V2_DAEMON_CPU_START"))
	if err != nil {
		t.Fatal(err)
	}
	end, err := time.Parse(time.RFC3339Nano, os.Getenv("V2_DAEMON_CPU_END"))
	if err != nil {
		t.Fatal(err)
	}
	batches := int(end.Sub(start) / v2CPUBatchPeriod)
	var wg sync.WaitGroup
	for worker := range v2CPUConnections {
		wg.Go(func() {
			conn, err := net.DialTimeout("tcp", addr, 3*time.Second)
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			buf := make([]byte, 0, 32<<10)
			// Offset senders so the aggregate stream is paced instead of one
			// burst per batch period. Each owns a disjoint name permutation.
			offset := time.Duration(worker) * v2CPUBatchPeriod / v2CPUConnections
			for batch := range batches {
				sendAt := start.Add(time.Duration(batch)*v2CPUBatchPeriod + offset)
				time.Sleep(time.Until(sendAt))
				stamp := sendAt.Truncate(10 * time.Second).Unix()
				buf = buf[:0]
				for i := v2CPULoadPoints(batch); i < v2CPULoadPoints(batch+1); i++ {
					if i%v2CPUConnections != worker {
						continue
					}
					id := int64(i%v2CPUNames) * 707129 % v2CPUNames
					buf = append(buf, "bench.prod.region-"...)
					buf = strconv.AppendInt(buf, id%23, 10)
					buf = append(buf, ".cluster-"...)
					buf = strconv.AppendInt(buf, id%311, 10)
					buf = append(buf, ".host-"...)
					buf = strconv.AppendInt(buf, id, 10)
					buf = append(buf, ".ten_secondly.requests "...)
					buf = strconv.AppendFloat(buf, float64((id+13*(stamp/10))%997)/4, 'f', -1, 64)
					buf = append(buf, ' ')
					buf = strconv.AppendInt(buf, stamp, 10)
					buf = append(buf, '\n')
				}
				if err := conn.SetWriteDeadline(sendAt.Add(3 * time.Second)); err != nil {
					t.Error(err)
					return
				}
				if n, err := conn.Write(buf); err != nil || n != len(buf) {
					t.Errorf("sender %d wrote %d/%d bytes: %v", worker, n, len(buf), err)
					return
				}
			}
		})
	}
	wg.Wait()
}
