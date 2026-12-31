package carbon

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/whisperio"
	protov2 "github.com/go-graphite/protocol/carbonapi_v2_pb"
	"google.golang.org/protobuf/proto"
)

// TestV2WalkRSS runs one stage per process. See v2_walk_rss.sh for the opt-in
// fixture, baseline arms and profile capture. The HTTP client runs separately so
// its breadth-first frontier, response decoding and leaf set stay out of RSS.
func TestV2WalkRSS(t *testing.T) {
	mode := os.Getenv("V2_WALK_MODE")
	if mode == "" {
		t.Skip("opt-in walk RSS experiment")
	}
	if runtime.GOOS != "linux" {
		t.Skip("requires Linux /proc")
	}
	n, err := strconv.Atoi(os.Getenv("V2_WALK_NAMES"))
	root := os.Getenv("V2_WALK_ROOT")
	if err != nil || n < 1 || !filepath.IsAbs(root) {
		t.Fatal("requires V2_WALK_NAMES and an absolute V2_WALK_ROOT")
	}
	switch mode {
	case "seed":
		seedWalkStore(t, root, n)
	case "v1", "v2":
		measureWalk(t, root, mode, n)
	default:
		t.Fatal("unknown walk mode", mode)
	}
}

// Based on the existing classic scale fixture's long, hierarchical names.
// Each host has two metrics and three or four directory queries. Regions,
// racks and hosts give the upper levels progressively broader fan-out.
func walkMetricName(i int) string {
	host := i / 2
	path := fmt.Sprintf("services.svc%04d.nodes.region%02d.rack%03d.host%07d.requests", host/10000, host/1000%10, host/100%10, host)
	if host%2 != 0 {
		path += ".api"
	}
	return path + ".response." + [...]string{"count", "duration"}[i%2]
}

func seedWalkStore(t *testing.T, root string, n int) {
	t.Helper()
	ctx := t.Context()
	stamp := time.Now().Unix() - 15
	originals := filepath.Join(root, "empty-originals")
	if err := os.Mkdir(originals, 0700); err != nil {
		t.Fatal(err)
	}
	db, err := store.Open(filepath.Join(root, "classic"), store.Options{
		ExactBlocks: true, CacheSize: 64 << 20, MemTableSize: 32 << 20,
		SyncInterval: time.Second, IncrementalSource: originals, TimeBuckets: true,
		Continuation: &whisperio.ContinuationCodec{ReuseBlockKeys: true, DirectLateWrites: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	digest := sha256.New()
	var metricBytes int
	for i := range n {
		name := walkMetricName(i)
		metricBytes += len(name)
		fmt.Fprintln(digest, name)
		if _, err := db.Create(ctx, store.MetricConfig{
			Name: name, Retentions: []store.Retention{{Step: 1, Count: 86400}},
			AggregationMethod: store.Last, XFilesFactor: .5,
		}); err != nil {
			t.Fatal(err)
		}
		if err := db.UpdateMany(ctx, name, []store.Point{{Timestamp: stamp, Value: math.Float64frombits(0x8000000000000000)}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := db.Checkpoint(filepath.Join(root, "classic-copy")); err != nil {
		t.Fatal(err)
	}
	// A directory copy includes Pebble's LOCK. Checkpoint omits it, and
	// Pebble's read-only open requires it to exist.
	lock, err := os.OpenFile(filepath.Join(root, "classic-copy", "LOCK"), os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
	fixture := fmt.Sprintf("%d %x\n", stamp, digest.Sum(nil))
	if err := os.WriteFile(filepath.Join(root, "fixture"), []byte(fixture), 0600); err != nil {
		t.Fatal(err)
	}
	fmt.Printf("WALK_FIXTURE names=%d average_name_bytes=%.2f\n", n, float64(metricBytes)/float64(n))
}

func walkApp(t *testing.T, root, work, mode string) *App {
	t.Helper()
	app := v2TestApp(t, work)
	cfg := app.Config
	cfg.Common.MaxCPU = 8
	cfg.Whisper.Enabled = true
	cfg.Whisper.StorageBackend = "pebble-chunk"
	cfg.Whisper.StoreDir = filepath.Join(root, "classic")
	cfg.Whisper.StoreEncoding = "exact"
	cfg.Whisper.DataDir = filepath.Join(root, "empty-originals")
	cfg.Whisper.FLock = true
	cfg.Whisper.StoreIncrementalMigration = true
	cfg.Whisper.StoreTimeBuckets = true
	cfg.Whisper.StoreCacheSize = 64 << 20
	cfg.Whisper.StoreMemTableSize = 32 << 20
	cfg.V2.Shards, cfg.V2.Producers = 8, 8
	cfg.V2.L0Dir = filepath.Join(work, "l0")
	cfg.Carbonserver.QueryCacheEnabled = false
	cfg.Carbonserver.FindCacheEnabled = false
	cfg.Carbonserver.GlobCacheEnabled = false
	cfg.Carbonserver.NoServiceWhenIndexIsNotReady = true
	cfg.Carbonserver.FileListCache = filepath.Join(work, "files.gzip")
	cfg.Carbonserver.FileListCacheVersion = 2
	if mode == "v2" {
		cfg.Whisper.StoreDir = filepath.Join(root, "classic-copy")
	} else {
		cfg.V2.Enabled = false
		cfg.Tcp.Enabled = false
	}
	return app
}

func measureWalk(t *testing.T, root, mode string, n int) {
	t.Helper()
	fixture, err := os.ReadFile(filepath.Join(root, "fixture"))
	if err != nil {
		t.Fatal(err)
	}
	var stamp int64
	var wantDigest string
	if _, err = fmt.Sscan(string(fixture), &stamp, &wantDigest); err != nil {
		t.Fatal(err)
	}
	work := t.TempDir()
	app := walkApp(t, root, work, mode)
	cfg := app.Config
	started := time.Now()
	sample := newWalkSampler(t, work)
	if err := app.Start(); err != nil {
		t.Fatal(err)
	}
	defer app.Stop()

	copiedView := false
	if app.v2 != nil {
		copiedView = app.v2.reader.HasPreparedCopiedView()
	}
	deadline := time.Now().Add(time.Minute)
	for {
		catalogReady := app.v2 == nil || app.v2.catalog.Snapshot().Len() == n
		if catalogReady && app.Carbonserver.CurrentFileIndex() != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("discovery did not reach readiness")
		}
		sample.read("startup")
		time.Sleep(25 * time.Millisecond)
	}
	gcPercent := []metrics.Sample{{Name: "/gc/gogc:percent"}}
	metrics.Read(gcPercent)
	fmt.Printf("WALK_READY mode=%s names=%d when_cet=%s ready_s=%.3f copied_view=%t id_keys=%t mapped=%t gomaxprocs=%d gogc=%d\n",
		mode, n, time.Now().In(time.FixedZone("CET", 3600)).Format(time.RFC3339), time.Since(started).Seconds(),
		copiedView, cfg.V2.IDKeys, app.Carbonserver.HasMappedIndex(), runtime.GOMAXPROCS(0), gcPercent[0].Value.Uint64())

	url := "http://" + app.Carbonserver.HTTPListener().Addr().String()
	var completed atomic.Bool
	sample.read("ready")
	cmd := exec.CommandContext(t.Context(), "python3", "-B", "v2_walk_rss_client.py", url, strconv.Itoa(n), wantDigest)
	var client bytes.Buffer
	cmd.Stdout, cmd.Stderr = &client, &client
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		err := cmd.Wait()
		completed.Store(true)
		done <- err
	}()
	tick := time.NewTicker(25 * time.Millisecond)
	defer tick.Stop()
walk:
	for {
		select {
		case err := <-done:
			fmt.Print(client.String())
			if err != nil {
				t.Fatal(err)
			}
			break walk
		case <-tick.C:
			if !completed.Load() {
				sample.read("walk")
			}
		}
	}
	sample.read("end")
	runtime.GC()
	sample.read("forced_gc")
	sample.finish()

	// Probe both paths at evenly spaced hosts after the measurement window.
	digest := sha256.New()
	step := max(1, n/32)
	for i := 0; i < n; i += step {
		name := walkMetricName(i)
		path := fmt.Sprintf("/render/?format=protobuf&target=%s&from=%d&until=%d", name, stamp-1, stamp+2)
		b := v2HTTP(t, app, path)
		var result protov2.MultiFetchResponse
		if err := proto.Unmarshal(b, &result); err != nil {
			t.Fatal(err)
		}
		if len(result.Metrics) != 1 || result.Metrics[0].Name != name {
			t.Fatalf("missing render for %s: %v", name, &result)
		}
		metric := result.Metrics[0]
		if metric.StepTime < 1 {
			t.Fatalf("invalid render step for %s: %v", name, metric)
		}
		point := int((stamp - int64(metric.StartTime)) / int64(metric.StepTime))
		if point < 0 || point >= len(metric.Values) || point >= len(metric.IsAbsent) || metric.IsAbsent[point] || math.Float64bits(metric.Values[point]) != 1<<63 {
			t.Fatalf("missing -0 render for %s: %v", name, metric)
		}
		digest.Write(b)
	}
	fmt.Printf("WALK_RENDER sha256=%x\n", digest.Sum(nil))
}

func TestV2CopiedClassicMappedIndex(t *testing.T) {
	root, work := t.TempDir(), t.TempDir()
	const names = 6
	seedWalkStore(t, root, names)
	for _, phase := range []string{"cold", "restart", "manifest_error"} {
		t.Run(phase, func(t *testing.T) {
			wantMapped := phase != "manifest_error"
			if !wantMapped {
				work = t.TempDir()
				// An existing directory blocks the atomic manifest rename
				// after the ordered inventory has already been consumed.
				if err := os.Mkdir(filepath.Join(work, ".files.gzip.snapshot.json"), 0700); err != nil {
					t.Fatal(err)
				}
			}
			app := walkApp(t, root, work, "v2")
			if err := app.Start(); err != nil {
				t.Fatal(err)
			}
			defer app.Stop()
			deadline := time.Now().Add(10 * time.Second)
			for app.Carbonserver.CurrentFileIndex() == nil && time.Now().Before(deadline) {
				time.Sleep(5 * time.Millisecond)
			}
			if wantMapped && !app.Carbonserver.HasMappedIndex() {
				t.Fatal("classic inventory did not use a mapped snapshot")
			}
			if !wantMapped && app.Carbonserver.HasMappedIndex() {
				t.Fatal("classic inventory mapped a snapshot despite the manifest error")
			}
			var list struct{ Metrics []string }
			if err := json.Unmarshal(v2HTTP(t, app, "/metrics/list/?format=json"), &list); err != nil {
				t.Fatal(err)
			}
			if len(list.Metrics) != names {
				t.Fatalf("classic inventory has %d names, want %d", len(list.Metrics), names)
			}
			for i, name := range list.Metrics {
				if want := walkMetricName(i); name != want {
					t.Fatalf("list[%d]=%q, want %q", i, name, want)
				}
			}
		})
	}
}

type walkSample struct {
	Phase    string  `json:"phase"`
	Elapsed  float64 `json:"elapsed_s"`
	RSS      uint64  `json:"rss_kib"`
	Anon     uint64  `json:"anon_kib"`
	File     uint64  `json:"file_kib"`
	Shmem    uint64  `json:"shmem_kib"`
	HWM      uint64  `json:"hwm_kib"`
	Heap     uint64  `json:"go_heap_bytes"`
	Live     uint64  `json:"gc_live_bytes"`
	Goal     uint64  `json:"gc_goal_bytes"`
	Retained uint64  `json:"go_runtime_unreleased_bytes"`
	Alloc    uint64  `json:"go_alloc_bytes"`
	GCCPU    float64 `json:"gc_cpu_s"`
	CPU      float64 `json:"process_cpu_s"`
}

type walkSampler struct {
	t             *testing.T
	metrics       []metrics.Sample
	start, logged time.Time
	peak          walkSample
	peakProfile   walkSample
	profileDir    string
}

func newWalkSampler(t *testing.T, path string) *walkSampler {
	ss := []metrics.Sample{
		{Name: "/memory/classes/heap/objects:bytes"},
		{Name: "/gc/heap/live:bytes"},
		{Name: "/gc/heap/goal:bytes"},
		{Name: "/memory/classes/total:bytes"},
		{Name: "/memory/classes/heap/released:bytes"},
		{Name: "/gc/heap/allocs:bytes"},
		{Name: "/cpu/classes/gc/total:cpu-seconds"},
	}
	s := &walkSampler{t: t, metrics: ss, start: time.Now()}
	if os.Getenv("V2_WALK_PROFILE") == "1" {
		s.profileDir = path
	}
	return s
}

func (s *walkSampler) read(phase string) {
	s.t.Helper()
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		s.t.Fatal(err)
	}
	a := walkSample{Phase: phase, Elapsed: time.Since(s.start).Seconds()}
	for line := range strings.SplitSeq(string(b), "\n") {
		key, value, _ := strings.Cut(line, ":")
		switch key {
		case "VmRSS", "RssAnon", "RssFile", "RssShmem", "VmHWM":
			fields := strings.Fields(value)
			kib, err := strconv.ParseUint(fields[0], 10, 64)
			if err != nil {
				s.t.Fatal(err)
			}
			switch key {
			case "VmRSS":
				a.RSS = kib
			case "RssAnon":
				a.Anon = kib
			case "RssFile":
				a.File = kib
			case "RssShmem":
				a.Shmem = kib
			case "VmHWM":
				a.HWM = kib
			}
		}
	}
	if a.RSS == 0 {
		s.t.Fatal("no RSS in /proc/self/status")
	}
	metrics.Read(s.metrics)
	a.Heap = s.metrics[0].Value.Uint64()
	a.Live = s.metrics[1].Value.Uint64()
	a.Goal = s.metrics[2].Value.Uint64()
	a.Retained = s.metrics[3].Value.Uint64() - s.metrics[4].Value.Uint64()
	a.Alloc = s.metrics[5].Value.Uint64()
	a.GCCPU = s.metrics[6].Value.Float64()
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		s.t.Fatal(err)
	}
	a.CPU = float64(ru.Utime.Nano()+ru.Stime.Nano()) / 1e9
	if phase == "ready" || phase == "walk" || phase == "end" {
		if a.RSS > s.peak.RSS {
			s.peak = a
		}
	}
	if phase != "walk" && phase != "startup" || time.Since(s.logged) >= 500*time.Millisecond {
		printWalkSample("WALK_SAMPLE", a)
		s.logged = time.Now()
	}
	if s.profileDir != "" {
		switch {
		case phase == "end" || phase == "forced_gc":
			s.profile(phase)
		case phase == "walk" && a.RSS >= s.peakProfile.RSS+8*1024 || phase == "ready":
			s.profile("peak")
			s.peakProfile = a
		}
	}
}

func printWalkSample(label string, a walkSample) {
	b, _ := json.Marshal(a)
	fmt.Printf("%s %s\n", label, b)
}

func (s *walkSampler) profile(phase string) {
	s.t.Helper()
	f, err := os.Create(filepath.Join(s.profileDir, phase+".pprof"))
	if err != nil {
		s.t.Fatal(err)
	}
	profileErr := pprof.WriteHeapProfile(f)
	if err := f.Close(); err != nil {
		s.t.Fatal(err)
	}
	if profileErr != nil {
		s.t.Fatal(profileErr)
	}
}

func (s *walkSampler) finish() {
	s.t.Helper()
	printWalkSample("WALK_PEAK", s.peak)
	if s.profileDir == "" {
		return
	}
	printWalkSample("WALK_PEAK_PROFILE", s.peakProfile)
	for _, phase := range []string{"peak", "end", "forced_gc"} {
		b, err := os.ReadFile(filepath.Join(s.profileDir, phase+".pprof"))
		if err != nil {
			s.t.Fatal(err)
		}
		fmt.Printf("WALK_PPROF %s %s\n", phase, hex.EncodeToString(b))
	}
}
