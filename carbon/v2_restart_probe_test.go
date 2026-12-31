package carbon

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/v2dict"
)

// TestV2ColdFindProbe seeds or reopens a crash fixture. Set V2_PROBE_FIXTURE
// to an absolute, private path. Set V2_PROBE_SEED=1 to create it. Subsequent
// runs copy the fixture into t.TempDir before opening it.
func TestV2ColdFindProbe(t *testing.T) {
	fixture := os.Getenv("V2_PROBE_FIXTURE")
	if fixture == "" {
		t.Skip("set V2_PROBE_FIXTURE to run the restart probe")
	}
	if !filepath.IsAbs(fixture) {
		t.Fatal("V2_PROBE_FIXTURE must be absolute")
	}
	n := 10_000_000
	if value := os.Getenv("V2_PROBE_NAMES"); value != "" {
		var err error
		n, err = strconv.Atoi(value)
		if err != nil || n < 240 {
			t.Fatalf("invalid V2_PROBE_NAMES %q", value)
		}
	}
	switch {
	case os.Getenv("V2_PROBE_CHILD") == "1":
		seedV2ColdFind(t, fixture, n)
	case os.Getenv("V2_PROBE_SEED") == "1":
		startV2ColdFindFixture(t, fixture)
	default:
		measureV2ColdFind(t, fixture, n)
	}
}

func coldFindProbeApp(t *testing.T, root string) *App {
	t.Helper()
	a := v2TestApp(t, root)
	a.Config.Common.MaxCPU = runtime.GOMAXPROCS(0)
	a.Config.Common.MetricInterval = &Duration{time.Hour}
	a.Config.V2.Shards, a.Config.V2.Producers = 16, 8
	a.Config.V2.L0Dir = filepath.Join(root, "l0")
	a.Config.Carbonserver.FindCacheEnabled = false
	return a
}

func coldFindProbeName(i int) string {
	return fmt.Sprintf("app%02d.aggregations.hourly.resourcecontrol.scheduler.secondly.traffic.pods.persona.svc-%03d.env.prod.cluster-%02d.pod.api-%08d.pv_sum.count", i%4, i%97, i%13, i)
}

func startV2ColdFindFixture(t *testing.T, root string) {
	t.Helper()
	if err := os.Mkdir(root, 0700); err != nil {
		t.Fatal(err)
	}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	defer w.Close()
	child := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestV2ColdFindProbe$", "-test.v", "-test.timeout=18m")
	child.Env = append(os.Environ(), "V2_PROBE_CHILD=1")
	child.Stdout, child.Stderr = os.Stdout, os.Stderr
	child.ExtraFiles = []*os.File{w}
	if err := child.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if child.ProcessState == nil {
			_ = child.Process.Kill()
			_ = child.Wait()
		}
	}()
	_ = w.Close()
	var done [1]byte
	if _, err := io.ReadFull(r, done[:]); err != nil || done[0] != 1 {
		t.Fatalf("fixture exited before sealing: %v", err)
	}
	if err := child.Process.Kill(); err != nil {
		t.Fatal(err)
	}
	var killed *exec.ExitError
	if err := child.Wait(); !errors.As(err, &killed) || killed.ExitCode() != -1 {
		t.Fatalf("fixture did not exit on SIGKILL: %v", err)
	}
	t.Log("sealed fixture process killed and reaped")
}

func seedV2ColdFind(t *testing.T, root string, n int) {
	t.Helper()
	stamp := time.Now().Truncate(time.Minute).Add(-2 * time.Minute).Unix()
	a := coldFindProbeApp(t, root)
	if err := a.Start(); err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("tcp", a.v2.server.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	w := bufio.NewWriterSize(conn, 1<<20)
	for i := range n {
		if _, err := fmt.Fprintf(w, "%s %d %d\n", coldFindProbeName(i), i, stamp); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(14 * time.Minute); ; {
		stats := a.v2.server.Stats()
		if stats.Rejected+stats.ParseErrors+stats.TransportErrors+stats.SinkErrors != 0 || time.Now().After(deadline) {
			t.Fatalf("receiver did not accept the fixture: %+v", stats)
		}
		if stats.Accepted == uint64(n) {
			break
		}
		select {
		case <-a.v2.server.Done():
			t.Fatalf("receiver stopped: %+v", a.v2.server.Stats())
		case <-time.After(100 * time.Millisecond):
		}
	}
	if err := a.v2.server.Fence(func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	for {
		merged, err := a.v2.store.Core.ForceMerge()
		if err != nil {
			t.Fatal(err)
		}
		if merged == 0 {
			break
		}
	}
	// The v2 reference predates the discovery dictionary accessor.
	if core, ok := any(a.v2.store.Core).(interface{ DiscoveryDictionary() *v2dict.Dict }); ok {
		d := core.DiscoveryDictionary()
		if d == nil {
			t.Fatal("fixture is missing its discovery dictionary")
		}
		if err := d.Flush(); err != nil {
			t.Fatal(err)
		}
		d.Merge()
		if err := d.MergeAll(); err != nil {
			t.Fatal(err)
		}
	}
	for deadline := time.Now().Add(2 * time.Minute); a.v2.catalog.Snapshot().Len() != n; {
		if time.Now().After(deadline) {
			t.Fatalf("fixture published %d of %d names", a.v2.catalog.Snapshot().Len(), n)
		}
		time.Sleep(25 * time.Millisecond)
	}
	if err := os.WriteFile(filepath.Join(root, "probe.stamp"), strconv.AppendInt(nil, stamp, 10), 0600); err != nil {
		t.Fatal(err)
	}
	fmt.Printf("fixture names=%d stats=%+v durable_seals=%d\n", n, a.v2.server.Stats(), a.v2.store.Core.Observe().DurableSeals)
	ready := os.NewFile(3, "fixture-ready")
	if _, err := ready.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	_ = ready.Close()
	// The parent stops the process at this exact durable boundary.
	select {}
}

type coldFindProbeResult struct {
	elapsed           time.Duration
	pre, exact, valid bool
}

func measureV2ColdFind(t *testing.T, fixture string, n int) {
	t.Helper()
	root := t.TempDir()
	// The fixture is fully sealed. Copy the durable store only, since the
	// separate L0 directory contains a marker tied to the fixture's path.
	if output, err := exec.CommandContext(t.Context(), "cp", "-a", "--reflink=auto", filepath.Join(fixture, "v2"), root).CombinedOutput(); err != nil {
		t.Fatalf("copy fixture: %v: %s", err, output)
	}
	stampText, err := os.ReadFile(filepath.Join(fixture, "probe.stamp"))
	if err != nil {
		t.Fatal(err)
	}
	stamp, err := strconv.ParseInt(string(stampText), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	a := coldFindProbeApp(t, root)
	profiles := os.Getenv("V2_PROBE_PROFILES")
	writeProfile := func(kind, suffix string) {
		t.Helper()
		f, err := os.Create(filepath.Join(profiles, kind+suffix+".pb"))
		if err != nil {
			t.Fatal(err)
		}
		if err := errors.Join(pprof.Lookup(kind).WriteTo(f, 0), f.Close()); err != nil {
			t.Fatal(err)
		}
	}
	started := time.Now()
	if err := a.Start(); err != nil {
		t.Fatal(err)
	}
	ready := time.Now()
	defer a.Stop()
	publishedAtReady := a.v2.catalog.Snapshot().Len() == n
	t.Logf("probe when=%s ready=%s names=%d cpus=%d initial_revision=%d", started.In(time.FixedZone("CET", 3600)).Format(time.RFC3339), ready.Sub(started), n, runtime.GOMAXPROCS(0), a.v2.catalog.Snapshot().Revision())
	sample := func(at time.Duration) {
		data, err := os.ReadFile("/proc/self/status")
		if err != nil {
			t.Error(err)
			return
		}
		for line := range bytes.Lines(data) {
			if rss, ok := bytes.CutPrefix(line, []byte("RssAnon:")); ok {
				t.Logf("sample at=%s actual=%s rss_anon=%s names=%d", at, time.Since(ready).Round(time.Millisecond), bytes.TrimSpace(rss), a.v2.catalog.Snapshot().Len())
				return
			}
		}
		t.Error("RssAnon missing")
	}
	sample(0)

	addr := "http://" + a.Carbonserver.HTTPListener().Addr().String()
	client := &http.Client{Timeout: 75 * time.Second}
	isBase := os.Getenv("V2_PROBE_REFERENCE") == "1"
	request := func(path string) ([]byte, error) {
		resp, err := client.Get(addr + path)
		if err != nil {
			return nil, err
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			return nil, fmt.Errorf("%s: read HTTP %d response: %w", path, resp.StatusCode, err)
		}
		if resp.StatusCode != http.StatusOK {
			return nil, fmt.Errorf("%s: HTTP %d: %.140s", path, resp.StatusCode, body)
		}
		return body, nil
	}
	runWave := func(offset int, results []coldFindProbeResult) {
		var wg sync.WaitGroup
		for worker := range 12 {
			wg.Go(func() {
				for k := worker; k < len(results); k += 12 {
					metric := coldFindProbeName(int(uint64(k+offset) * 2654435761 % uint64(n)))
					exact := k%4 != 0
					query := metric
					if !exact {
						query = metric[:strings.LastIndexByte(metric, '.')] + ".*"
					}
					path := "/metrics/find/?format=json&query=" + url.QueryEscape(query)
					begin := time.Now()
					pre := a.v2.catalog.Snapshot().Len() != n
					body, err := request(path)
					elapsed := time.Since(begin)
					var found struct {
						Metrics []struct {
							Matches []struct {
								Path   string
								IsLeaf bool
							}
						}
					}
					if err == nil {
						err = json.Unmarshal(body, &found)
					}
					matched := len(found.Metrics) == 1 && len(found.Metrics[0].Matches) == 1 &&
						found.Metrics[0].Matches[0].Path == metric && found.Metrics[0].Matches[0].IsLeaf
					results[k] = coldFindProbeResult{elapsed, pre, exact, matched && err == nil}
					if err != nil || !matched && (!pre || !isBase) {
						t.Errorf("find %s: found=%t pre=%t err=%v: %.220s", query, matched, pre, err, body)
					}
					path = fmt.Sprintf("/render/?format=json&target=%s&from=%d&until=%d", metric, stamp-3600, stamp+60)
					body, err = request(path)
					if err != nil || !bytes.Contains(body, []byte(metric)) {
						t.Errorf("render %s: err=%v: %.140s", metric, err, body)
					}
				}
			})
		}
		wg.Wait()
	}
	report := func(label string, results []coldFindProbeResult, pre bool) {
		for _, exact := range []bool{true, false} {
			var times []time.Duration
			missing := 0
			for _, r := range results {
				if r.pre == pre && r.exact == exact {
					if !r.valid {
						missing++
						continue
					}
					times = append(times, r.elapsed)
				}
			}
			slices.Sort(times)
			if len(times) == 0 {
				t.Logf("find phase=%s exact=%t count=0 missing=%d", label, exact, missing)
			} else {
				t.Logf("find phase=%s exact=%t count=%d missing=%d p50=%s p99=%s", label, exact, len(times), missing, times[(len(times)+1)/2-1], times[(len(times)*99+99)/100-1])
			}
		}
	}

	if profiles != "" {
		f, err := os.Create(filepath.Join(profiles, "cpu.pb"))
		if err != nil {
			t.Fatal(err)
		}
		writeProfile("allocs", "-ready")
		runtime.SetMutexProfileFraction(1)
		if err := pprof.StartCPUProfile(f); err != nil {
			t.Fatal(err)
		}
		defer func() {
			pprof.StopCPUProfile()
			runtime.SetMutexProfileFraction(0)
			_ = f.Close()
		}()
	}
	var wg sync.WaitGroup
	var first, cold [240]coldFindProbeResult
	wg.Go(func() { runWave(0, first[:]) })
	wg.Go(func() {
		for _, at := range []time.Duration{5 * time.Second, 30 * time.Second} {
			time.Sleep(time.Until(ready.Add(at)))
			sample(at)
		}
	})
	deadline := ready.Add(5 * time.Minute)
	for a.v2.catalog.Snapshot().Len() < n && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	publication := time.Since(ready)
	if publishedAtReady {
		publication = 0
	}
	t.Logf("published=%s names=%d", publication, a.v2.catalog.Snapshot().Len())
	if profiles != "" {
		pprof.StopCPUProfile()
		writeProfile("allocs", "-published")
		writeProfile("mutex", "")
	}
	wg.Wait()
	if a.v2.catalog.Snapshot().Len() != n {
		t.Fatalf("publication has %d names, want %d", a.v2.catalog.Snapshot().Len(), n)
	}
	report("pre", first[:], true)
	report("after", first[:], false)
	if isBase && !publishedAtReady {
		runWave(len(first), cold[:])
		report("reference", cold[:], false)
	}
}
