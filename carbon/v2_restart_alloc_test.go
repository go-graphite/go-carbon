package carbon

import (
	"bufio"
	"fmt"
	"io"
	"net"
	"net/http"
	"runtime"
	"strings"
	"testing"
	"time"
)

// TestV2RestartAllocationBound bounds what a dictionary store allocates per
// name from restart through the startup publication and a validation-shaped
// burst of exact renders. Owners hydrate on demand and one per maintenance
// tick; hydrating every owner right after the publication (all rollups and
// their recovery garbage at once) allocates about twice the bound.
func TestV2RestartAllocationBound(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	if testing.Short() {
		t.Skip("100k names")
	}
	if raceEnabled {
		t.Skip("allocation bound does not hold under race instrumentation")
	}
	const n = 100_000
	root := t.TempDir()
	name := func(i int) string {
		return fmt.Sprintf("restart.alloc.svc%03d.cluster%02d.pod%07d.requests.count", i%97, i%13, i)
	}
	now := time.Now().Unix()
	stamp := now - now%60 - 120
	mk := func() *App {
		app := v2TestApp(t, root)
		app.Config.V2.Shards, app.Config.V2.Producers = 8, 2
		return app
	}
	app := mk()
	if err := app.Start(); err != nil {
		t.Fatal(err)
	}
	conn, err := net.Dial("tcp", app.v2.server.Addr().String())
	if err != nil {
		app.Stop()
		t.Fatal(err)
	}
	w := bufio.NewWriterSize(conn, 1<<20)
	for i := range n {
		fmt.Fprintf(w, "%s %d %d\n", name(i), i, stamp)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	conn.Close()
	waitLen := func(app *App) {
		deadline := time.Now().Add(time.Minute)
		for app.v2.catalog.Snapshot().Len() < n {
			if time.Now().After(deadline) {
				t.Fatalf("published %d of %d names", app.v2.catalog.Snapshot().Len(), n)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	waitLen(app)
	app.Stop()

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	app = mk()
	if err := app.Start(); err != nil {
		t.Fatal(err)
	}
	defer app.Stop()
	if app.v2.store.Core.DiscoveryDictionary() == nil {
		t.Fatal("store has no discovery dictionary")
	}
	waitLen(app)
	client := http.Client{Timeout: 10 * time.Second}
	addr := "http://" + app.Carbonserver.HTTPListener().Addr().String()
	for k := range 401 {
		i := k * 2654435761 % n
		resp, err := client.Get(fmt.Sprintf("%s/render/?format=json&target=%s&from=%d&until=%d", addr, name(i), stamp-3600, stamp+600))
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != http.StatusOK || !strings.Contains(string(b), name(i)) {
			t.Fatalf("render %s: %d %v %.200s", name(i), resp.StatusCode, err, b)
		}
	}
	// Let a background hydration started at publication run its course.
	time.Sleep(500 * time.Millisecond)
	runtime.ReadMemStats(&after)
	perName := float64(after.TotalAlloc-before.TotalAlloc) / n
	t.Logf("restart + publication + 401 renders allocated %.0f B/name", perName)
	if perName > 600 {
		t.Fatalf("restart allocated %.0f B per name, more than 600", perName)
	}
}
