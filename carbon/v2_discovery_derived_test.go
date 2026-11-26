package carbon

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/v2index"
)

// matchAll returns the sorted find paths of each glob on a snapshot.
func matchAll(t *testing.T, s *v2index.Snapshot, globs []string) [][]string {
	t.Helper()
	out := make([][]string, len(globs))
	for i, g := range globs {
		if err := s.MatchPaths(context.Background(), g, func(p string) error { out[i] = append(out[i], p); return nil }); err != nil {
			t.Fatal(err)
		}
		slices.Sort(out[i])
	}
	return out
}

// TestV2DiscoveryDerivedNotPersisted: discovery keeps no name copy at rest. A
// restart derives it from the canonical catalogs only, so a name the last
// build's startup projection still listed (moved or expired after its last
// whole log record, behind a torn tail) is never served, and a name only the
// catalogs know (admitted after the projection's last record) is served.
func TestV2DiscoveryDerivedNotPersisted(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	root := t.TempDir()
	indexDir := filepath.Join(root, "v2", "index")
	start := func() *App {
		app := v2TestApp(t, root)
		if err := app.Start(); err != nil {
			t.Fatal(err)
		}
		return app
	}
	app := start()
	defer func() {
		if app != nil {
			app.Stop()
		}
	}()
	now := time.Now().Unix()
	stamp := now - now%60 - 60
	conn, err := net.Dial("tcp", app.v2.server.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	for i, name := range []string{"keep.a", "keep.b", "late.c"} {
		if _, err := fmt.Fprintf(conn, "%s %d %d\n", name, i+1, stamp); err != nil {
			t.Fatal(err)
		}
	}
	_ = conn.Close()
	want := []string{"keep.a", "keep.b", "late.c"}
	deadline := time.Now().Add(8 * time.Second)
	for {
		names, err := app.v2.reader.Names(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if slices.Equal(names, want) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("reader names %v, want %v", names, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
	app.Stop()
	app = nil
	if _, err := os.Stat(indexDir); !os.IsNotExist(err) {
		t.Fatalf("discovery left files at rest: %v", err)
	}

	// Plant the previous build's startup projection: a whole base and a name
	// log whose last record is torn. It lists two names the catalogs no longer
	// hold and lacks late.c.
	var old v2index.Catalog
	if err := old.SetDir(indexDir); err != nil {
		t.Fatal(err)
	}
	if err := old.Publish(1, []string{"keep.a", "keep.b", "stale.moved"}); err != nil {
		t.Fatal(err)
	}
	if err := old.Apply(2, []string{"stale.expired"}, nil); err != nil {
		t.Fatal(err)
	}
	old.Close()
	logs, _ := filepath.Glob(filepath.Join(indexDir, "log-*"))
	bases, _ := filepath.Glob(filepath.Join(indexDir, "base-*"))
	if len(logs) == 0 || len(bases) != 1 {
		t.Fatalf("fixture: logs %v bases %v", logs, bases)
	}
	f, err := os.OpenFile(logs[len(logs)-1], os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write([]byte{9, 0, 0, 0, 1, 2}); err != nil { // torn record
		t.Fatal(err)
	}
	f.Close()
	// The fixture is one the previous build served at once on restart.
	probe := filepath.Join(t.TempDir(), "probe")
	if err := os.CopyFS(probe, os.DirFS(indexDir)); err != nil {
		t.Fatal(err)
	}
	var check v2index.Catalog
	if err := check.SetDir(probe); err != nil {
		t.Fatal(err)
	}
	if got := slices.Collect(check.Snapshot().Names()); !slices.Equal(got, []string{"keep.a", "keep.b", "stale.expired", "stale.moved"}) {
		t.Fatalf("fixture projection serves %v", got)
	}
	check.Close()

	globs := []string{"*", "keep.*", "stale.*", "late.*", "*.c", "keep.{a,b}", "nothing.*"}
	for restart := 0; restart < 2; restart++ {
		app = start()
		// Nothing of a persisted projection is served, not even before the
		// startup refresh publishes.
		if got := slices.Collect(app.v2.catalog.Snapshot().Names()); slices.ContainsFunc(got, func(n string) bool { return strings.HasPrefix(n, "stale.") }) {
			t.Fatalf("restart %d served a stale projection: %v", restart, got)
		}
		if _, err := os.Stat(indexDir); !os.IsNotExist(err) {
			t.Fatalf("restart %d kept the projection files: %v", restart, err)
		}
		deadline := time.Now().Add(8 * time.Second)
		for !slices.Equal(slices.Collect(app.v2.catalog.Snapshot().Names()), want) {
			if time.Now().After(deadline) {
				t.Fatalf("restart %d catalog %v, want %v", restart, slices.Collect(app.v2.catalog.Snapshot().Names()), want)
			}
			time.Sleep(10 * time.Millisecond)
		}
		// Find answers equal a projection built from the canonical names,
		// which is what the previous build served once its rebuild published.
		names, err := app.v2.reader.Names(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		var a v2index.Catalog
		if err := a.Publish(1, names); err != nil {
			t.Fatal(err)
		}
		if got, exp := matchAll(t, app.v2.catalog.Snapshot(), globs), matchAll(t, a.Snapshot(), globs); !slices.EqualFunc(got, exp, slices.Equal) {
			t.Fatalf("restart %d find %v, want %v", restart, got, exp)
		}
		// No match answers 404, as for any find without a match.
		resp, err := http.Get("http://" + app.Carbonserver.HTTPListener().Addr().String() + "/metrics/find/?format=json&query=stale.*")
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound || strings.Contains(string(b), "stale.") {
			t.Fatalf("restart %d find stale.*: %d %s", restart, resp.StatusCode, b)
		}
		if b := string(v2HTTP(t, app, "/metrics/find/?format=json&query=late.*")); !strings.Contains(b, "late.c") {
			t.Fatalf("restart %d find late.*: %s", restart, b)
		}
		app.Stop()
		app = nil
		if _, err := os.Stat(indexDir); !os.IsNotExist(err) {
			t.Fatalf("restart %d stop left discovery files: %v", restart, err)
		}
	}
}
