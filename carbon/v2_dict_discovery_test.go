package carbon

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/v2dict"
	"github.com/go-graphite/go-carbon/internal/v2index"
	"github.com/go-graphite/go-carbon/internal/v2read"
	"github.com/go-graphite/go-carbon/persister"
	"github.com/go-graphite/go-whisper"
)

func TestV2ScopePrefixFilterFinishesAfterPublication(t *testing.T) {
	var catalog v2PublishedCatalog
	if err := catalog.Publish(1, []string{"metric.live"}); err != nil {
		t.Fatal(err)
	}
	catalog.setEarlyScopePrefixFilter(new(v2dict.ScopePrefixFilter))
	if catalog.prefixFilter.Load() != nil {
		t.Fatal("late scope prefix filter survived discovery publication")
	}
}

// TestV2DictionaryDiscoveryMatchesParts: the startup projection listed from
// the dictionary equals the part-derived one (the previous build's
// NamesWithMasks plus unmasked classic names) for sealed, unsealed, expired
// and revived names with and without classic history, for names and globs.
// Skipping the Deleted() filter in v2dict Names lists the expired names.
func TestV2DictionaryDiscoveryMatchesParts(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	root := t.TempDir()
	setup := func(expire time.Duration) *App {
		app := v2TestApp(t, root)
		retentions, err := persister.ParseRetentionDefs("1s:1h")
		if err != nil {
			t.Fatal(err)
		}
		app.Config.Whisper.Schemas[0].Retentions = retentions
		app.Config.Whisper.StoreExpiration = &Duration{expire}
		return app
	}
	app := setup(3 * time.Second)
	if !app.Config.V2.IDKeys {
		t.Fatal("test needs ID-keyed parts")
	}
	stamp := time.Now().Unix() - 10
	for _, name := range []string{"c.only", "c.sealed", "c.expired", "c.revived"} {
		w, err := whisper.Create(filepath.Join(app.Config.Whisper.DataDir, name+".wsp"), app.Config.Whisper.Schemas[0].Retentions, whisper.Average, .5)
		if err != nil {
			t.Fatal(err)
		}
		if err = w.UpdateMany([]*whisper.TimeSeriesPoint{{Time: int(stamp), Value: 2}}); err != nil {
			t.Fatal(err)
		}
		if err = w.Close(); err != nil {
			t.Fatal(err)
		}
	}
	if err := app.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if app != nil {
			app.Stop()
		}
	}()
	send := func(names ...string) {
		t.Helper()
		conn, err := net.Dial("tcp", app.v2.server.Addr().String())
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range names {
			if _, err = fmt.Fprintf(conn, "%s 11 %d\n", name, time.Now().Unix()); err != nil {
				t.Fatal(err)
			}
		}
		conn.Close()
	}
	await := func(what string, want []string) {
		t.Helper()
		deadline := time.Now().Add(20 * time.Second)
		for !slices.Equal(slices.Collect(app.v2.catalog.Snapshot().Names()), want) {
			if time.Now().After(deadline) {
				t.Fatalf("%s: catalog %v, want %v", what, slices.Collect(app.v2.catalog.Snapshot().Names()), want)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	send("c.expired", "e.expired", "c.revived", "r.revived")
	// Expiry deletes the dictionary entries and masks the classic names.
	await("expired", []string{"c.only", "c.sealed"})
	send("c.revived", "r.revived", "c.sealed", "s.sealed")
	await("revived", []string{"c.only", "c.revived", "c.sealed", "r.revived", "s.sealed"})
	send("u.unsealed")
	want := []string{"c.only", "c.revived", "c.sealed", "r.revived", "s.sealed", "u.unsealed"}
	await("unsealed", want)
	app.Stop()
	globs := []string{"*", "c.*", "e.*", "*.revived", "*.{sealed,unsealed}", "nothing.*"}
	// Sealed, pending (u.unsealed), expired (dictionary entry deleted, classic
	// masked) and revived names, by wildcard and by literal prefix.
	queries := []string{"*", "c.*", "e.*", "r.*", "s.*", "u.*", "*.revived", "*.{sealed,unsealed}", "c.expired", "e.expired", "c.revived", "r.revived", "u.unsealed", "c.s*", "nothing.*"}
	for restart := 0; restart < 2; restart++ {
		app = setup(0)
		if err := app.Start(); err != nil {
			t.Fatal(err)
		}
		if app.v2.store.Core.DiscoveryDictionary() == nil {
			t.Fatal("ID-keyed store: dictionary does not cover discovery")
		}
		await(fmt.Sprintf("restart %d", restart), want)
		// The previous build's projection, from the parts after hydration.
		names, masks, err := app.v2.reader.NamesWithMasks(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		var classic []string
		for _, name := range []string{"c.expired", "c.only", "c.revived", "c.sealed"} {
			if !masks[name] {
				classic = append(classic, name)
			}
		}
		var parts v2index.Catalog
		if err := parts.Publish(1, v2read.MergeNames(names, classic)); err != nil {
			t.Fatal(err)
		}
		if got, ref := matchAll(t, app.v2.catalog.Snapshot(), globs), matchAll(t, parts.Snapshot(), globs); !slices.EqualFunc(got, ref, slices.Equal[[]string]) {
			t.Fatalf("restart %d: dictionary find %v, part-derived %v", restart, got, ref)
		}
		// Find before the first publication: HTTP find on an unpublished
		// catalog seeks the dictionary and answers like the parts.
		base := "http://" + app.Carbonserver.HTTPListener().Addr().String()
		finds := func(source v2index.Source) []string {
			t.Helper()
			if err := app.Carbonserver.SetV2Catalog(source); err != nil {
				t.Fatal(err)
			}
			out := make([]string, len(queries))
			for i, query := range queries {
				response, err := http.Get(base + "/metrics/find/?format=json&query=" + url.QueryEscape(query))
				if err != nil {
					t.Fatal(err)
				}
				body, err := io.ReadAll(response.Body)
				response.Body.Close()
				if err != nil {
					t.Fatal(err)
				}
				out[i] = fmt.Sprintf("%d %s", response.StatusCode, body)
			}
			return out
		}
		early := &v2PublishedCatalog{early: app.v2.catalog.early}
		if _, ok := early.PrefixNames(""); !ok {
			t.Fatal("unpublished catalog does not answer from the dictionary")
		}
		if _, ok := app.v2.catalog.PrefixNames(""); ok {
			t.Fatal("published catalog still answers from the dictionary")
		}
		got, ref := finds(early), finds(&parts)
		if !slices.Equal(got, ref) {
			t.Fatalf("restart %d: find before publication\n%q\npart-derived\n%q", restart, got, ref)
		}
		if !strings.Contains(got[0], "u") || !strings.Contains(got[1], "c.revived") {
			t.Fatalf("restart %d: find before publication is empty: %q", restart, got[:2])
		}
		if err := app.Carbonserver.SetV2Catalog(&app.v2.catalog); err != nil {
			t.Fatal(err)
		}
		app.Stop()
	}
	app = nil
}
