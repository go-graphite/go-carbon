package main

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2placement"
)

func TestMoveRetireGraphiteReaderLease(t *testing.T) {
	f := createMoveFixtureMatching(t, 1, func(name string) bool {
		slot, err := v2placement.LegacySlot(name, 2)
		requirePlacement(t, err)
		return slot == 0 // The placement's source store owns slot zero.
	})
	f.bind(t)
	requirePlacement(t, moveMain(f.args(), &bytes.Buffer{}))
	args, _ := moveAdoptFixtureArgs(t, f, filepath.Join(f.dest, "moves", "staged-m1"))
	requirePlacement(t, moveMain(append([]string{"apply"}, args...), &bytes.Buffer{}))
	clock := func() time.Time { return time.Unix(1_740_000_060, 0) }
	donor, err := openRetirableGraphite(t.Context(), f.source, clock, true)
	requirePlacement(t, err)
	t.Cleanup(func() {
		if donor != nil {
			requirePlacement(t, donor.Close())
		}
	})
	request := func(h http.Handler) *httptest.ResponseRecorder {
		result := httptest.NewRecorder()
		h.ServeHTTP(result, httptest.NewRequest(http.MethodGet, "/info/?target="+url.QueryEscape(f.names[0])+"&format=json", nil))
		return result
	}
	admitted, err := donor.handler(t.Context())
	requirePlacement(t, err)
	before := request(admitted)
	if before.Code != http.StatusOK {
		t.Fatalf("donor did not serve its archived metric: %d %s", before.Code, before.Body)
	}
	run := func(phase, want string) {
		t.Helper()
		var out bytes.Buffer
		command := append(append([]string{"retire"}, args...), "--source-root", f.source, "--source", "source", "--phase", phase)
		requirePlacement(t, moveMain(command, &out))
		if !bytes.Contains(out.Bytes(), []byte(want)) {
			t.Fatalf("retire %s: %s", phase, out.Bytes())
		}
	}
	run("prepare", `"phase":"prepared"`)
	run("commit", `"phase":"detached"`)
	held := request(admitted)
	if held.Code != before.Code || !bytes.Equal(held.Body.Bytes(), before.Body.Bytes()) {
		t.Fatalf("already admitted request changed: %d %s", held.Code, held.Body)
	}
	after := request(donor)
	if after.Code != http.StatusNotFound {
		t.Fatalf("new request still sees the detached archive: %d %s", after.Code, after.Body)
	}
	run("purge", `"deferred":true`)
	requirePlacement(t, donor.Close())
	donor = nil
	run("purge", `"phase":"purged"`)
	run("purge", `"phase":"purged"`)
}
