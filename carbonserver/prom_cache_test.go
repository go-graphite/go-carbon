package carbonserver

import (
	"bytes"
	"context"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/tsdb/index"
	"github.com/prometheus/prometheus/tsdb/tombstones"
)

type cacheFixtureRead struct {
	Start, End int64
	Matchers   []prom.Matcher
	Version    string
}

var cacheFixtureMatcher = prom.Matcher{Name: "__name__", Value: "demo_scalar", Type: "="}

func cacheFixtureSelect(ctx context.Context, tenant, mode string) *http.Request {
	body := selectField([]byte{8, 1}, 2, []byte(tenant))
	m := selectField(nil, 1, []byte(cacheFixtureMatcher.Name))
	m = selectField(m, 2, []byte(cacheFixtureMatcher.Value))
	m = selectField(m, 3, []byte(cacheFixtureMatcher.Type))
	body = append(selectField(body, 3, m), 0x20, 1, 0x28, 100)
	req := httptest.NewRequestWithContext(ctx, http.MethodPost, promSelectPath, bytes.NewReader(body))
	req.Header.Set("X-Scope-OrgID", tenant)
	if mode != "" {
		req.Header.Set(promCacheReadHeader, mode)
	}
	return req
}

func cacheFixtureToken(t *testing.T, handler http.Handler, tenant, mode string) (string, []byte) {
	t.Helper()
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, cacheFixtureSelect(t.Context(), tenant, mode))
	if w.Code != http.StatusOK {
		t.Fatalf("Select returned %d: %s", w.Code, w.Body)
	}
	return w.Header().Get(promCacheVersionHeader), w.Body.Bytes()
}

func cacheFixtureBody(t *testing.T, versions ...string) []byte {
	t.Helper()
	reads := make([]cacheFixtureRead, 0, len(versions))
	for _, v := range versions {
		reads = append(reads, cacheFixtureRead{Start: 1, End: 100, Matchers: []prom.Matcher{cacheFixtureMatcher}, Version: v})
	}
	body, err := json.Marshal(reads)
	selectMust(t, err)
	return body
}

func checkCacheStatus(t *testing.T, handler http.Handler, method, tenant string, body []byte, want int) {
	t.Helper()
	req := httptest.NewRequestWithContext(t.Context(), method, promCachePath, bytes.NewReader(body))
	if tenant != "" {
		req.Header.Set("X-Scope-OrgID", tenant)
	}
	w := httptest.NewRecorder()
	handler.ServeHTTP(w, req)
	if w.Code != want || w.Header().Get("Cache-Control") != "no-store" || w.Body.Len() != 0 {
		t.Fatalf("cache validation status %d, headers %v, body %q, want status %d and no-store", w.Code, w.Header(), w.Body, want)
	}
	if want == http.StatusMethodNotAllowed && w.Header().Get("Allow") != http.MethodPost {
		t.Fatalf("missing Allow: POST, got %v", w.Header())
	}
}

func TestPromCacheSelectGolden(t *testing.T) {
	listener, scalars, _ := newSelectFixtureWithLimits(t, promwire.QueryLimits{})
	mux := listener.InProcessHandler()
	// v1 Select bytes for demo_scalar, including signed zero and both NaNs.
	golden, err := hex.DecodeString("080112480a170a085f5f6e616d655f5f120b64656d6f5f7363616c61720a0e0a06726567696f6e1204776573741a03141e6e22180000000000000080020000000000f07f3a0000000000f87f")
	selectMust(t, err)
	plain, body := cacheFixtureToken(t, mux, selectFixtureTenant, "")
	if plain != "" || !bytes.Equal(body, golden) {
		t.Fatalf("plain Select version %q, body %x, want no version and %x", plain, body, golden)
	}

	var versions []string
	for _, mode := range []string{"1", "2"} {
		version, body := cacheFixtureToken(t, mux, selectFixtureTenant, mode)
		if version == "" || !bytes.Equal(body, golden) || !strings.HasSuffix(version, "~0/0") {
			t.Fatalf("mode %s returned version %q, body %x", mode, version, body)
		}
		repeat, _ := cacheFixtureToken(t, mux, selectFixtureTenant, mode)
		w := httptest.NewRecorder()
		req := cacheFixtureSelect(t.Context(), selectFixtureTenant, mode)
		result, limit := listener.SelectInProcess(w, req)
		if version != repeat || w.Header().Get(promCacheVersionHeader) != version ||
			w.Code != http.StatusOK || limit != nil || result == nil || len(result.Series) != 1 {
			t.Fatalf("mode %s has unstable version or typed result: %v, %d, %v", mode, w.Header(), w.Code, limit)
		}
		checkSelectSamples(t, result.Series[0].Samples, scalars)
		versions = append(versions, version)
	}
	if versions[0] == versions[1] {
		t.Fatal("layout tracking mode must be distinguishable")
	}
	checkCacheStatus(t, mux, http.MethodPost, selectFixtureTenant, cacheFixtureBody(t, versions...), http.StatusNoContent)
	checkCacheStatus(t, mux, http.MethodPost, "unrelated", cacheFixtureBody(t, versions...), http.StatusConflict)

	unsupported, _ := cacheFixtureToken(t, mux, selectFixtureTenant, "unknown")
	if unsupported != "" {
		t.Fatalf("unsupported cache mode returned %q", unsupported)
	}
}

func TestPromCacheValidateInput(t *testing.T) {
	listener, _, _ := newSelectFixtureWithLimits(t, promwire.QueryLimits{})
	mux := listener.InProcessHandler()
	version, _ := cacheFixtureToken(t, mux, selectFixtureTenant, "2")
	valid := cacheFixtureBody(t, version)
	limit := cacheFixtureBody(t, slices.Repeat([]string{version}, 128)...)
	padding := bytes.Repeat([]byte(" "), (128<<10)-len(valid))
	atSizeLimit := append(bytes.Clone(valid), padding...)
	for _, body := range [][]byte{valid, limit, atSizeLimit} {
		checkCacheStatus(t, mux, http.MethodPost, selectFixtureTenant, body, http.StatusNoContent)
	}
	for name, body := range map[string][]byte{
		"syntax":           []byte("{"),
		"null array":       []byte("null"),
		"null entry":       []byte("[null]"),
		"empty array":      []byte("[]"),
		"trailing JSON":    append(bytes.Clone(valid), []byte(" []")...),
		"over read count":  cacheFixtureBody(t, slices.Repeat([]string{version}, 129)...),
		"over size":        append(bytes.Clone(atSizeLimit), ' '),
		"invalid interval": []byte(`[{"Start":9,"End":8,"Matchers":[],"Version":"v"}]`),
		"invalid matcher":  []byte(`[{"Start":1,"End":9,"Matchers":[{"Name":"job","Type":"bad"}],"Version":"v"}]`),
		"omitted start":    []byte(`[{"End":9,"Matchers":[],"Version":"v"}]`),
		"omitted version":  []byte(`[{"Start":1,"End":9,"Matchers":[]}]`),
	} {
		t.Run(name, func(t *testing.T) {
			checkCacheStatus(t, mux, http.MethodPost, selectFixtureTenant, body, http.StatusBadRequest)
		})
	}
	checkCacheStatus(t, mux, http.MethodPost, "", valid, http.StatusBadRequest)
	checkCacheStatus(t, mux, http.MethodGet, "", nil, http.StatusMethodNotAllowed)
	checkCacheStatus(t, mux, http.MethodPost, selectFixtureTenant, cacheFixtureBody(t, version, "stale"), http.StatusConflict)

	unopened := NewCarbonserverListener(nil)
	unopened.SetPromParts(new(prompart.Reader))
	checkCacheStatus(t, unopened.newHTTPMux(), http.MethodPost, selectFixtureTenant, valid, http.StatusConflict)
}

func TestPromCacheLimitsAndHistory(t *testing.T) {
	const other = "example.other"
	listener, _, _, bucket := newSelectFixtureSources(t, promwire.QueryLimits{MaxFetchedSeries: 4, MaxFetchedChunks: 7})
	mux := listener.newHTTPMux()
	version, _ := cacheFixtureToken(t, mux, selectFixtureTenant, "2")
	unrelated, _ := cacheFixtureToken(t, mux, other, "2")
	if !strings.HasSuffix(version, "/layout~4/7") {
		t.Fatalf("version %q lacks effective limits", version)
	}
	valid := cacheFixtureBody(t, version)
	otherValid := cacheFixtureBody(t, unrelated)
	checkCacheStatus(t, mux, http.MethodPost, selectFixtureTenant, valid, http.StatusNoContent)

	limitsPath := filepath.Join(t.TempDir(), "limits.toml")
	for _, override := range []string{"max_fetched_series_per_query = 5", "max_fetched_chunks_per_query = 8", "max_samples_per_query = 5"} {
		t.Run(override, func(t *testing.T) {
			selectMust(t, os.WriteFile(limitsPath, []byte("[overrides.demo]\n"+override+"\n"), 0600))
			policy, err := promwire.LoadQueryLimitPolicy(promwire.QueryLimits{MaxFetchedSeries: 4, MaxFetchedChunks: 7}, limitsPath)
			selectMust(t, err)
			changed := NewCarbonserverListener(nil)
			changed.SetPromParts(listener.promParts)
			changed.SetPromQueryLimits(policy)
			mux := changed.newHTTPMux()
			checkCacheStatus(t, mux, http.MethodPost, selectFixtureTenant, valid, http.StatusConflict)
			checkCacheStatus(t, mux, http.MethodPost, other, otherValid, http.StatusNoContent)
		})
	}
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{selectFixtureTenant: bucket})
	selectMust(t, err)
	listener.SetPromHistory(history)
	mux = listener.newHTTPMux()
	for _, mode := range []string{"1", "2"} {
		mounted, _ := cacheFixtureToken(t, mux, selectFixtureTenant, mode)
		if !strings.HasSuffix(mounted, "/layout~4/7") || mounted == version {
			t.Fatalf("history Select returned %q", mounted)
		}
		checkCacheStatus(t, mux, http.MethodPost, selectFixtureTenant, cacheFixtureBody(t, mounted), http.StatusNoContent)
	}
	checkCacheStatus(t, mux, http.MethodPost, selectFixtureTenant, valid, http.StatusConflict)
	checkCacheStatus(t, mux, http.MethodPost, other, otherValid, http.StatusNoContent)
}

func cacheFixtureImport(t *testing.T, root, source, tenant string) string {
	t.Helper()
	report, err := prompart.ImportBatch(t.Context(), prompart.BatchImportOptions{
		Source: source, Tenant: tenant, Root: root, BatchSeries: 1, PartBytes: prompart.DefaultPartBytes,
	})
	selectMust(t, err)
	return report.Inventory
}

func cacheFixtureMux(t *testing.T, root string) (*prompart.Reader, http.Handler) {
	t.Helper()
	reader, err := prompart.OpenReader(t.Context(), root)
	selectMust(t, err)
	listener := NewCarbonserverListener(nil)
	listener.SetPromParts(reader)
	t.Cleanup(func() { selectMust(t, listener.Stop()) })
	return reader, listener.newHTTPMux()
}

func TestPromCacheInventoryChanges(t *testing.T) {
	const other = "example.other"
	root := t.TempDir()
	a, _, _ := newSelectFixtureBlock(t)
	cacheFixtureImport(t, root, a, other)

	b, _, _ := newSelectFixtureBlock(t)
	const id = "00000000000000000000000003"
	source := filepath.Join(filepath.Dir(b), id)
	selectMust(t, os.Rename(b, source))
	selectMust(t, os.WriteFile(filepath.Join(source, "meta.json"), []byte(`{"ulid":"`+id+`","version":1,"minTime":1,"maxTime":101}`), 0600))

	_, before := cacheFixtureMux(t, root)
	originalOther, _ := cacheFixtureToken(t, before, other, "2")
	empty, _ := cacheFixtureToken(t, before, selectFixtureTenant, "2")
	emptyRead := cacheFixtureBody(t, empty)
	otherRead := cacheFixtureBody(t, originalOther)

	dir := cacheFixtureImport(t, root, source, selectFixtureTenant)
	checkCacheStatus(t, before, http.MethodPost, selectFixtureTenant, emptyRead, http.StatusNoContent)
	_, added := cacheFixtureMux(t, root)
	checkCacheStatus(t, added, http.MethodPost, selectFixtureTenant, emptyRead, http.StatusConflict)
	checkCacheStatus(t, added, http.MethodPost, other, otherRead, http.StatusNoContent)
	present, presentBody := cacheFixtureToken(t, added, selectFixtureTenant, "2")
	presentRead := cacheFixtureBody(t, present)
	checkCacheStatus(t, added, http.MethodPost, selectFixtureTenant, presentRead, http.StatusNoContent)

	stash := filepath.Join(t.TempDir(), id)
	selectMust(t, os.Rename(dir, stash))
	_, removed := cacheFixtureMux(t, root)
	checkCacheStatus(t, removed, http.MethodPost, selectFixtureTenant, presentRead, http.StatusConflict)
	checkCacheStatus(t, removed, http.MethodPost, other, otherRead, http.StatusNoContent)

	ir, err := index.NewFileReader(filepath.Join(source, "index"), index.DecodePostingsRaw)
	selectMust(t, err)
	t.Cleanup(func() { selectMust(t, ir.Close()) })
	postings, err := ir.Postings(t.Context(), cacheFixtureMatcher.Name, cacheFixtureMatcher.Value)
	selectMust(t, err)
	if !postings.Next() {
		t.Fatalf("missing fixture postings: %v", postings.Err())
	}
	stones := tombstones.NewMemTombstones()
	stones.AddInterval(postings.At(), tombstones.Interval{Mint: 10, Maxt: 10})
	_, err = tombstones.WriteFile(slog.Default(), source, stones)
	selectMust(t, err)

	cacheFixtureImport(t, root, source, selectFixtureTenant)
	_, deleted := cacheFixtureMux(t, root)
	checkCacheStatus(t, deleted, http.MethodPost, selectFixtureTenant, presentRead, http.StatusConflict)
	checkCacheStatus(t, deleted, http.MethodPost, other, otherRead, http.StatusNoContent)
	newVersion, newBody := cacheFixtureToken(t, deleted, selectFixtureTenant, "2")
	if newVersion == present || bytes.Equal(presentBody, newBody) {
		t.Fatal("tombstone did not change the Select and its version")
	}
	checkCacheStatus(t, deleted, http.MethodPost, selectFixtureTenant, cacheFixtureBody(t, newVersion), http.StatusNoContent)
}

func TestPromCacheRestart(t *testing.T) {
	if root := os.Getenv("GO_CARBON_TEST_CACHE_RESTART"); root != "" {
		_, mux := cacheFixtureMux(t, root)
		body, err := os.ReadFile(filepath.Join(root, "dependencies.json"))
		selectMust(t, err)
		checkCacheStatus(t, mux, http.MethodPost, selectFixtureTenant, body, http.StatusConflict)
		version, _ := cacheFixtureToken(t, mux, selectFixtureTenant, "1")
		checkCacheStatus(t, mux, http.MethodPost, selectFixtureTenant, cacheFixtureBody(t, version), http.StatusNoContent)
		return
	}

	root := t.TempDir()
	source, _, _ := newSelectFixtureBlock(t)
	cacheFixtureImport(t, root, source, selectFixtureTenant)
	_, mux := cacheFixtureMux(t, root)
	token, _ := cacheFixtureToken(t, mux, selectFixtureTenant, "1")
	body := cacheFixtureBody(t, token)
	checkCacheStatus(t, mux, http.MethodPost, selectFixtureTenant, body, http.StatusNoContent)
	selectMust(t, os.WriteFile(filepath.Join(root, "dependencies.json"), body, 0600))

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPromCacheRestart$")
	cmd.Env = append(os.Environ(), "GO_CARBON_TEST_CACHE_RESTART="+root, testRaceExitEnv())
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("validate in a new process: %v\n%s", err, out)
	}
}

func TestPromCacheConcurrentClose(t *testing.T) {
	listener, _, _ := newSelectFixtureWithLimits(t, promwire.QueryLimits{})
	mux := listener.InProcessHandler()
	version, _ := cacheFixtureToken(t, mux, selectFixtureTenant, "2")
	body := cacheFixtureBody(t, version)
	var ready, readers sync.WaitGroup
	ready.Add(4)
	start := make(chan struct{})
	for range 4 {
		readers.Go(func() {
			ready.Done()
			<-start
			for range 16 {
				req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, promCachePath, bytes.NewReader(body))
				req.Header.Set("X-Scope-OrgID", selectFixtureTenant)
				w := httptest.NewRecorder()
				mux.ServeHTTP(w, req)
				if w.Code != http.StatusNoContent && w.Code != http.StatusConflict {
					t.Errorf("validation during close returned %d", w.Code)
				}
				w = httptest.NewRecorder()
				mux.ServeHTTP(w, cacheFixtureSelect(t.Context(), selectFixtureTenant, "2"))
				if got := w.Header().Get(promCacheVersionHeader); w.Code == http.StatusOK && got != version ||
					w.Code != http.StatusOK && (w.Code != http.StatusInternalServerError || got != "") {
					t.Errorf("Select during close returned %d, version %q", w.Code, got)
				}
			}
		})
	}
	ready.Wait()
	close(start)
	selectMust(t, listener.promParts.Close())
	readers.Wait()
	checkCacheStatus(t, mux, http.MethodPost, selectFixtureTenant, body, http.StatusConflict)
}
