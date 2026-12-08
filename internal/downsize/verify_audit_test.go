package downsize

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	protov3 "github.com/go-graphite/protocol/carbonapi_v3_pb"
)

func TestVerifyAuditHelper(t *testing.T) {
	if os.Getenv("STORECTL_AUDIT_HELPER") != "1" {
		return
	}
	for i, arg := range os.Args {
		if arg == "--" {
			if err := Main(os.Args[i+1:]); err != nil {
				fmt.Fprintln(os.Stderr, err)
				os.Exit(1)
			}
			os.Exit(0)
		}
	}
	os.Exit(2)
}

// Runs the delivered script through two CLI processes, with real chunkstores
// and the buckyd HTTP handlers. Any mutation endpoint (including proof scopes)
// fails the test. The render adapter exposes the same store data over v3.
func TestVerifyAuditScriptTwoStores(t *testing.T) {
	ctx := context.Background()
	target, donor := localStore(t), localStore(t)
	const count, points = 1024, 360
	from, until := (testMetricNow/60-points)*60, testMetricNow/60*60
	for i := range count {
		name := fmt.Sprintf("audit.%04d", i)
		for _, s := range []*store.Store{target, donor} {
			if _, err := s.Create(ctx, store.MetricConfig{Name: name, Retentions: []store.Retention{{Step: 60, Count: 1440}}, AggregationMethod: store.Average}); err != nil {
				t.Fatal(err)
			}
			var batch []store.Point
			for p := range points {
				if s == target && i == 77 && p == 100 {
					continue
				}
				batch = append(batch, store.Point{Timestamp: from + int64(p)*60, Value: float64(i*points + p)})
			}
			if err := s.UpdateMany(ctx, name, batch); err != nil {
				t.Fatal(err)
			}
		}
	}
	runAuditScript(t, target, donor, from, until, []string{"audit.0077"})
}

func runAuditScript(t *testing.T, target, donor *store.Store, from, until int64, wantDirty []string) {
	t.Helper()
	ctx := context.Background()
	serve := func(s *store.Store) *httptest.Server {
		service := localService(t, s)
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v1/transfer/status":
				// Route the read-only carbon protocol adapter to this local server.
				_ = json.NewEncoder(w).Encode(map[string]any{"ScanDigest": []string{syncScanMode}, "ReadOnlySource": true})
			case "/v1/transfer/list", "/v1/transfer/scan-digest":
				service.ServeHTTP(w, r)
			case "/v1/transfer/digest":
				body, err := io.ReadAll(r.Body)
				if err != nil {
					t.Error(err)
					http.Error(w, "body", 400)
					return
				}
				if strings.Contains(string(body), "proof-") {
					t.Error("mutation proof request")
					http.Error(w, "proof", 400)
					return
				}
				r.Body = io.NopCloser(strings.NewReader(string(body)))
				service.ServeHTTP(w, r)
			case "/render/":
				body, _ := io.ReadAll(r.Body)
				var req protov3.MultiFetchRequest
				if err := req.UnmarshalVT(body); err != nil {
					t.Error(err)
					http.Error(w, "decode", 400)
					return
				}
				var resp protov3.MultiFetchResponse
				for _, m := range req.Metrics {
					series, err := s.Fetch(ctx, m.Name, int(m.StartTime), int(m.StopTime))
					if err != nil {
						t.Error(err)
						http.Error(w, "fetch", 500)
						return
					}
					if series != nil {
						resp.Metrics = append(resp.Metrics, &protov3.FetchResponse{Name: m.Name, StartTime: int64(series.FromTime), StepTime: int64(series.Step), Values: series.Values})
					}
				}
				body, _ = resp.MarshalVT()
				_, _ = w.Write(body)
			default:
				t.Errorf("unexpected endpoint %s %s", r.Method, r.URL.Path)
				http.Error(w, "forbidden", 403)
			}
		}))
	}
	ts, ds := serve(target), serve(donor)
	defer ts.Close()
	defer ds.Close()
	dir := t.TempDir()
	block := filepath.Join(dir, "window.json")
	body, _ := json.Marshal(map[string]any{"target": ts.URL, "donors": []string{ds.URL}, "period": map[string]int64{"from": from, "until": until}})
	if err := os.WriteFile(block, body, 0600); err != nil {
		t.Fatal(err)
	}
	wrapper := filepath.Join(dir, "storectl")
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(wrapper, []byte("#!/bin/sh\nexec '"+strings.ReplaceAll(exe, "'", "'\\''")+"' -test.run=^TestVerifyAuditHelper$ -- \"$@\"\n"), 0700); err != nil {
		t.Fatal(err)
	}
	script := os.Getenv("SCAN_DIGEST_PROOF_SCRIPT")
	if script == "" {
		script = filepath.Join("..", "..", "tool", "storectl", "scan-digest-proof.sh")
	}
	cmd := exec.CommandContext(ctx, "bash", script, "--storectl", wrapper, "--campaign", block, "--sample-size", "1024", "--output", filepath.Join(dir, "evidence"))
	cmd.Env = append(os.Environ(), "STORECTL_AUDIT_HELPER=1", "BUCKYD_TOKEN=")
	output, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("script: %v\n%s", err, output)
	}
	t.Log(string(output))
	var verdict struct {
		Equal  bool   `json:"dirty_sets_equal"`
		Dirty  int    `json:"dirty_names"`
		Writes string `json:"writes"`
	}
	body, err = os.ReadFile(filepath.Join(dir, "evidence", "verdict.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(body, &verdict); err != nil {
		t.Fatal(err)
	}
	if !verdict.Equal || verdict.Dirty != len(wantDirty) || verdict.Writes != "none" {
		t.Fatalf("verdict %s", body)
	}
	for _, label := range []string{"scan", "per-name"} {
		body, err := os.ReadFile(filepath.Join(dir, "evidence", label+".json"))
		if err != nil {
			t.Fatal(err)
		}
		var result verifyAuditResult
		if err := json.Unmarshal(body, &result); err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(result.Dirty, wantDirty) {
			t.Fatalf("%s dirty %v, want %v", label, result.Dirty, wantDirty)
		}
	}
}

// The production proof missed daily slots spanning Until. Run the delivered
// script (scan and --no-scan-digest CLI processes) on both sides of each bound,
// including equal/outside controls, for fine, medium and daily archives.
func TestVerifyAuditScriptUnalignedWindows(t *testing.T) {
	for _, step := range []int64{60, 600, 86400} {
		t.Run(fmt.Sprint(step), func(t *testing.T) {
			ctx := context.Background()
			target, donor := localStore(t), localStore(t)
			base := (testMetricNow/step - 5) * step
			for i := range 6 {
				name := fmt.Sprintf("edge.%d", i)
				for _, s := range []*store.Store{target, donor} {
					if _, err := s.Create(ctx, store.MetricConfig{Name: name, Retentions: []store.Retention{{Step: int(step), Count: 1440}}, AggregationMethod: store.Average}); err != nil {
						t.Fatal(err)
					}
					// Each name has one shared point, plus one distinct donor-only slot.
					batch := []store.Point{{Timestamp: base + 4*step, Value: 10}}
					if s == donor && i < 5 {
						batch = append(batch, store.Point{Timestamp: base + int64(i-1)*step, Value: float64(i + 1)})
					}
					if err := s.UpdateMany(ctx, name, batch); err != nil {
						t.Fatal(err)
					}
				}
			}
			for _, startOffset := range []int64{-1, 1} {
				for _, endOffset := range []int64{0, 1, step - 1} {
					from, until := base+startOffset, base+2*step+endOffset
					var want []string
					for i := range 5 {
						if ts := base + int64(i-1)*step; from <= ts && ts < until {
							want = append(want, fmt.Sprintf("edge.%d", i))
						}
					}
					t.Run(fmt.Sprintf("from%+d/until%+d", startOffset, endOffset), func(t *testing.T) { runAuditScript(t, target, donor, from, until, want) })
				}
			}
		})
	}
}
