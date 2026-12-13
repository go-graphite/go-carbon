package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/v2placement"
	"golang.org/x/time/rate"
)

const partTestSpec = `{
	"domain":"fixture", "operation":"bootstrap", "span":1024,
	"namespaces":[{"id":"graphite","prefix":""},{"id":"prom","prefix":"example/"}],
	"replicas":[{"id":"site","slots":["source","target"],"producers":[{"producer":"relay","stream":"lane"}]}],
	"stores":[
		{"id":"source","write":"source:2003","read":"source:8080","copy":"source:8081"},
		{"id":"target","write":"target:2003","read":"target:8080","copy":"target:8081"}
	]
}`

func partTestPlacement(s partSnapshot) (partPlacement, error) {
	doc, err := v2placement.Derive(strings.NewReader(partTestSpec))
	if err != nil {
		return partPlacement{}, err
	}
	return mapPartKeys(doc, "site", "graphite", "target", s)
}

func partTestSource(t *testing.T, data map[string][]byte) *partSource {
	t.Helper()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	requirePlacement(t, err)
	t.Cleanup(func() { _ = root.Close() })
	st, err := os.Stat(dir)
	requirePlacement(t, err)
	source := &partSource{root: root, rootInfo: st, manifest: partSnapshot{
		Version: 1, Format: inventoryGCP3, Names: []string{"metric.example"}, Parts: len(data),
	}}
	files := make(map[string]partFile, len(data))
	for name, b := range data {
		path := filepath.Join(dir, name)
		requirePlacement(t, os.MkdirAll(filepath.Dir(path), 0700))
		requirePlacement(t, os.WriteFile(path, b, 0600))
		files[name] = partFile{name, int64(len(b)), partDigest(b)}
	}
	requirePlacement(t, source.pinFiles(t.Context(), files))
	requirePlacement(t, source.manifest.validate())
	source.encoded, err = json.Marshal(source.manifest)
	requirePlacement(t, err)
	source.digest = partDigest(source.encoded)
	return source
}

func partTestCopy(t *testing.T, server *httptest.Server, dest string, streams int) (partCopyResult, error) {
	t.Helper()
	return receivePartSnapshot(t.Context(), server.Client(), server.URL, "", dest, streams, partDefaultRate, partTestPlacement)
}

func TestPartCopyResumeAfterKill(t *testing.T) {
	source := partTestSource(t, map[string][]byte{"parts/first": []byte{1, 2, 3}, "parts/second": []byte{4, 5, 6, 7}})
	handler := source.handler("")
	hit := make(chan struct{})
	var firstGets, secondGets atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/files/0":
			firstGets.Add(1)
		case "/files/1":
			if secondGets.Add(1) == 1 {
				close(hit)
				<-r.Context().Done()
				return
			}
		}
		handler(w, r)
	}))
	defer server.Close()
	dest := filepath.Join(t.TempDir(), "target")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestPartCopyProcess$")
	cmd.Env = append(os.Environ(), "STORECTL_TEST_PART_SOURCE="+server.URL, "STORECTL_TEST_PART_TARGET="+dest)
	var diagnostics bytes.Buffer
	cmd.Stdout, cmd.Stderr = &diagnostics, &diagnostics
	requirePlacement(t, cmd.Start())
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case <-hit:
	case err := <-done:
		t.Fatalf("child exited before interruption: %v: %s", err, &diagnostics)
	case <-ctx.Done():
		<-done
		t.Fatalf("child failed to request second part: %s", &diagnostics)
	}
	err := cmd.Process.Kill()
	waitErr := <-done
	requirePlacement(t, err)
	if waitErr == nil {
		t.Fatal("aborted child returned success")
	}
	if _, err := os.Stat(filepath.Join(dest, "complete")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("published before completion: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dest, "pending", "store", "parts", "first")); err != nil {
		t.Fatalf("first file not committed to staging: %v", err)
	}
	// A restarted source with different bytes cannot be substituted even if
	// it serves the same filenames and scopes.
	changed := partTestSource(t, map[string][]byte{"parts/first": []byte{1, 2, 3}, "parts/second": []byte{4, 5, 6, 8}})
	other := httptest.NewServer(changed.handler(""))
	defer other.Close()
	if _, err := partTestCopy(t, other, dest, 1); err == nil || !strings.Contains(err.Error(), "source snapshot differs") {
		t.Fatalf("resume with another snapshot: %v", err)
	}
	got, err := partTestCopy(t, server, dest, 2)
	requirePlacement(t, err)
	if got.CopiedFiles != 1 || got.CopiedBytes != 4 || got.SkippedFiles != 1 || got.SkippedBytes != 3 ||
		firstGets.Load() != 1 || secondGets.Load() != 2 {
		t.Fatalf("resume=%+v requests=%d/%d", got, firstGets.Load(), secondGets.Load())
	}
	again, err := partTestCopy(t, server, dest, 2)
	requirePlacement(t, err)
	if again.CopiedFiles != 0 || again.SkippedFiles != 2 || firstGets.Load() != 1 || secondGets.Load() != 2 {
		t.Fatalf("completed retry=%+v requests=%d/%d", again, firstGets.Load(), secondGets.Load())
	}
}

func TestPartCopyProcess(t *testing.T) {
	base := os.Getenv("STORECTL_TEST_PART_SOURCE")
	if base == "" {
		return
	}
	_, err := receivePartSnapshot(t.Context(), http.DefaultClient, base, "", os.Getenv("STORECTL_TEST_PART_TARGET"), 1, partDefaultRate, partTestPlacement)
	requirePlacement(t, err)
}

func TestPartCopyRejectsDamagedOrChangedSource(t *testing.T) {
	for _, tc := range []struct {
		name, diagnostic string
		intercept        func(*testing.T, *partSource, http.ResponseWriter, *http.Request)
	}{
		{"digest", "checksum", func(_ *testing.T, _ *partSource, w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte("def"))
		}},
		{"truncated", "unexpected EOF", func(_ *testing.T, _ *partSource, w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Length", "3")
			_, _ = w.Write([]byte("ab"))
		}},
		{"changed after streaming", "changed", func(t *testing.T, s *partSource, w http.ResponseWriter, r *http.Request) {
			s.handler("").ServeHTTP(w, r)
			if err := s.root.WriteFile("part", []byte("defg"), 0600); err != nil {
				t.Error(err)
			}
		}},
		{"same size and mtime", "checksum", func(t *testing.T, s *partSource, w http.ResponseWriter, r *http.Request) {
			s.handler("").ServeHTTP(w, r)
			if err := s.root.WriteFile("part", []byte("def"), 0600); err != nil {
				t.Error(err)
			}
			ts := s.files[0].ModTime()
			if err := os.Chtimes(filepath.Join(s.root.Name(), "part"), ts, ts); err != nil {
				t.Error(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := partTestSource(t, map[string][]byte{"part": []byte("abc")})
			h := s.handler("")
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/files/0" {
					tc.intercept(t, s, w, r)
					return
				}
				h(w, r)
			}))
			defer server.Close()
			dest := filepath.Join(t.TempDir(), "dst")
			if _, err := partTestCopy(t, server, dest, 1); err == nil || !strings.Contains(err.Error(), tc.diagnostic) {
				t.Fatalf("copy error = %v, want %q", err, tc.diagnostic)
			}
			if _, err := os.Stat(filepath.Join(dest, "complete")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("invalid source published: %v", err)
			}
			if tc.name == "digest" || tc.name == "truncated" {
				if _, err := os.Stat(filepath.Join(dest, "pending", "store", "part")); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("invalid file visible in stage: %v", err)
				}
			}
		})
	}
}

func TestPartCopyGraphiteAndPlacement(t *testing.T) {
	base := t.TempDir()
	names := []string{"metric.alpha", "metric.beta"}
	source := placementOwner(t, base, names)
	lockPlacementFixture(t, source)
	before := placementFixtureState(t, source)
	s, err := openPartSource(t.Context(), source, "")
	requirePlacement(t, err)
	defer s.root.Close()
	server := httptest.NewServer(s.handler(""))
	defer server.Close()
	dest := filepath.Join(base, "dst")
	got, err := partTestCopy(t, server, dest, 4)
	requirePlacement(t, err)
	if got.Parts == 0 || got.CopiedFiles != len(s.manifest.Files) {
		t.Fatalf("copy=%+v", got)
	}
	copiedRoot := filepath.Join(dest, "complete", "store")
	gotNames, err := packedPlacementNames(t.Context(), copiedRoot)
	requirePlacement(t, err)
	slices.Sort(gotNames)
	if !slices.Equal(names, gotNames) {
		t.Fatalf("compatible copied catalog names=%v, want %v", gotNames, names)
	}
	raw, err := os.ReadFile(filepath.Join(dest, "complete", "placement.json"))
	requirePlacement(t, err)
	var keys partPlacement
	requirePlacement(t, json.Unmarshal(raw, &keys))
	doc, err := v2placement.Derive(strings.NewReader(partTestSpec))
	requirePlacement(t, err)
	if keys.Destination != "target" || keys.MapDigest != doc.Digest() || len(keys.Keys) != len(names) {
		t.Fatalf("placement=%+v", keys)
	}
	for i, k := range keys.Keys {
		sel, err := doc.Select(names[i], "site")
		requirePlacement(t, err)
		want := placedPartKey{names[i], sel.Group, sel.VShard, sel.Replica.Epoch}
		if k != want {
			t.Fatalf("remapped %+v, want %+v", k, want)
		}
	}
	alternate, err := v2placement.Derive(strings.NewReader(strings.Replace(partTestSpec, "1024", "4096", 1)))
	requirePlacement(t, err)
	alternateKeys, err := mapPartKeys(alternate, "site", "graphite", "target", s.manifest)
	requirePlacement(t, err)
	if keys.Keys[0].Group == alternateKeys.Keys[0].Group {
		t.Fatal("routing change did not change the destination key")
	}
	if !maps.Equal(before, placementFixtureState(t, source)) {
		t.Fatal("source files changed during the copy")
	}
}

func TestPartCopyAggregateRate(t *testing.T) {
	limiter := rate.NewLimiter(0.001, 5)
	for _, received := range []int{2, 3} {
		r := partRateReader{t.Context(), bytes.NewReader(make([]byte, received)), limiter}
		n, err := r.Read(make([]byte, 12))
		if err != nil || n != received {
			t.Fatalf("read %d, %v", n, err)
		}
	}
	// The second stream has consumed the same limiter's burst. A deadline
	// shorter than the per-byte refill proves throttling without sleeping.
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()
	r := partRateReader{ctx, bytes.NewReader([]byte{1}), limiter}
	if n, err := r.Read(make([]byte, 12)); n != 0 || err == nil || !strings.Contains(err.Error(), "deadline") {
		t.Fatalf("shared rate limiter read = %d, %v", n, err)
	}
}

func TestPartManifestRejectsPathConflicts(t *testing.T) {
	s := partSnapshot{Version: 1, Format: inventoryGCP3, Parts: 1, Names: []string{"a"},
		Files: []partFile{{"a", 0, partDigest(nil)}, {"a/b", 0, partDigest(nil)}}}
	for _, name := range []string{"a/b", "../escape", "/absolute", "a\\escape"} {
		s.Files[1].Name = name
		if err := s.validate(); err == nil {
			t.Fatalf("accepted conflicting name %q", name)
		}
	}
}
