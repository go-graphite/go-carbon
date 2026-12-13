package carbonserver

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/dgryski/go-trigram"
	"github.com/go-graphite/carbonzipper/zipper/httpHeaders"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2read"
	protov2 "github.com/go-graphite/protocol/carbonapi_v2_pb"
	protov3 "github.com/go-graphite/protocol/carbonapi_v3_pb"
	pickle "github.com/lomik/og-rek"
	"go.uber.org/zap"
	"google.golang.org/protobuf/encoding/protojson"
)

func TestNativeFindWireParity(t *testing.T) {
	const now = 1706745721
	root, whisperDir, _ := makeNativeReadFixture(t, now, now-121,
		"fixture.mix", "fixture.mix.cpu", "fixture.mix.ram", "fixture.mix-extra.cpu",
		"fixture.mix11", "fixture.mix2", "fixture.other.deep.cpu", "fixture.tag;role=sample")
	ctx := t.Context()
	open := func(root string) (*v2core.Engine, *v2read.Reader) {
		t.Helper()
		owner, err := v2core.OpenReadOnly(ctx, root)
		requireNativeRead(t, err)
		reader, err := v2read.New(ctx, owner)
		if err != nil {
			owner.Close()
			t.Fatal(err)
		}
		return owner, reader
	}
	owner, reader := open(root)
	defer func() {
		requireNativeRead(t, reader.Close())
		requireNativeRead(t, owner.Close())
	}()

	// Reproduce a classic single-worker Whisper walk, including both the
	// physical directory and its same-named .wsp file.
	trie := newTrie(".wsp", 0, nil)
	var paths []string
	requireNativeRead(t, filepath.WalkDir(whisperDir, func(path string, entry os.DirEntry, err error) error {
		if err != nil || path == whisperDir {
			return err
		}
		name := strings.TrimPrefix(path, whisperDir)
		paths = append(paths, name)
		if !entry.IsDir() {
			_, err = trie.insert(name, 0, 0, 0, 0)
		}
		return err
	}))
	classic := NewCarbonserverListener(nil)
	classic.SetWhisperData(whisperDir)
	classic.SetMaxGlobs(100)
	classic.SetMaxMetricsGlobbed(10_000_000)
	// Prevent the classic optimized filesystem fallback from bypassing the
	// trigram index when testing its virtual path order.
	classic.cacheGetRecentMetrics = func() []map[string]struct{} { return nil }
	classic.logger, classic.accessLogger = zap.NewNop(), zap.NewNop()
	classic.UpdateFileIndex(&fileIndex{trieIdx: trie, files: paths, idx: trigram.NewIndex(paths)})

	same := func(t *testing.T, native http.Handler, query url.Values, payload []byte, accept string, status int) []byte {
		t.Helper()
		responses := []*httptest.ResponseRecorder{httptest.NewRecorder(), httptest.NewRecorder()}
		for i, handler := range []http.Handler{http.HandlerFunc(classic.findHandler), native} {
			r := httptest.NewRequest(http.MethodPost, "/metrics/find/?"+query.Encode(), bytes.NewReader(payload))
			r.Header.Set("Accept", accept)
			handler.ServeHTTP(responses[i], r)
		}
		a, b := responses[0], responses[1]
		if a.Code != status || a.Code != b.Code || a.Header().Get("Content-Type") != b.Header().Get("Content-Type") {
			t.Fatalf("%v: classic %d/%s, native %d/%s, want status %d", query,
				a.Code, a.Header().Get("Content-Type"), b.Code, b.Header().Get("Content-Type"), status)
		}
		if status == http.StatusOK {
			contentType := a.Header().Get("Content-Type")
			want := decodeFindGroups(t, contentType, query.Get("query"), a.Body.Bytes())
			got := decodeFindGroups(t, contentType, query.Get("query"), b.Body.Bytes())
			if !reflect.DeepEqual(want, got) {
				t.Fatalf("%v: classic matches %+v, native matches %+v", query, want, got)
			}
		} else if !bytes.Equal(a.Body.Bytes(), b.Body.Bytes()) {
			t.Fatalf("%v: classic error %q, native error %q", query, a.Body, b.Body)
		}
		return b.Body.Bytes()
	}

	for _, mode := range []struct {
		name string
		trie bool
	}{{"trie", true}, {"trigram", false}} {
		t.Run(mode.name, func(t *testing.T) {
			classic.SetTrieIndex(mode.trie)
			native := NewNativeReadHandler(reader, nil, mode.trie)
			patterns := []struct {
				query string
				want  int
			}{
				{"*", 200}, {"fixture.*", 200}, {"fixture.mix", 200}, {"fixture.mix.*", 200},
				{"fixture.m?x.[cr]*", 200}, {"fixture.mix[12]*", 200}, {"fixture.{mix,mix,mix2}", 200},
				{"{fixture.other.deep,fixture.mix}.cpu", 200}, {"fixture.*.step[1-5].method?", 200},
				{"fixture.tag;role=sample", 200}, {"fixture.missing.*", 404},
			}
			for _, pattern := range patterns {
				for _, format := range []string{"json", "carbonapi_v2_pb", "pickle"} {
					same(t, native, url.Values{"query": {pattern.query}, "format": {format}}, nil, "", pattern.want)
				}
			}
			overlap := url.Values{"query": {"{fixture.mix,fixture.*}.cpu"}, "format": {"carbonapi_v2_pb"}}
			body := same(t, native, overlap, nil, "", 200)
			var matched protov2.GlobResponse
			requireNativeRead(t, matched.UnmarshalVT(body))
			counts := make(map[string]int)
			for _, match := range matched.Matches {
				counts[match.Path]++
			}
			want := map[string]int{"fixture.mix.cpu": 1, "fixture.mix-extra.cpu": 1}
			if mode.trie {
				// Separate trie walks both match fixture.mix.cpu.
				want["fixture.mix.cpu"]++
			}
			if !reflect.DeepEqual(counts, want) {
				t.Fatalf("overlapping brace alternatives: %v, want %v", counts, want)
			}
			mix := same(t, native, url.Values{"query": {"fixture.mix"}, "format": {"pickle"}}, nil, "", 200)
			decoded, err := pickle.NewDecoder(bytes.NewReader(mix)).Decode()
			requireNativeRead(t, err)
			rows, ok := decoded.([]interface{})
			if !ok || len(rows) != 2 {
				t.Fatalf("pickle shape %T: %v", decoded, decoded)
			}
			for _, value := range rows {
				row, ok := value.(map[interface{}]interface{})
				if !ok || row["metric_path"] != "fixture.mix" {
					t.Fatalf("pickle dictionary: %T %v", value, value)
				}
			}
			groups := []string{"fixture.mix2", "fixture.mix", "fixture.mix2", "fixture.missing.*"}
			pb, err := (&protov3.MultiGlobRequest{Metrics: groups}).MarshalVT()
			requireNativeRead(t, err)
			body = same(t, native, nil, pb, httpHeaders.ContentTypeCarbonAPIv3PB, 200)
			var response protov3.MultiGlobResponse
			requireNativeRead(t, response.UnmarshalVT(body))
			names := make([]string, 0, len(response.Metrics))
			for _, metric := range response.Metrics {
				names = append(names, metric.Name)
			}
			if !slices.Equal(names, groups) {
				t.Fatalf("query group order %v, want %v", names, groups)
			}
			same(t, native, nil, nil, "", 400)
			same(t, native, url.Values{"query": {"fixture.*"}, "format": {"unknown"}}, nil, "", 400)
		})
	}

	index := filepath.Join(root, "find-index")
	first, err := os.Stat(index)
	requireNativeRead(t, err)
	requireNativeRead(t, reader.Close())
	requireNativeRead(t, owner.Close())
	owner, reader = open(root)
	second, err := os.Stat(index)
	requireNativeRead(t, err)
	if !os.SameFile(first, second) || !first.ModTime().Equal(second.ModTime()) {
		t.Fatal("restart rewrote a valid projection")
	}
	t.Run("changed_catalog", func(t *testing.T) {
		next, _, _ := makeNativeReadFixture(t, now, now-121, "fixture.new")
		cached, err := os.ReadFile(index)
		requireNativeRead(t, err)
		path := filepath.Join(next, "find-index")
		requireNativeRead(t, os.WriteFile(path, cached, 0600))
		nextOwner, nextReader := open(next)
		defer nextOwner.Close()
		defer nextReader.Close()
		status := func(r *v2read.Reader, name string) int {
			rec := httptest.NewRecorder()
			NewNativeReadHandler(r, nil, true).ServeHTTP(rec, httptest.NewRequest("GET", "/metrics/find/?query="+name, nil))
			return rec.Code
		}
		if status(nextReader, "fixture.new") != 200 || status(nextReader, "fixture.mix") != 404 ||
			status(reader, "fixture.mix") != 200 || status(reader, "fixture.new") != 404 {
			t.Fatal("Find did not isolate the two pinned catalogs")
		}
		replacement, err := os.ReadFile(path)
		requireNativeRead(t, err)
		if bytes.Equal(replacement, cached) {
			t.Fatal("changed catalog reused a stale projection")
		}
	})

	native := NewNativeReadHandler(reader, func() time.Time { return time.Unix(now, 0) }, true)
	closed := make(chan error, 1)
	go func() { closed <- reader.Close() }()
	send := func() int {
		rec := httptest.NewRecorder()
		native.ServeHTTP(rec, httptest.NewRequest("GET", "/metrics/find/?query=fixture.*", nil))
		return rec.Code
	}
	if status := send(); status != 200 && status != 503 {
		t.Fatalf("Find racing with Close returned %d", status)
	}
	requireNativeRead(t, <-closed)
	if status := send(); status != 503 {
		t.Fatalf("Find after Close returned %d", status)
	}
}

// The fixture uses a fixed trie traversal and a sorted trigram index.
// Compare matches in order, preserving duplicate paths and leaf flags.
// Concurrent query groups are keyed by name, with repeated groups retained.
func decodeFindGroups(t *testing.T, contentType, query string, body []byte) map[string][][]findMatch {
	t.Helper()
	groups := make(map[string][][]findMatch)
	switch contentType {
	case httpHeaders.ContentTypeJSON, httpHeaders.ContentTypeCarbonAPIv3PB:
		var response protov3.MultiGlobResponse
		if contentType == httpHeaders.ContentTypeJSON {
			requireNativeRead(t, protojson.Unmarshal(body, &response))
		} else {
			requireNativeRead(t, response.UnmarshalVT(body))
		}
		for _, group := range response.Metrics {
			var matches []findMatch
			for _, match := range group.Matches {
				matches = append(matches, findMatch{match.Path, match.IsLeaf})
			}
			groups[group.Name] = append(groups[group.Name], matches)
		}
	case httpHeaders.ContentTypeProtobuf:
		var response protov2.GlobResponse
		requireNativeRead(t, response.UnmarshalVT(body))
		var matches []findMatch
		for _, match := range response.Matches {
			matches = append(matches, findMatch{match.Path, match.IsLeaf})
		}
		groups[response.Name] = [][]findMatch{matches}
	case httpHeaders.ContentTypePickle:
		decoded, err := pickle.NewDecoder(bytes.NewReader(body)).Decode()
		requireNativeRead(t, err)
		rows, ok := decoded.([]interface{})
		if !ok {
			t.Fatalf("pickle result has type %T", decoded)
		}
		var matches []findMatch
		for _, row := range rows {
			values, ok := row.(map[interface{}]interface{})
			if !ok {
				t.Fatalf("pickle match has type %T", row)
			}
			path, pathOK := values["metric_path"].(string)
			leaf, leafOK := values["isLeaf"].(bool)
			if !pathOK || !leafOK || len(values) != 2 {
				t.Fatalf("invalid pickle match %v", values)
			}
			matches = append(matches, findMatch{path, leaf})
		}
		groups[query] = [][]findMatch{matches}
	default:
		t.Fatalf("unexpected Find response type %q", contentType)
	}
	return groups
}
