package carbonserver

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2convert"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2read"
	"github.com/go-graphite/go-carbon/internal/testutil"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-whisper"
	protov3 "github.com/go-graphite/protocol/carbonapi_v3_pb"
	pickle "github.com/lomik/og-rek"
	"go.uber.org/zap"
)

func requireNativeRead(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type readFixtureMetric struct {
	name string
	grid []chunkstore.Retention
}

func makeNativeReadFixture(t testing.TB, now, month int64, extra ...string) (string, string, []readFixtureMetric) {
	t.Helper()
	return buildNativeReadFixture(t, t.TempDir(), now, month, extra...)
}

const (
	nativeReadFixtureTime    = 1706745721
	nativeServingFixtureTime = 1706745724
)

var nativeFindNames = []string{
	"fixture.mix", "fixture.mix.cpu", "fixture.mix.ram", "fixture.mix-extra.cpu",
	"fixture.mix11", "fixture.mix2", "fixture.other.deep.cpu", "fixture.tag;role=sample",
}

type nativeReadSeed struct {
	once           sync.Once
	owner, whisper string
	metrics        []readFixtureMetric
}

var nativeParitySeed, nativeServingSeed nativeReadSeed

// Each consumer can write its find projection or append data to a private copy
// of the sealed owner. The seed contains no listener, owner or reader state.
func (s *nativeReadSeed) copy(t *testing.T, now int64, extra ...string) (string, string, []readFixtureMetric) {
	t.Helper()
	s.once.Do(func() {
		dir, err := os.MkdirTemp(fixtureDirectory, "native-read-")
		requireNativeRead(t, err)
		s.owner, s.whisper, s.metrics = buildNativeReadFixture(t, dir, now, now-121, extra...)
	})
	if s.owner == "" {
		t.Fatal("native read fixture initialization failed")
	}
	dir := t.TempDir()
	owner, whisperDir := filepath.Join(dir, "owner"), filepath.Join(dir, "whisper")
	requireNativeRead(t, os.CopyFS(owner, os.DirFS(s.owner)))
	requireNativeRead(t, os.CopyFS(whisperDir, os.DirFS(s.whisper)))
	return owner, whisperDir, s.metrics
}

func buildNativeReadFixture(t testing.TB, dir string, now, month int64, extra ...string) (string, string, []readFixtureMetric) {
	t.Helper()
	whisperDir := filepath.Join(dir, "whisper")
	clock := func() time.Time { return time.Unix(now, 0) }
	// The writer only stages a checkpoint for conversion. Consumers of the
	// published owner still use the ordinary filesystem and sync paths.
	options := chunkstore.Options{ExactBlocks: true, Now: clock}
	store, err := chunkstore.Open(filepath.Join(dir, "writer"), options.WithFS(testutil.NoSyncFS{FS: vfs.Default}))
	requireNativeRead(t, err)
	checkpoint := filepath.Join(dir, "checkpoint")
	plan := v2convert.Plan{
		Version: 1, Group: "example/archive", Part: v2part.PartID{1}, Incarnation: v2part.PartID{2},
		Stream: "fixture", Order: 7, Now: now,
	}
	var metrics []readFixtureMetric
	for _, grid := range [][3]int{{1, 5, 20}, {2, 8, 32}, {5, 15, 60}} {
		for method := chunkstore.Average; method <= chunkstore.First; method++ {
			name := fmt.Sprintf("fixture.archive.step%d.method%d", grid[0], method)
			retentions := []chunkstore.Retention{
				{Step: grid[0], Count: 384}, {Step: grid[1], Count: 360}, {Step: grid[2], Count: 240},
			}
			xff := float32(0.5)
			if method == chunkstore.Min {
				xff = 1
			}
			base := chunkstore.Snapshot{Metadata: chunkstore.Metadata{MetricConfig: chunkstore.MetricConfig{
				Name: name, Retentions: retentions, AggregationMethod: method, XFilesFactor: xff,
			}}}
			var classic []whisper.Retention
			for _, r := range retentions {
				base.Archives = append(base.Archives, chunkstore.Archive{Retention: r})
				classic = append(classic, whisper.NewRetention(r.Step, r.Count))
			}
			path := filepath.Join(whisperDir, strings.ReplaceAll(name, ".", "/")+".wsp")
			requireNativeRead(t, os.MkdirAll(filepath.Dir(path), 0700))
			w, err := whisper.CreateWithOptions(path, whisper.NewRetentionsNoPointer(classic), whisper.AggregationMethod(method), xff, &whisper.Options{Sparse: true, Now: clock})
			requireNativeRead(t, err)
			var points []*whisper.TimeSeriesPoint
			for at := month - 2*int64(grid[2]); at < now; at += int64(grid[0]) {
				j := int((at - month) / int64(grid[0]))
				if j%7 == 3 {
					continue
				}
				value := float64((j+3)%13 - int(method))
				if j%11 == 0 {
					value = math.Copysign(0, -1)
				}
				points = append(points, &whisper.TimeSeriesPoint{Time: int(at), Value: value})
				base.Archives[0].Points = append(base.Archives[0].Points, chunkstore.Point{Timestamp: at, Value: value})
			}
			requireNativeRead(t, w.UpdateMany(points))
			for archive, r := range retentions[1:] {
				step := int64(r.Step)
				open := now - now%step
				historical := open - (int64(retentions[archive].MaxRetention())/step+3)*step
				stored, err := w.ArchivePoints(archive + 1)
				requireNativeRead(t, err)
				// Add a historical cell that cannot be recomputed and an
				// explicit cell in the open window. Seed a stale closed cell
				// that the completed G37 checkpoint must replace.
				expected := []whisper.TimeSeriesPoint{{Time: int(historical), Value: -91}}
				raw := []chunkstore.Point{{Timestamp: historical, Value: -91}}
				for _, point := range stored {
					if int64(point.Time)+step <= now {
						expected = append(expected, point)
					}
				}
				if len(expected) <= 1 {
					t.Fatalf("%s archive %d has no closed windows to test", name, archive+1)
				}
				stale := expected[1]
				raw = append(raw, chunkstore.Point{Timestamp: int64(stale.Time), Value: 991})
				expected = append(expected, whisper.TimeSeriesPoint{Time: int(open), Value: 71})
				raw = append(raw, chunkstore.Point{Timestamp: open, Value: 71})
				requireNativeRead(t, w.ReplaceArchivePoints(archive+1, expected))
				base.Archives[archive+1].Points = raw
			}
			requireNativeRead(t, w.Close())
			_, err = store.CreateFromSnapshot(t.Context(), base)
			requireNativeRead(t, err)
			plan.Names = append(plan.Names, name)
			metrics = append(metrics, readFixtureMetric{name, retentions})
		}
	}
	// Metrics with policy and entirely empty archives are still discoverable.
	for _, name := range append([]string{"fixture.archive.empty"}, extra...) {
		empty := []chunkstore.Retention{{Step: 1, Count: 64}}
		_, err = store.CreateFromSnapshot(t.Context(), chunkstore.Snapshot{
			Metadata: chunkstore.Metadata{MetricConfig: chunkstore.MetricConfig{
				Name: name, Retentions: empty, AggregationMethod: chunkstore.Average,
			}},
			Archives: []chunkstore.Archive{{Retention: empty[0]}},
		})
		requireNativeRead(t, err)
		path := filepath.Join(whisperDir, strings.ReplaceAll(name, ".", "/")+".wsp")
		requireNativeRead(t, os.MkdirAll(filepath.Dir(path), 0700))
		w, err := whisper.Create(path, whisper.NewRetentionsNoPointer([]whisper.Retention{whisper.NewRetention(1, 64)}), whisper.Average, 0)
		requireNativeRead(t, err)
		requireNativeRead(t, w.Close())
		plan.Names = append(plan.Names, name)
		metrics = append(metrics, readFixtureMetric{name, empty})
	}

	requireNativeRead(t, store.Flush())
	requireNativeRead(t, store.Checkpoint(checkpoint))
	requireNativeRead(t, store.Close())
	entries, err := os.ReadDir(checkpoint)
	requireNativeRead(t, err)
	for _, entry := range entries {
		raw, err := os.ReadFile(filepath.Join(checkpoint, entry.Name()))
		requireNativeRead(t, err)
		plan.Files = append(plan.Files, v2convert.File{
			Name: entry.Name(), SHA256: fmt.Sprintf("%x", sha256.Sum256(raw)), Bytes: uint64(len(raw)),
		})
	}
	export, dict, owner := filepath.Join(dir, "export"), filepath.Join(dir, "dict"), filepath.Join(dir, "owner")
	_, err = v2convert.ConvertWithKeyPolicy(t.Context(), checkpoint, export, dict, v2convert.DenseLayout, v2convert.PackedKeys, plan, 8<<20)
	requireNativeRead(t, err)
	requireNativeRead(t, v2core.BootstrapWithKeyPolicy(t.Context(), owner, export, dict, v2convert.PackedKeys))
	engine, err := v2core.OpenMaintenance(t.Context(), owner)
	requireNativeRead(t, err)
	result, err := engine.Maintain(t.Context(), v2core.MaintenanceOptions{
		MaxPartBytes: 8 << 20, Rollup: &v2core.RollupOptions{Through: now, Workers: 2},
	})
	requireNativeRead(t, errors.Join(err, engine.Close()))
	if result.Rollup == nil || !result.Rollup.Complete || result.Rollup.Chunks < 2 {
		t.Fatalf("expected a sealed monthly checkpoint: %+v", result.Rollup)
	}
	return owner, whisperDir, metrics
}

// Pickle dictionaries can be written in either map traversal order. Keep
// exact float bits when comparing their decoded values, including signed zero.
func nativeRenderPickle(t *testing.T, data []byte) interface{} {
	t.Helper()
	v, err := pickle.NewDecoder(bytes.NewReader(data)).Decode()
	requireNativeRead(t, err)
	for _, entry := range v.([]interface{}) {
		row := entry.(map[interface{}]interface{})
		for i, value := range row["values"].([]interface{}) {
			if f, ok := value.(float64); ok {
				row["values"].([]interface{})[i] = math.Float64bits(f)
			}
		}
	}
	return v
}

func TestNativeReadWireParityAndClose(t *testing.T) {
	t.Parallel()
	dir, whisperDir, metrics := nativeParitySeed.copy(t, nativeReadFixtureTime, nativeFindNames...)
	synctest.Test(t, func(t *testing.T) {
		// Classic Whisper reads use time.Now. Move this test's clock to
		// the fixture's time without changing it for other listeners.
		time.Sleep(time.Until(time.Unix(nativeReadFixtureTime, 0)))
		checkNativeReadWireParityAndClose(t, dir, whisperDir, metrics)
	})
}

func checkNativeReadWireParityAndClose(t *testing.T, dir, whisperDir string, metrics []readFixtureMetric) {
	t.Helper()
	const now, month = nativeReadFixtureTime, nativeReadFixtureTime - 121
	clock := func() time.Time { return time.Unix(now, 0) }
	metrics = metrics[:len(metrics)-len(nativeFindNames)]
	owner, err := v2core.OpenReadOnly(t.Context(), dir)
	requireNativeRead(t, err)
	t.Cleanup(func() { requireNativeRead(t, owner.Close()) })
	reader, err := v2read.New(t.Context(), owner)
	requireNativeRead(t, err)
	t.Cleanup(func() { requireNativeRead(t, reader.Close()) })
	native := NewNativeReadHandler(reader, clock, true)
	classic := NewCarbonserverListener(func(string) []points.Point { return nil })
	classic.SetWhisperData(whisperDir)
	classic.SetMaxMetricsRendered(100)
	classic.SetMaxMetricsGlobbed(100)
	classic.SetMaxGlobs(100)
	classic.logger, classic.accessLogger = zap.NewNop(), zap.NewNop()
	trie := newTrie(".wsp", 0, nil)
	for _, m := range metrics {
		trie.insert(strings.ReplaceAll(m.name, ".", "/")+".wsp", 0, 0, 0, 0)
	}
	classic.SetTrieIndex(true)
	classic.UpdateFileIndex(&fileIndex{trieIdx: trie})
	serving := NewCarbonserverListener(nil)
	serving.SetWhisperData(whisperDir)
	serving.SetTrieIndex(true)
	serving.SetMaxGlobs(100)
	serving.SetMaxMetricsRendered(100)
	serving.SetMaxMetricsGlobbed(100)
	serving.SetNativeGraphiteReader(reader)
	serving.logger, serving.accessLogger = zap.NewNop(), zap.NewNop()
	serving.UpdateFileIndex(&fileIndex{trieIdx: trie})
	mux := http.NewServeMux()
	mux.HandleFunc("/render/", serving.renderHandler)
	mux.HandleFunc("/info/", serving.infoHandler)

	same := func(path string, body []byte, classicHandler http.HandlerFunc, status int) {
		t.Helper()
		newRequest := func() *http.Request {
			return httptest.NewRequest(http.MethodPost, path, bytes.NewReader(body))
		}
		w1 := httptest.NewRecorder()
		classicHandler.ServeHTTP(w1, newRequest())
		for _, handler := range []http.Handler{native, mux} {
			w2 := httptest.NewRecorder()
			handler.ServeHTTP(w2, newRequest())
			match := bytes.Equal(w1.Body.Bytes(), w2.Body.Bytes())
			if w1.Code == http.StatusOK && w2.Code == http.StatusOK && strings.Contains(path, "format=pickle") {
				match = reflect.DeepEqual(nativeRenderPickle(t, w1.Body.Bytes()), nativeRenderPickle(t, w2.Body.Bytes()))
			}
			if w1.Code != status || w1.Code != w2.Code || w1.Header().Get("Content-Type") != w2.Header().Get("Content-Type") || !match {
				t.Fatalf("%s (%T) status=%d/%d want=%d types=%s/%s bytes=%d/%d", path, handler,
					w1.Code, w2.Code, status, w1.Header().Get("Content-Type"), w2.Header().Get("Content-Type"), w1.Body.Len(), w2.Body.Len())
			}
		}
	}
	for _, m := range metrics {
		for _, f := range []string{"json", "carbonapi_v2_pb"} {
			same("/info/?format="+f+"&target="+url.QueryEscape(m.name), nil, classic.infoHandler, http.StatusOK)
		}
		info := &protov3.MultiGlobRequest{Metrics: []string{m.name}}
		body, err := info.MarshalVT()
		requireNativeRead(t, err)
		same("/info/?format=carbonapi_v3_pb", body, classic.infoHandler, http.StatusOK)
		for _, r := range m.grid {
			// Retention equality, full rings, crossing the partition,
			// zero-width, forward clamping, and open coarse cells.
			boundary := now - int64(r.MaxRetention())
			for _, window := range [][2]int64{
				{boundary, now}, {boundary, max(boundary, month+int64(r.Step))}, {boundary - 1, now + 60},
				{boundary + int64(r.Step), boundary + int64(r.Step)}, {now - 3, now + 60},
			} {
				fetch := &protov3.MultiFetchRequest{Metrics: []*protov3.FetchRequest{{
					Name: m.name, StartTime: window[0], StopTime: window[1], PathExpression: "alias",
				}}}
				body, err := fetch.MarshalVT()
				requireNativeRead(t, err)
				same("/render/?format=carbonapi_v3_pb", body, classic.renderHandler, http.StatusOK)
				path := fmt.Sprintf("/render/?format=json&target=%s&from=%d&until=%d", m.name, window[0], window[1])
				same(path, nil, classic.renderHandler, http.StatusOK)
				same(strings.Replace(path, "format=json", "format=carbonapi_v2_pb", 1), nil, classic.renderHandler, http.StatusOK)
				same(strings.Replace(path, "format=json", "format=pickle", 1), nil, classic.renderHandler, http.StatusOK)
			}
		}
	}
	same("/info/?target=fixture.archive.missing", nil, classic.infoHandler, http.StatusNotFound)
	for _, tc := range [][2]int64{{now + 5, now + 60}, {month - 20000, month - 19900}, {now, now - 1}} {
		same(fmt.Sprintf("/render/?target=%s&from=%d&until=%d", metrics[0].name, tc[0], tc[1]), nil, classic.renderHandler, http.StatusNotFound)
	}
	same(fmt.Sprintf("/render/?target=fixture.archive.missing&from=%d&until=%d", month, now), nil, classic.renderHandler, http.StatusNotFound)
	info := &protov3.MultiGlobRequest{Metrics: []string{metrics[0].name, "fixture.archive.missing", metrics[1].name}}
	body, err := info.MarshalVT()
	requireNativeRead(t, err)
	same("/info/?format=carbonapi_v3_pb&allowPartial=1", body, classic.infoHandler, http.StatusOK)

	var readers, workers sync.WaitGroup
	start, closing := make(chan struct{}), make(chan struct{})
	readers.Add(12)
	for i := 0; i < 12; i++ {
		workers.Go(func() {
			<-start
			out, err := reader.Fetch(t.Context(), metrics[i].name, month-50, now, now)
			if err != nil || out == nil || len(out.Values) == 0 {
				t.Errorf("concurrent render result=%v err=%v", out, err)
			}
			readers.Done()
			<-closing
			out, err = reader.Fetch(t.Context(), metrics[i].name, month-50, now, now)
			if err != nil && !errors.Is(err, os.ErrClosed) || err == nil && (out == nil || len(out.Values) == 0) {
				t.Errorf("close race result=%v err=%v", out, err)
			}
		})
	}
	close(start)
	readers.Wait()
	close(closing)
	requireNativeRead(t, reader.Close())
	workers.Wait()
	requireNativeRead(t, owner.Close())
	for _, endpoint := range []string{
		"/info/?target=" + metrics[0].name,
		fmt.Sprintf("/render/?target=%s&from=%d&until=%d", metrics[0].name, month-50, now),
	} {
		w := httptest.NewRecorder()
		native.ServeHTTP(w, httptest.NewRequest(http.MethodGet, endpoint, nil))
		if w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), "snapshot:") {
			t.Fatalf("closed %s: %d %s", endpoint, w.Code, w.Body)
		}
	}
}
