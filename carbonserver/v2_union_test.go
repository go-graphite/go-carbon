package carbonserver

import (
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-whisper"
	protov2 "github.com/go-graphite/protocol/carbonapi_v2_pb"
	"go.uber.org/zap"
)

func TestGraphiteReadUnionAndQuotas(t *testing.T) {
	const now = nativeServingFixtureTime
	root, dir, metrics := nativeServingSeed.copy(t, now, "fixture.mixed.native")
	owner, reader, err := v2daemon.OpenServing(t.Context(), root)
	requireNativeRead(t, err)
	t.Cleanup(func() { requireNativeRead(t, owner.Close()) })
	intake, err := owner.Listen(t.Context(), "127.0.0.1:0", nil)
	requireNativeRead(t, err)
	t.Cleanup(func() { requireNativeRead(t, reader.Close()) })

	const classicName = "fixture.mixed.classic"
	path := filepath.Join(dir, "fixture", "mixed", "classic.wsp")
	w, err := whisper.CreateWithOptions(path, whisper.NewRetentionsNoPointer([]whisper.Retention{whisper.NewRetention(1, 64)}),
		whisper.Last, 0, &whisper.Options{Sparse: true, Now: func() time.Time { return time.Unix(now, 0) }})
	requireNativeRead(t, err)
	requireNativeRead(t, w.Update(11, now-3))
	requireNativeRead(t, w.Close())
	previousClock := whisper.Now
	whisper.Now = func() time.Time { return time.Unix(now, 0) }
	t.Cleanup(func() { whisper.Now = previousClock })

	newListener := func() *CarbonserverListener {
		l := NewCarbonserverListener(func(string) []points.Point { return nil })
		l.logger, l.accessLogger = zap.NewNop(), zap.NewNop()
		l.SetWhisperData(dir)
		l.SetTrieIndex(true)
		l.SetMaxGlobs(100)
		l.SetMaxMetricsGlobbed(100)
		l.SetMaxMetricsRendered(100)
		return l
	}
	native, classic := newListener(), newListener()
	native.SetNativeGraphiteReader(reader)
	const classicBytes = int64(1000)
	trie := newTrie(".wsp", 0, func(string) (int64, int64, int64) { return classicBytes, 15, 64 })
	native.SetGlobCacheEnabled(true)
	native.SetGlobCacheSizeMB(1)
	native.UpdateFileIndex(&fileIndex{trieIdx: trie})
	findURL := "/metrics/find/?format=carbonapi_v2_pb&query=fixture.mixed.*"
	check := func(handler http.HandlerFunc, path string) *httptest.ResponseRecorder {
		t.Helper()
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		return w
	}
	first := check(native.findHandler, findURL)
	hit := check(native.findHandler, findURL)
	if first.Code != http.StatusOK || first.Code != hit.Code || !bytes.Equal(first.Body.Bytes(), hit.Body.Bytes()) ||
		native.nativeArchive.findCache.ec.Items() != 1 {
		t.Fatal("an empty classic trie must allow a cached native expansion")
	}
	overlap, err := trie.insert(metricStoreVirtualPath(metrics[0].name), classicBytes, 15, 64, 0)
	requireNativeRead(t, err)
	file, err := trie.insert(metricStoreVirtualPath(classicName), classicBytes, 15, 64, 0)
	requireNativeRead(t, err)
	index := &fileIndex{trieIdx: trie}
	native.UpdateFileIndex(index)
	classic.UpdateFileIndex(index)

	for _, request := range []struct {
		path            string
		native, classic http.HandlerFunc
	}{
		{"/info/?target=" + classicName, native.infoHandler, classic.infoHandler},
		{fmt.Sprintf("/render/?target=%s&from=%d&until=%d", classicName, now-4, now-2), native.renderHandler, classic.renderHandler},
	} {
		a := check(request.native, request.path)
		b := check(request.classic, request.path)
		if a.Code != http.StatusOK || a.Code != b.Code || a.Header().Get("Content-Type") != b.Header().Get("Content-Type") || a.Body.String() != b.Body.String() {
			t.Fatalf("%s native=%d %s classic=%d %s", request.path, a.Code, a.Body, b.Code, b.Body)
		}
	}
	found := check(native.findHandler, findURL)
	var glob protov2.GlobResponse
	requireNativeRead(t, glob.UnmarshalVT(found.Body.Bytes()))
	var order []string
	for _, match := range glob.Matches {
		if !match.IsLeaf {
			t.Fatalf("unexpected branch: %v", match)
		}
		order = append(order, match.Path)
	}
	if found.Code != http.StatusOK || !reflect.DeepEqual(order, []string{classicName, "fixture.mixed.native"}) {
		t.Fatalf("union Find = %v, status %d", order, found.Code)
	}

	native.SetQuotas([]*Quota{{Pattern: "/", Metrics: int64(len(metrics) + 1)}})
	update := fileListUpdate{listener: native, trieIdx: trie, logger: zap.NewNop()}
	update.addNativeQuotaMetrics()
	throughputs, err := trie.applyQuotas(time.Minute, native.getQuotas()...)
	requireNativeRead(t, err)
	trie.refreshUsage(throughputs)
	usage := quotaStorageUsage(trie.root)
	if usage.Metrics != int64(len(metrics)+1) || usage.PhysicalSize != 30 || overlap.meta.Load().(*fileMeta).logicalSize != classicBytes {
		t.Fatalf("quota union counted the wrong storage: %+v", usage)
	}
	if !native.ShouldThrottleMetric(points.OnePoint("fixture.mixed.new", 1, now), false) ||
		native.ShouldThrottleMetric(points.OnePoint("fixture.mixed.native", 1, now), false) {
		t.Fatal("quota must account for native names but admit already known names")
	}
	render := fmt.Sprintf("/render/?target=%s&from=%d&until=%d", classicName, now-4, now-2)
	check(native.renderHandler, render)
	m := file.meta.Load().(*fileMeta)
	if atomic.LoadInt64(&m.readHits) != 1 || atomic.LoadInt64(&m.readBytes) != 2*whisper.PointSize {
		t.Fatalf("fallback read hits=%d bytes=%d", m.readHits, m.readBytes)
	}
	limited, err := NewGlobQueryRateLimiter("^fixture[.]mixed[.]classic$", 0)
	requireNativeRead(t, err)
	for _, l := range []*CarbonserverListener{classic, native} {
		l.SetHeavyGlobQueryRateLimiters([]*GlobQueryRateLimiter{limited})
	}
	a, b := check(classic.renderHandler, render), check(native.renderHandler, render)
	if a.Code != http.StatusBadRequest || a.Code != b.Code || a.Body.String() != b.Body.String() {
		t.Fatalf("quota rejection changed: classic %d %q, native %d %q", a.Code, a.Body, b.Code, b.Body)
	}
	native.SetHeavyGlobQueryRateLimiters(nil)
	classic.SetHeavyGlobQueryRateLimiters(nil)

	// Coarse Render starts outside fine retention and includes the closed
	// and open intervals changed by the new fine samples.
	changed := metrics[0]
	const step = 5
	bucket := (now - 100) / step * step
	coarse := func(until int) string {
		return fmt.Sprintf("/render/?target=%s&from=%d&until=%d", changed.name, now-changed.grid[0].MaxRetention()-1, until)
	}
	closed, open := coarse(bucket+step), coarse(now)
	before := map[string]*httptest.ResponseRecorder{
		closed: check(native.renderHandler, closed),
		open:   check(native.renderHandler, open),
	}
	path = filepath.Join(dir, metricStoreVirtualPath(changed.name))
	w, err = whisper.OpenWithOptions(path, &whisper.Options{Now: whisper.Now})
	requireNativeRead(t, err)
	var writes []*whisper.TimeSeriesPoint
	conn, err := net.DialTimeout("tcp", intake.Addr().String(), 3*time.Second)
	requireNativeRead(t, err)
	defer conn.Close()
	requireNativeRead(t, conn.SetDeadline(time.Now().Add(3*time.Second)))
	for _, start := range []int{bucket, now - now%step} {
		for stamp := start; stamp < min(start+step, now); stamp++ {
			writes = append(writes, &whisper.TimeSeriesPoint{Time: stamp, Value: 47})
			_, err := fmt.Fprintf(conn, "%s 47 %d\n", changed.name, stamp)
			requireNativeRead(t, err)
		}
	}
	requireNativeRead(t, conn.(*net.TCPConn).CloseWrite())
	_, err = io.Copy(io.Discard, conn)
	requireNativeRead(t, err)
	requireNativeRead(t, w.UpdateMany(writes))
	requireNativeRead(t, w.Close())
	checkRollups := func(phase string) {
		t.Helper()
		for _, query := range []string{closed, open} {
			old := before[query]
			a, b := check(classic.renderHandler, query), check(native.renderHandler, query)
			if old.Code != http.StatusOK || old.Body.String() == a.Body.String() || a.Code != b.Code || a.Body.String() != b.Body.String() {
				t.Fatalf("%s %s: before=%d %s, classic=%d %s, native=%d %s", phase, query, old.Code, old.Body, a.Code, a.Body, b.Code, b.Body)
			}
		}
	}
	checkRollups("pending")
	requireNativeRead(t, reader.Close())
	requireNativeRead(t, owner.Close())
	maint, err := v2core.OpenMaintenance(t.Context(), root)
	requireNativeRead(t, err)
	t.Cleanup(func() { requireNativeRead(t, maint.Close()) })
	stats, err := maint.Maintain(t.Context(), v2core.MaintenanceOptions{
		MaxPartBytes: 8 << 20, Rollup: &v2core.RollupOptions{Through: now, Workers: 2},
	})
	requireNativeRead(t, err)
	if stats.SegmentsRetired == 0 || !stats.Rollup.Complete {
		t.Fatalf("intake did not seal: %+v", stats)
	}
	requireNativeRead(t, maint.Close())
	sealed, sealedReader, err := v2daemon.OpenServing(t.Context(), root)
	requireNativeRead(t, err)
	t.Cleanup(func() { requireNativeRead(t, sealed.Close()) })
	t.Cleanup(func() { requireNativeRead(t, sealedReader.Close()) })
	native.SetNativeGraphiteReader(sealedReader)
	checkRollups("sealed")
}

func TestNativeRenderCacheDurableIntake(t *testing.T) {
	const now = nativeServingFixtureTime
	root, _, metrics := nativeServingSeed.copy(t, now, "fixture.mixed.native")
	name := metrics[0].name // The writer needs a part for this metric's scope.
	owner, reader, err := v2daemon.OpenServing(t.Context(), root)
	requireNativeRead(t, err)
	t.Cleanup(func() { requireNativeRead(t, owner.Close()) })
	t.Cleanup(func() { requireNativeRead(t, reader.Close()) })
	intake, err := owner.Listen(t.Context(), "127.0.0.1:0", nil)
	requireNativeRead(t, err)

	listener := NewCarbonserverListener(nil)
	listener.logger, listener.accessLogger = zap.NewNop(), zap.NewNop()
	listener.SetQueryCacheEnabled(true)
	listener.SetQueryCacheSizeMB(1)
	listener.initializeCaches()
	listener.SetNativeGraphiteReader(reader)
	second := int64(now)
	listener.nativeArchive.now = func() time.Time { return time.Unix(second, 0) }
	targets := map[timeRange][]target{{now - 8, now - 2}: {{Name: name, PathExpression: name}}}

	fetch := func(wantHit bool) fetchResponse {
		t.Helper()
		result, hit, err := listener.fetchWithCache(t.Context(), zap.NewNop(), protoV2Format, targets, &traceLogEntries{})
		requireNativeRead(t, err)
		if hit != wantHit || result.metricsFetched != 1 {
			t.Fatalf("cache hit=%v want=%v, metrics=%d", hit, wantHit, result.metricsFetched)
		}
		return result
	}
	const stamp = now - 5
	baseline := fetch(false)
	if !bytes.Equal(baseline.data, fetch(true).data) {
		t.Fatal("cache changed the baseline reply")
	}
	for i, value := range []int{47, 83} {
		conn, err := net.DialTimeout("tcp", intake.Addr().String(), 3*time.Second)
		requireNativeRead(t, err)
		requireNativeRead(t, conn.SetDeadline(time.Now().Add(3*time.Second)))
		_, err = fmt.Fprintf(conn, "%s %d %d\n", name, value, stamp)
		requireNativeRead(t, err)
		requireNativeRead(t, conn.(*net.TCPConn).CloseWrite())
		_, err = io.Copy(io.Discard, conn)
		requireNativeRead(t, err)
		requireNativeRead(t, conn.Close())
		if got := intake.Stats().Applied; got != uint64(i+1) {
			t.Fatalf("durable intake applied %d points, want %d", got, i+1)
		}

		fresh := fetch(false)
		var decoded protov2.MultiFetchResponse
		requireNativeRead(t, decoded.UnmarshalVT(fresh.data))
		metric := decoded.Metrics[0]
		if slot := (stamp - metric.StartTime) / metric.StepTime; metric.IsAbsent[slot] || metric.Values[slot] != float64(value) {
			t.Fatalf("first read after commit did not see %d: %+v", value, metric)
		}
		listener.SetQueryCacheEnabled(false)
		if !bytes.Equal(fetch(false).data, fresh.data) {
			t.Fatal("cached path differed from the uncached response")
		}
		listener.SetQueryCacheEnabled(true)
		if !bytes.Equal(fetch(true).data, fresh.data) {
			t.Fatal("cache did not retain the post-commit response")
		}
	}
	second++
	fetch(false)
	fetch(true)
}
