package carbonserver

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-whisper"
	protov2 "github.com/go-graphite/protocol/carbonapi_v2_pb"
	protov3 "github.com/go-graphite/protocol/carbonapi_v3_pb"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A 10-minute cache-only window at a 60-second archive step materializes 10 slots.
func TestPerfCacheOnlyArchiveSlots(t *testing.T) {
	retentions := whisper.NewRetentionsNoPointer([]whisper.Retention{whisper.NewRetention(1, 60), whisper.NewRetention(60, 60)})
	series, err := cacheOnlySeries([]points.Point{{Timestamp: 360, Value: 42}}, retentions, whisper.Last, 0, 300, 900, 1000)
	if err != nil || series.step != 60 || len(series.values) != 10 || series.values[0] != 42 {
		t.Fatalf("archive result=%+v, err=%v", series, err)
	}
}

// Two distinct render aliases use 2 cache keys in both key modes.
func TestPerfRenderAliasKeys(t *testing.T) {
	listener := NewCarbonserverListener(nil)
	window := timeRange{100, 200}
	for _, canonical := range []bool{false, true} {
		listener.SetQueryCacheCanonicalKeys(canonical)
		first, _ := listener.getRenderCacheKeyAndSize(map[timeRange][]target{window: {{"metric", "alias-one"}}}, "json")
		second, _ := listener.getRenderCacheKeyAndSize(map[timeRange][]target{window: {{"metric", "alias-two"}}}, "json")
		if first == second {
			t.Fatalf("canonical=%t: aliased requests shared cache key %q", canonical, first)
		}
	}
}

// A filled query-cache item takes 0 pending-query locks to read.
func TestPerfQueryCacheHotHit(t *testing.T) {
	item := &QueryItem{QueryFinished: make(chan struct{})}
	item.StoreAndUnlock("result")
	read := make(chan bool, 1)
	item.mu.Lock()
	go func() {
		value, hit := item.FetchOrLock()
		read <- hit && value == "result"
	}()
	timer := time.NewTimer(250 * time.Millisecond)
	defer timer.Stop()
	select {
	case hit := <-read:
		item.mu.Unlock()
		if !hit {
			t.Error("completed item was not a hit")
		}
	case <-timer.C:
		item.mu.Unlock()
		<-read
		t.Error("completed item blocked on the pending-query lock")
	}
}

// Two identical streaming renders use 1 fetch per metric with the query cache enabled.
func TestPerfStreamingRenderCache(t *testing.T) {
	listener := NewCarbonserverListener(nil)
	listener.SetStreamingQueryCacheEnabled(true)
	listener.initializeCaches()
	request := map[timeRange][]target{{100, 200}: {{"metric", "metric"}}}
	calls := 0
	for attempt := range 2 {
		stream, hit, err := listener.renderResponseChannel(request, protoV2Format, &traceLogEntries{}, func() (chan response, error) {
			calls++
			out := make(chan response, 1)
			out <- response{Name: "metric", Values: []float64{17}}
			close(out)
			return out, nil
		})
		if err != nil || hit != (attempt == 1) {
			t.Fatalf("attempt %d: hit=%t, err=%v", attempt, hit, err)
		}
		count := 0
		for series := range stream {
			count++
			if series.Name != "metric" || len(series.Values) != 1 || series.Values[0] != 17 {
				t.Fatalf("streamed series=%+v", series)
			}
		}
		if count != 1 {
			t.Fatalf("streamed %d series, want 1", count)
		}
	}
	if calls != 1 {
		t.Fatalf("fetched %d times, want 1", calls)
	}
}

// A cached gRPC render of 101 series uses at most 100 response slots.
func TestPerfCachedGRPCBuffer(t *testing.T) {
	listener := NewCarbonserverListener(nil)
	responses := make([]response, 101)
	stream, hit, err := listener.renderCachedResponseChannel(nil, responses, true, nil, &traceLogEntries{}, time.Now())
	if err != nil || !hit || stream == nil {
		t.Fatalf("cached stream=%v hit=%t err=%v", stream, hit, err)
	}
	count := 0
	for range stream {
		count++
	}
	if count != len(responses) || cap(stream) > 100 {
		t.Fatalf("cached stream emitted %d series with %d response slots", count, cap(stream))
	}
}

// A stored series fetch calls the point cache 1 time.
func TestPerfCachePointReads(t *testing.T) {
	root := t.TempDir()
	const name = "metric"
	whisperFile, err := whisper.Create(filepath.Join(root, name+".wsp"), whisper.MustParseRetentionDefs("1s:1h"), whisper.Last, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := whisperFile.Close(); err != nil {
		t.Fatal(err)
	}
	now := int32(whisper.Now().Unix())
	calls := 0
	listener := NewCarbonserverListener(func(metric string) []points.Point {
		calls++
		if metric != name {
			t.Errorf("point cache read for %q, want %q", metric, name)
		}
		return []points.Point{{Timestamp: int64(now - 2), Value: 17}}
	})
	listener.SetWhisperData(root)
	result, err := listener.fetchSingleMetric(t.Context(), name, "", now-10, now)
	if err != nil || calls != 1 || len(result.Values) == 0 {
		t.Fatalf("point cache calls=%d, result slots=%d, err=%v", calls, len(result.Values), err)
	}
}

// Two negative HTTP finds reuse 1 encoded result and 1 expansion, in separate caches.
func TestPerfDiscoveryReuse(t *testing.T) {
	listener := newDiscoveryCacheTestListener(t)
	query := []string{"absent.*"}
	for attempt := range 2 {
		result, hit, err := listener.findResponse(t.Context(), zap.NewNop(), time.Now(), jsonFormat, "json", query)
		if !errors.As(err, new(errorNotFound)) || result == nil || result.files != 0 || hit != (attempt == 1) {
			t.Fatalf("find %d: %+v hit=%t err=%v", attempt, result, hit, err)
		}
	}
	expanded, hit, err := listener.getExpandedGlobsWithCache(t.Context(), zap.NewNop(), "render", query)
	if err != nil || !hit || len(expanded) != 1 || len(expanded[0].Files) != 0 || listener.findCache.ec.Items() != 1 || listener.globCache.ec.Items() != 1 {
		t.Fatalf("render expansion=%+v hit=%t err=%v, cache sizes=%d/%d", expanded, hit, err, listener.findCache.ec.Items(), listener.globCache.ec.Items())
	}
}

// Two negative gRPC finds populate 1 response cache entry and report 1 response cache hit.
func TestPerfGRPCDiscoveryReuse(t *testing.T) {
	listener := newDiscoveryCacheTestListener(t)
	for range 2 {
		if _, err := listener.Find(t.Context(), &protov2.GlobRequest{Query: "absent.*"}); status.Code(err) != codes.NotFound {
			t.Fatalf("missing gRPC find status=%v", err)
		}
	}
	if hits := atomic.LoadUint64(&listener.metrics.FindCacheHit); hits != 1 || listener.findCache.ec.Items() != 1 {
		t.Fatalf("missing gRPC finds: %d hits, %d cached results", hits, listener.findCache.ec.Items())
	}
}

// A 1-second discovery override expires a cached miss before the ordinary 300-second entry.
func TestPerfDiscoveryExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		listener := newDiscoveryCacheTestListener(t)
		if err := listener.SetDiscoveryCacheTTLs(map[string]time.Duration{"fast": time.Second}); err != nil {
			t.Fatal(err)
		}
		find := func(query string, wantFiles int, wantHit bool) {
			t.Helper()
			result, hit, err := listener.findResponse(t.Context(), zap.NewNop(), time.Now(), jsonFormat, "json", []string{query})
			validStatus := wantFiles == 0 && errors.As(err, new(errorNotFound)) || wantFiles > 0 && err == nil
			if !validStatus || result == nil || result.files != wantFiles || hit != wantHit {
				t.Fatalf("%s: result=%+v hit=%t err=%v", query, result, hit, err)
			}
		}
		find("fast.*", 0, false)
		find("ordinary.*", 0, false)
		for _, name := range []string{"fast.new", "ordinary.new"} {
			if listener.insertRealtimeMetric(listener.CurrentFileIndex().trieIdx, name) == nil {
				t.Fatal("insert failed", name)
			}
		}
		time.Sleep(2 * time.Second)
		find("fast.*", 1, false)
		find("ordinary.*", 0, true)
		time.Sleep(299 * time.Second)
		find("ordinary.*", 1, false)
	})
}

// Two identical sealed Prometheus Selects at the same generation return 1 reusable cache version.
func TestPerfPromCacheEligibility(t *testing.T) {
	listener, _, _, _ := newSelectFixtureSources(t, promwire.QueryLimits{})
	handler := listener.newHTTPMux()
	first, body := cacheFixtureToken(t, handler, selectFixtureTenant, "1")
	second, again := cacheFixtureToken(t, handler, selectFixtureTenant, "1")
	if first == "" || second != first || !bytes.Equal(body, again) {
		t.Fatalf("sealed cache versions=%q/%q, equal bodies=%t", first, second, bytes.Equal(body, again))
	}
	checkCacheStatus(t, handler, http.MethodPost, selectFixtureTenant, cacheFixtureBody(t, first), http.StatusNoContent)
}

// One sparse metadata request returns the 1 present series without splitting the request.
func TestPerfSparseMetadataBatch(t *testing.T) {
	listener := newQueryCacheTestListener(t, []string{"present"}, 60, renderSampleMixed)
	body, err := (&protov3.MultiGlobRequest{Metrics: []string{"absent", "present"}}).MarshalVT()
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/info/?format=carbonapi_v3_pb&allowPartial=1", bytes.NewReader(body))
	writer := httptest.NewRecorder()
	listener.infoHandler(writer, request)
	var result protov3.MultiMetricsInfoResponse
	if err := result.UnmarshalVT(writer.Body.Bytes()); writer.Code != http.StatusOK || err != nil || len(result.Metrics) != 1 || result.Metrics[0].Name != "present" {
		t.Fatalf("sparse info status=%d result=%+v err=%v", writer.Code, result.Metrics, err)
	}
}

// With no fetch-worker override and 2 execution threads, a render uses 4 fetch workers.
func TestPerfDefaultFetchWorkers(t *testing.T) {
	previous := runtime.GOMAXPROCS(2)
	defer runtime.GOMAXPROCS(previous)
	listener, files, leaves := fetchWorkersFixtureOnFS(t, 8, "/store", vfs.NewMem())
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan struct{}, len(files))
		release := make(chan struct{})
		listener.cacheGet = func(string) []points.Point {
			entered <- struct{}{}
			<-release
			return nil
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			_, _ = listener.fetchData(context.Background(), "fetch.*", "", files, leaves, nil, 1789999872, 1790000000)
		}()
		synctest.Wait()
		if got := len(entered); got != 4 {
			t.Errorf("started %d fetch workers, want 4", got)
		}
		close(release)
		<-done
	})
}

// Overlaying 2 cached points on a stored response makes 0 heap allocations for intermediate slots.
func TestPerfCacheGapWork(t *testing.T) {
	listener := NewCarbonserverListener(nil)
	values := make([]float64, 64)
	series := response{StartTime: 100, StopTime: 164, StepTime: 1, Values: values}
	cache := []points.Point{{Timestamp: 101, Value: 9}, {Timestamp: 163, Value: 12}}
	if got := testing.AllocsPerRun(10, func() { series.enrichFromCache(listener, cache) }); got != 0 || values[1] != 9 || values[63] != 12 {
		t.Fatalf("overlay allocations=%g, end values=%v/%v", got, values[1], values[63])
	}
}

// A disabled request log performs 0 structured field encodes.
func TestPerfDroppedRequestLog(t *testing.T) {
	var output bytes.Buffer
	logger := zap.New(zapcore.NewCore(zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()), zapcore.AddSync(&output), zap.WarnLevel))
	encodes := 0
	field := zap.Object("request", zapcore.ObjectMarshalerFunc(func(zapcore.ObjectEncoder) error {
		encodes++
		return nil
	}))
	request := newRequestLogger(t.Context(), logger, field).zap()
	request.Info("disabled")
	if encodes != 0 || output.Len() != 0 {
		t.Fatalf("disabled log encoded %d fields and wrote %d bytes", encodes, output.Len())
	}
	request.Warn("enabled")
	if encodes != 1 || output.Len() == 0 {
		t.Fatalf("enabled log encoded %d fields and wrote %d bytes", encodes, output.Len())
	}
}

// A query-cache budget of 1 MiB holds one 768 KiB entry but not two.
func TestPerfQueryCacheBudget(t *testing.T) {
	listener := NewCarbonserverListener(nil)
	listener.SetQueryCacheSizeMB(1)
	listener.initializeCaches()
	cache := listener.queryCache.ec
	cache.Set("first", "result", 768<<10, 300)
	if _, ok := cache.Get("first"); !ok {
		t.Fatal("1 MiB cache did not keep a 768 KiB entry")
	}
	cache.Set("second", "result", 768<<10, 300)
	if cache.Items() != 1 || cache.Size() != 768<<10 {
		t.Fatalf("cache retains %d entries and %d bytes", cache.Items(), cache.Size())
	}
}
