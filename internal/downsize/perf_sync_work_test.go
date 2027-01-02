package downsize

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
)

func perfSyncHTTP(handler http.Handler) http.RoundTripper {
	return syncInfoRoundTrip(func(request *http.Request) (*http.Response, error) {
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		return recorder.Result(), nil
	})
}

type perfWindowReads struct {
	*fakeSync
	digests, points, release chan struct{}
}

func (backend *perfWindowReads) Digest(ctx context.Context, host string, names []string, from, until int64) (map[string][]syncDigest, error) {
	if backend.digests != nil {
		backend.digests <- struct{}{}
		<-backend.release
	}
	return backend.fakeSync.Digest(ctx, host, names, from, until)
}

func (backend *perfWindowReads) Fetch(ctx context.Context, host string, names []string, from, until int64) (map[string]syncSeries, error) {
	if backend.points != nil {
		backend.points <- struct{}{}
		<-backend.release
	}
	return backend.fakeSync.Fetch(ctx, host, names, from, until)
}

// spec: Window verification starts 3 digest reads together for 2 donors and 1 target.
func TestPerfWindowDigestFanout(t *testing.T) {
	t.Parallel()
	checkPerfWindowReadFanout(t, true)
}

// spec: Window verification without digest support starts 3 point reads together for 2 donors and 1 target.
func TestPerfWindowPointFanout(t *testing.T) {
	t.Parallel()
	checkPerfWindowReadFanout(t, false)
}

func checkPerfWindowReadFanout(t *testing.T, digest bool) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		backend := &perfWindowReads{fakeSync: newFakeSync(), release: make(chan struct{})}
		starts := make(chan struct{}, 12)
		if digest {
			backend.digests = starts
		} else {
			backend.points = starts
		}
		for _, host := range []string{syncT, syncD1, syncD2} {
			backend.put(host, "metric", syncTestSchema)
			backend.noDigest[host] = !digest
		}
		controller := &syncer{o: syncOptions{to: syncT, from: []string{syncD1, syncD2}}, b: backend}
		controller.masks.Store("metric", uint64(3))
		done := make(chan error, 1)
		go func() {
			done <- controller.checkWindow(t.Context(), &syncRow{}, []string{"metric"}, nil, syncRange{From: syncTestNow - 86400, Until: syncTestNow})
		}()
		synctest.Wait()
		if count := len(starts); count != 3 {
			t.Errorf("started %d reads before releasing the first, want 3", count)
		}
		close(backend.release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

// spec: An export cut after 3 of 4 records revalidates the complete prefix together, using 3 requests in all.
func TestPerfTruncatedWindowRevalidatesPrefix(t *testing.T) {
	t.Parallel()
	const donor = "http://donor"
	source := nativeControllerStore(t)
	names := []string{"a", "b", "c", "d"}
	for _, name := range names {
		addPoints(t, source, name, 1)
	}
	service := nativeControllerService(t, source)
	backend := newSyncLiveBackend(syncLiveOptions{})
	backend.m.client.Transport = perfSyncHTTP(service)
	var requests [][]string
	backend.client.Transport = perfSyncHTTP(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var export struct {
			Session string
			Names   []string
			Window  *chunkstore.NativeWindow
		}
		if err := json.NewDecoder(request.Body).Decode(&export); err != nil {
			t.Error(err)
			return
		}
		requests = append(requests, export.Names)
		truncated := len(export.Names) == 4
		if truncated {
			export.Names = export.Names[:3]
		}
		body, err := json.Marshal(export)
		if err != nil {
			t.Error(err)
			return
		}
		request.Body = io.NopCloser(bytes.NewReader(body))
		recorder := httptest.NewRecorder()
		service.ServeHTTP(recorder, request)
		data := recorder.Body.Bytes()
		if recorder.Code == http.StatusOK && truncated {
			if len(data) < 28+sha256.Size || string(data[:8]) != "BKTFR003" {
				t.Error("fixture did not produce a window export")
				return
			}
			binary.BigEndian.PutUint32(data[24:28], 4)
			data = data[:len(data)-sha256.Size]
		}
		writer.WriteHeader(recorder.Code)
		_, _ = writer.Write(data)
	}))
	window := syncRange{From: testMetricNow - 20, Until: testMetricNow}
	got, err := backend.WindowPresence(t.Context(), donor, names, window)
	if err != nil || len(got) != 4 {
		t.Fatalf("revalidated results = %v: %v", got, err)
	}
	if want := [][]string{names, names[:3], names[3:]}; !reflect.DeepEqual(requests, want) {
		t.Fatalf("export requests = %v, want %v", requests, want)
	}
}

// spec: A copy producer reports 2 oversized names locally and queues 0 of them for transfer.
func TestPerfOversizedLegacyNamesStayLocal(t *testing.T) {
	t.Parallel()
	journal, err := openCopyJournal(filepath.Join(t.TempDir(), "copy"), "test")
	if err != nil {
		t.Fatal(err)
	}
	defer journal.close()
	invalid := []string{"a" + strings.Repeat("x", chunkstore.MaxMetricNameBytes), "b" + strings.Repeat("é", chunkstore.MaxMetricNameBytes/2)}
	names := append([]string{"0"}, invalid...)
	names = append(names, "z")
	source := copySource{origin: "donor", next: func() (string, error) {
		if len(names) == 0 {
			return "", io.EOF
		}
		name := names[0]
		names = names[1:]
		return name, nil
	}}
	copier := &planFreeCopier{journal: journal, sizer: &batchSizer{budget: 1 << 20, maxNames: 8}}
	batches := make(chan copyBatch, 4)
	if err := copier.produce(t.Context(), source, nil, batches); err != nil {
		t.Fatal(err)
	}
	close(batches)
	var sent []string
	for batch := range batches {
		sent = append(sent, batch.names...)
	}
	if !reflect.DeepEqual(sent, []string{"0", "z"}) || copier.skippedCount() != 2 {
		t.Fatalf("queued=%d names, skipped=%d; want 2 valid names and 2 skips", len(sent), copier.skippedCount())
	}
}

// spec: Window batches on the same donor reuse one validated pin across five minutes and retire the old pin before using it beyond fifteen minutes.
func TestPerfWindowPinReuse(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		const donor = "http://donor"
		opened, closed := 0, 0
		backend := newSyncLiveBackend(syncLiveOptions{})
		backend.m.client.Transport = perfSyncHTTP(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			switch request.Method {
			case http.MethodPost:
				opened++
				_ = json.NewEncoder(writer).Encode(nativeSourceCheckpoint{ID: strings.Repeat("a", 32)})
			case http.MethodDelete:
				closed++
			default:
				t.Errorf("unexpected pin request: %s", request.Method)
			}
		}))
		finish := backend.beginWindowCopy()
		defer finish()
		borrow := func() {
			t.Helper()
			controller, release, err := backend.windowController(t.Context(), backend.m, donor)
			if err != nil {
				t.Fatal(err)
			}
			defer release()
			if _, err = controller.session(t.Context(), donor); err != nil {
				t.Fatal(err)
			}
		}
		borrow()
		time.Sleep(5 * time.Minute)
		borrow()
		if opened != 1 || closed != 0 {
			t.Fatalf("before expiry: opened=%d closed=%d, want 1 and 0", opened, closed)
		}
		time.Sleep(10*time.Minute + time.Nanosecond)
		borrow()
		if opened != 2 || closed != 1 {
			t.Fatalf("after expiry: opened=%d closed=%d, want 2 and 1", opened, closed)
		}
	})
}

// spec: With 1 donor export slot, 0 queued window selections reach the donor.
func TestPerfNativeWindowSelectionQueue(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		backend := newSyncLiveBackend(syncLiveOptions{})
		backend.m.client.Transport = perfSyncHTTP(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			switch request.URL.Path {
			case "/v1/native/capabilities":
				_, _ = writer.Write([]byte(`{"NativeExportConcurrency":1}`))
			case "/v1/native/source":
				_ = json.NewEncoder(writer).Encode(nativeSourceCheckpoint{ID: strings.Repeat("a", 32)})
			}
		}))
		starts := make(chan struct{}, 2)
		backend.client.Transport = syncInfoRoundTrip(func(request *http.Request) (*http.Response, error) {
			starts <- struct{}{}
			<-request.Context().Done()
			return nil, request.Context().Err()
		})
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 2)
		goSelect := func() {
			_, err := backend.windowPresenceRangesOnce(ctx, "http://donor", []string{"metric"}, syncRanges{{From: 1, Until: 2}})
			done <- err
		}
		go goSelect()
		synctest.Wait()
		go goSelect()
		synctest.Wait()
		if count := len(starts); count != 1 {
			t.Errorf("donor received %d export requests, want 1", count)
		}
		cancel()
		for range 2 {
			if err := <-done; !errors.Is(err, context.Canceled) {
				t.Fatal(err)
			}
		}
	})
}

// spec: A donor advertising 24 export slots gets at most 15 concurrent window selections, leaving 1 usable slot for pulls.
func TestPerfNativeWindowSelectionCapacity(t *testing.T) {
	t.Parallel()
	const donor = "http://donor"
	backend := newSyncLiveBackend(syncLiveOptions{})
	backend.m.client.Transport = perfSyncHTTP(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/v1/native/capabilities":
			_, _ = writer.Write([]byte(`{"NativeExportConcurrency":24}`))
		case "/v1/native/source":
			_ = json.NewEncoder(writer).Encode(nativeSourceCheckpoint{ID: strings.Repeat("a", 32)})
		}
	}))
	backend.client.Transport = syncInfoRoundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusConflict, Body: http.NoBody}, nil
	})
	if _, err := backend.windowPresenceRangesOnce(t.Context(), donor, []string{"metric"}, syncRanges{{From: 1, Until: 2}}); err != nil {
		t.Fatal(err)
	}
	saved, ok := backend.windowSelectionSlots.Load(donor)
	if !ok {
		t.Fatal("selection budget not cached")
	}
	slots, err := saved.(*windowSelectionCapacity).load()
	if err != nil || cap(slots) != 15 {
		t.Fatalf("selection budget = %d, want 15: %v", cap(slots), err)
	}
}
