package downsize

import (
	"context"
	"encoding/json"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
)

// Real exporter/importer receipts reproduce an absent target with pending
// writes. Reusing the original pull would return its deferred receipt forever,
// even after the target becomes available.
func TestSyncWindowDeferredResume(t *testing.T) {
	t.Parallel()
	for _, lostAck := range []bool{false, true} {
		t.Run(map[bool]string{false: "acknowledged", true: "lost-ack"}[lostAck], func(t *testing.T) {
			ctx := context.Background()
			source, target := nativeControllerStore(t), nativeControllerStore(t)
			names := []string{"deferred", "existing"}
			addPoints(t, source, names[0], 1)
			addPoints(t, source, names[1], 2)
			addPoints(t, target, names[1], 42)
			var pending atomic.Bool
			pending.Store(true)
			target.SetTransferPending(func(name string) bool { return name == names[0] && pending.Load() })
			donor := httptest.NewServer(nativeControllerService(t, source))
			defer donor.Close()
			handler := nativeControllerService(t, target)
			var fail atomic.Bool
			var deferred atomic.Int64
			survivor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/native/pull" && !pending.Load() {
					deferred.Add(1)
					if fail.CompareAndSwap(true, false) {
						rec := httptest.NewRecorder()
						handler.ServeHTTP(rec, r)
						if rec.Code != 200 {
							t.Errorf("pull: %s", rec.Body.String())
						}
						http.Error(w, "lost deferred acknowledgement", 503)
						return
					}
				}
				handler.ServeHTTP(w, r)
			}))
			defer survivor.Close()
			path := filepath.Join(unsyncedStateDir(t), "copy")
			windows := syncRanges{{From: testMetricNow - 10, Until: testMetricNow}}
			copy := func() (syncCopyResult, error) {
				return newSyncLiveBackend(syncLiveOptions{}).CopyWindow(ctx, donor.URL, survivor.URL, names, path, windows)
			}
			first, err := copy()
			if err != nil || first.Copied != 1 || len(first.Failed) != 1 || first.Failed[0] != names[0] {
				t.Fatal(first, err)
			}
			pending.Store(false)
			fail.Store(lostAck)
			if lostAck {
				_, _ = copy()
			}
			result, err := copy()
			if err != nil || result.Copied != 2 || len(result.Failed) != 0 {
				t.Fatal(result, err)
			}
			if deferred.Load() != 1 {
				t.Fatal("deferred pull replayed", deferred.Load())
			}
			for i, n := range names {
				snap, err := target.Snapshot(ctx, n)
				if err != nil {
					t.Fatal(err)
				}
				value := float64(1)
				if i == 1 {
					value = 42
				}
				found := false
				for _, a := range snap.Archives {
					for _, p := range a.Points {
						if p.Value == value {
							found = true
						}
					}
				}
				if !found {
					t.Fatal("missing source or target-wins point", n, snap)
				}
			}
			// The original receipt remains immutable and the completed selection is
			// durable; a second resume must issue no further pull.
			result, err = copy()
			if err != nil || result.Copied != 2 || deferred.Load() != 1 {
				t.Fatal(result, err, deferred.Load())
			}
		})
	}
}

// A deferred receipt may copy fine points while refusing an incomplete coarse
// boundary. Its completed bitmap must not hide that residual on later resumes.
func TestSyncWindowDeferredBoundaryRemainsResidual(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	source, target := nativeControllerStore(t), nativeControllerStore(t)
	base := testMetricNow/60*60 - 120
	ret := []store.Retention{{Step: 10, Count: 128}, {Step: 60, Count: 128}}
	snap := store.Snapshot{Metadata: store.Metadata{MetricConfig: store.MetricConfig{Name: "boundary", AggregationMethod: store.Sum, Retentions: ret}}, Archives: []store.Archive{
		{Retention: ret[0], Points: []store.Point{{Timestamp: base, Value: 1}}},
		{Retention: ret[1], Points: []store.Point{{Timestamp: base, Value: 2}}},
	}}
	if _, err := source.CreateFromSnapshot(ctx, snap); err != nil {
		t.Fatal(err)
	}
	var pending atomic.Bool
	pending.Store(true)
	source.SetNativePendingSnapshot(func() (map[string]struct{}, error) {
		if pending.Load() {
			return map[string]struct{}{"boundary": {}}, nil
		}
		return nil, nil
	})
	donor := httptest.NewServer(nativeControllerService(t, source))
	defer donor.Close()
	survivor := httptest.NewServer(nativeControllerService(t, target))
	defer survivor.Close()
	path := filepath.Join(unsyncedStateDir(t), "copy")
	for range 3 {
		res, err := newSyncLiveBackend(syncLiveOptions{}).CopyWindow(ctx, donor.URL, survivor.URL, []string{"boundary"}, path, syncRanges{{From: base, Until: base + 20}})
		if err != nil || res.Copied != 0 || len(res.Failed) != 1 || res.Failed[0] != "boundary" {
			t.Fatal("lost deferred boundary residual", res, err)
		}
		pending.Store(false)
	}
}

// Use actual buckyd receipts and compare both the copied and refused target
// archives. Once the refusal is durable, reopening the copy must only replay it.
func TestSyncWindowArchiveConflictSkipsDeferredPulls(t *testing.T) {
	t.Parallel()
	source, target := nativeControllerStore(t), nativeControllerStore(t)
	names := []string{"conflict", "healthy"}
	from, until := testMetricNow-100, testMetricNow
	retention := store.Retention{Step: 10, Count: 10}
	seed := func(s *store.Store, name string, p store.Point) {
		t.Helper()
		snap := store.Snapshot{
			Metadata: store.Metadata{MetricConfig: store.MetricConfig{
				Name: name, Retentions: []store.Retention{retention}, AggregationMethod: store.Sum,
			}},
			Archives: []store.Archive{{Retention: retention, Points: []store.Point{p}}},
		}
		if _, err := s.CreateFromSnapshot(t.Context(), snap); err != nil {
			t.Fatal(err)
		}
	}
	seed(source, names[0], store.Point{Timestamp: from, Value: 1})
	seed(target, names[0], store.Point{Timestamp: until, Value: 42})
	seed(source, names[1], store.Point{Timestamp: from + 10, Value: math.Copysign(0, -1)})
	seed(target, names[1], store.Point{Timestamp: from + 20, Value: math.SmallestNonzeroFloat64})
	before, err := target.Snapshot(t.Context(), names[0])
	if err != nil {
		t.Fatal(err)
	}
	donor := httptest.NewServer(nativeControllerService(t, source))
	defer donor.Close()
	var pulls, zeroCopy, zeroCopyBytes, copied atomic.Int64
	handler := nativeControllerService(t, target)
	survivor := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/native/pull" {
			handler.ServeHTTP(w, r)
			return
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, r)
		if response.Code == http.StatusOK {
			var receipt store.NativeReceipt
			if err := json.Unmarshal(response.Body.Bytes(), &receipt); err != nil {
				t.Error(err)
			}
			pulls.Add(1)
			copied.Add(int64(receipt.CopiedCount))
			if receipt.CopiedCount == 0 {
				zeroCopy.Add(1)
				zeroCopyBytes.Add(receipt.Bytes)
			}
		}
		w.WriteHeader(response.Code)
		_, _ = w.Write(response.Body.Bytes())
	}))
	defer survivor.Close()
	path := filepath.Join(unsyncedStateDir(t), "copy")
	for run := range 2 {
		b := newSyncLiveBackend(syncLiveOptions{copyAttempts: 3})
		b.retryTick = time.Nanosecond
		got, err := b.CopyWindow(t.Context(), donor.URL, survivor.URL, names, path, syncRanges{{From: from, Until: until}})
		if err != nil || got.Copied != 1 || !slices.Equal(got.Failed, names[:1]) {
			t.Fatalf("run %d: copy result %+v, %v", run, got, err)
		}
		t.Logf("run %d: pulls=%d zero-copy pulls=%d zero-copy bytes=%d copied=%d residual=%d", run, pulls.Load(), zeroCopy.Load(), zeroCopyBytes.Load(), copied.Load(), len(got.Failed))
		if pulls.Load() != 1 || zeroCopy.Load() != 0 || zeroCopyBytes.Load() != 0 || copied.Load() != 1 {
			t.Fatal("proved conflict was exported again")
		}
	}
	after, err := target.Snapshot(t.Context(), names[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EqualSnapshots(before, after); err != nil {
		t.Fatal(err)
	}
	healthy, err := target.Snapshot(t.Context(), names[1])
	if err != nil {
		t.Fatal(err)
	}
	points := healthy.Archives[0].Points
	if len(points) != 2 || points[0].Timestamp != from+10 || points[1].Timestamp != from+20 ||
		math.Float64bits(points[0].Value) != 1<<63 || math.Float64bits(points[1].Value) != 1 {
		t.Fatal("copied or retained point bits changed", points)
	}
}

func TestSyncWindowArchiveConflictSelection(t *testing.T) {
	t.Parallel()
	names := []string{"alias", "eviction", "changed", "pending", "mismatched", "copied"}
	reason := "window combine conflict: out-of-window archive 2 has ring aliases: " + store.ErrConflict.Error()
	s := &nativeRangeState{
		Done: []byte{0b100000},
		Receipt: store.NativeReceipt{Skipped: []store.NativeSkip{
			{Ordinal: 0, Name: "alias", Reason: reason},
			{Ordinal: 2, Name: "changed", Reason: "window combine conflict: " + store.ErrConflict.Error()},
			{Ordinal: 3, Name: "pending", Reason: "version changed"},
			{Ordinal: 4, Name: "different", Reason: reason},
		}},
		Combines: []nativeDeferredAttempt{{
			Selection: []byte{0b011110},
			Receipt: &store.NativeReceipt{Skipped: []store.NativeSkip{{
				Ordinal: 1, Name: "eviction",
				Reason: "window combine conflict: window would evict newer out-of-window archive 0 point 1234: " + store.ErrConflict.Error(),
			}}},
		}},
	}
	if got := s.windowDeferredSelection(names); !slices.Equal(got, []byte{0b011100}) {
		t.Fatalf("new selection = %08b, want pending and unproved deferrals", got)
	}
	s.Combines = append(s.Combines, nativeDeferredAttempt{Selection: []byte{0b011110}})
	if got := s.windowDeferredSelection(names); !slices.Equal(got, []byte{0b011110}) {
		t.Fatalf("saved selection changed: %08b", got)
	}
}
