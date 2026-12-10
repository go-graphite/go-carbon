package downsize

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
)

// A gated native receiver proves overlap without racing wall-clock delays.
func TestSyncWindowRangeTiming(t *testing.T) {
	t.Parallel()
	source := nativeControllerStore(t)
	donor := httptest.NewServer(nativeControllerService(t, source))
	defer donor.Close()
	entered := make(chan chan struct{}, 4)
	var active, peak, pulls atomic.Int64
	var progressedBeforeLastPull atomic.Bool
	dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/v1/native/capabilities" {
			_ = json.NewEncoder(w).Encode(map[string]bool{"NativeTimeWindow": true, "NativeExactCombine": true, "NativeDeferredCombine": true})
			return
		}
		if r.URL.Path != "/v1/native/pull" {
			http.NotFound(w, r)
			return
		}
		pulls.Add(1)
		n := active.Add(1)
		defer active.Add(-1)
		for old := peak.Load(); n > old; old = peak.Load() {
			if peak.CompareAndSwap(old, n) {
				break
			}
		}
		gate := make(chan struct{})
		entered <- gate
		select {
		case <-gate:
		case <-r.Context().Done():
			return
		}
		var req struct{ Range store.NativeRange }
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			t.Error(err)
			return
		}
		id, hash, err := req.Range.Identity()
		if err != nil {
			t.Error(err)
			return
		}
		count := len(req.Range.Names)
		bits := make([]byte, (count+7)/8)
		for i := range count {
			bits[i/8] |= 1 << uint(i%8)
		}
		receipt := store.NativeReceipt{Identity: id, NamesSHA256: hash, Count: count, CopiedCount: count, Copied: bits, Digest: fmt.Sprintf("%064d", 0)}
		_ = json.NewEncoder(w).Encode(receipt)
	}))
	defer dst.Close()
	testCtx, cancel := context.WithCancel(t.Context())
	defer cancel() // release gated handlers before closing either server on failure
	// Two full ranges and a tail let the second range fail after one commit.
	// A rejected two-name range still splits into its two singletons.
	const rangeNames = 2
	names := copyNames("metric.", rangeNames*8)
	for _, streams := range []int{1, 4} {
		b := newSyncLiveBackend(syncLiveOptions{copyStreams: streams, hostWait: time.Nanosecond})
		b.windowRangeNames = rangeNames
		stop := b.beginWindowCopy()
		peak.Store(0)
		pulls.Store(0)
		progressedBeforeLastPull.Store(false)
		started := time.Now()
		ctx := context.WithValue(testCtx, syncWindowProgressKey{}, func(_ string, n int, replayed bool) {
			if n > 0 && !replayed && pulls.Load() < int64(len(names)/rangeNames) {
				progressedBeforeLastPull.Store(true)
			}
		})
		path := unsyncedStateDir(t) + "/copy"
		done := make(chan struct{})
		var res syncCopyResult
		var err error
		go func() {
			defer close(done)
			res, err = b.CopyWindow(ctx, donor.URL, dst.URL, names, path, syncRanges{{From: testMetricNow - 10, Until: testMetricNow}})
		}()
		for i := 0; i < 8; i += streams {
			gates := make([]chan struct{}, streams)
			for j := range gates {
				select {
				case gates[j] = <-entered:
				case <-done:
					t.Fatal("copy stopped before all ranges entered", err)
				case <-time.After(5 * time.Second):
					t.Fatal("ranges did not use available streams")
				}
			}
			for _, gate := range gates {
				close(gate)
			}
		}
		<-done
		stop()
		t.Logf("streams=%d elapsed=%s peak=%d names=%d", streams, time.Since(started), peak.Load(), res.Copied)
		if err != nil {
			t.Fatal(err)
		}
		if streams > 1 && (peak.Load() < 2 || peak.Load() > int64(streams) || !progressedBeforeLastPull.Load()) {
			t.Fatal("ranges failed to overlap/report progress", peak.Load(), progressedBeforeLastPull.Load())
		}
	}
}

func TestSyncWindowProgressRetryDeduplicates(t *testing.T) {
	var p syncProgress
	p.begin("fill", 8)
	ctx := syncWindowProgressContext(context.Background(), p.windowCommitted)
	report := ctx.Value(syncWindowProgressKey{}).(func(string, int, bool))
	var workers sync.WaitGroup
	for range 192 {
		workers.Add(1)
		go func() {
			defer workers.Done()
			report("first:0:4", 4, false)
			report("second:0:4", 4, true)
		}()
	}
	workers.Wait()
	if p.copyActive != 8 || p.copyFresh != 4 {
		t.Fatal("retry progress duplicated", p.copyActive, p.copyFresh)
	}
}

// Resume a serial journal with a parallel driver. Native identities, target
// precedence and all float bits must match a clean serial reference.
func TestSyncWindowParallelDifferentialResume(t *testing.T) {
	t.Parallel()
	// The serial fill completes one window, then commits the first range
	// of the second window before interruption. Leave another full range
	// and a short tail for the parallel driver.
	const rangeNames = 2
	const streams = 3
	statuses := [...]int{0, http.StatusConflict, http.StatusRequestEntityTooLarge}
	ctx := t.Context()
	names := copyNames("metric.", rangeNames*2+1)
	windows := syncRanges{{Name: "early", From: testMetricNow - 20, Until: testMetricNow - 10}, {Name: "late", From: testMetricNow - 10, Until: testMetricNow}}
	state := unsyncedStateDir(t)
	// Each case can export all of its disjoint ranges at once from the shared donor.
	source := nativeControllerStoreWithOptions(t, store.Options{NativeExportConcurrency: streams * len(statuses)})
	oracle := nativeControllerStore(t)
	for _, n := range names {
		addPoints(t, source, n, math.Copysign(0, -1))
	}
	addPoints(t, oracle, names[0], 42)
	donor := httptest.NewServer(nativeControllerService(t, source))
	t.Cleanup(donor.Close)
	ref := httptest.NewServer(nativeControllerService(t, oracle))
	serial := newSyncLiveBackend(syncLiveOptions{copyStreams: 1})
	serial.windowRangeNames = rangeNames
	stop := serial.beginWindowCopy()
	// One clean serial copy supplies reference points for every successful
	// metric in each case.
	res, err := serial.serialCopyWindowOracle(ctx, donor.URL, ref.URL, names, filepath.Join(state, "ref"), windows, rangeNames)
	stop()
	ref.Close()
	if err != nil || res.Copied != len(names) {
		t.Fatal(res, err)
	}

	for _, status := range statuses {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			t.Parallel()
			// Give each stream an import slot and enough digest capacity to
			// check its range independently of the other streams.
			target := nativeControllerStoreWithOptions(t, store.Options{
				NativeImportConcurrency: streams,
				NativeCombineMemory:     streams * store.DefaultNativeCombineMemory,
			})
			addPoints(t, target, names[0], 42)
			handler := localService(t, target)
			var fail atomic.Bool
			fail.Store(true)
			var rejected atomic.Bool
			var mu sync.Mutex
			imported := map[string]int{}
			dst := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/v1/native/pull" {
					raw, _ := io.ReadAll(r.Body)
					r.Body = io.NopCloser(bytes.NewReader(raw))
					var req struct{ Range store.NativeRange }
					_ = json.Unmarshal(raw, &req)
					laterWindow := req.Range.Window != nil && req.Range.Window.From == windows[1].From
					if laterWindow && req.Range.Start >= rangeNames && fail.Load() {
						http.Error(w, "interrupted fill", 503)
						return
					}
					conflict := status == http.StatusConflict && slices.Contains(req.Range.Names, names[rangeNames+1])
					// The serial fill writes singleton receipts before its
					// interruption so parallel resume must reuse them.
					oversize := status == http.StatusRequestEntityTooLarge && req.Range.Start == 0 && len(req.Range.Names) > 1
					if laterWindow && (conflict || oversize) {
						rejected.Store(true)
						http.Error(w, "isolate rejected range", status)
						return
					}
					mu.Lock()
					for _, n := range req.Range.Names {
						imported[n]++
					}
					mu.Unlock()
				}
				handler.ServeHTTP(w, r)
			}))
			defer dst.Close()
			good := names
			if status == http.StatusConflict {
				good = slices.Delete(slices.Clone(names), rangeNames+1, rangeNames+2)
			}
			serial := newSyncLiveBackend(syncLiveOptions{copyStreams: 1})
			serial.windowRangeNames = rangeNames
			journal := filepath.Join(state, fmt.Sprintf("copy-%d", status))
			stop := serial.beginWindowCopy()
			_, err := serial.serialCopyWindowOracle(ctx, donor.URL, dst.URL, names, journal, windows, rangeNames)
			stop()
			if err == nil {
				t.Fatal("interrupted fill succeeded")
			}
			mu.Lock()
			firstImports := imported[names[0]]
			mu.Unlock()
			if firstImports != len(windows) {
				t.Fatal("interrupted fill did not commit the first range of both windows")
			}
			fail.Store(false)
			parallel := newSyncLiveBackend(syncLiveOptions{copyStreams: streams})
			parallel.windowRangeNames = rangeNames
			var fresh, replayed atomic.Int64
			progressCtx := context.WithValue(ctx, syncWindowProgressKey{}, func(_ string, n int, replay bool) {
				if replay {
					replayed.Add(int64(n))
				} else {
					fresh.Add(int64(n))
				}
			})
			for run := range 2 {
				fresh.Store(0)
				replayed.Store(0)
				stop = parallel.beginWindowCopy()
				res, err := parallel.CopyWindow(progressCtx, donor.URL, dst.URL, names, journal, windows)
				stop()
				if err != nil || res.Copied != len(good) {
					t.Fatal(res, err)
				}
				if run == 1 && fresh.Load() != 0 {
					t.Fatal("replayed receipts counted fresh", fresh.Load())
				}
				if fresh.Load()+replayed.Load() != int64(len(names)) && status == http.StatusConflict { // unresolved single-name failures do not advance receipt progress
					t.Fatal("progress differs", fresh.Load(), replayed.Load())
				}
			}
			if status != 0 && !rejected.Load() {
				t.Fatalf("copy did not exercise HTTP %d", status)
			}
			mu.Lock()
			defer mu.Unlock()
			if status == http.StatusConflict && imported[names[rangeNames+1]] != 1 {
				t.Fatal("conflicting metric should have one import from the completed window")
			}
			for _, n := range good {
				if imported[n] != len(windows) {
					t.Fatal("duplicate import", n, imported[n])
				}
				got, err := target.Snapshot(ctx, n)
				if err != nil {
					t.Fatal(err)
				}
				want, err := oracle.Snapshot(ctx, n)
				if err != nil {
					t.Fatal(err)
				}
				if len(got.Archives) != len(want.Archives) {
					t.Fatal("archives differ", n)
				}
				for ai, a := range want.Archives {
					b := got.Archives[ai]
					if len(a.Points) != len(b.Points) {
						t.Fatal("point count differs", n)
					}
					for i, p := range a.Points {
						q := b.Points[i]
						if p.Timestamp != q.Timestamp || math.Float64bits(p.Value) != math.Float64bits(q.Value) {
							t.Fatal("point bits differ", n)
						}
					}
				}
			}
		})
	}
}

func TestSyncWindowRangeBudgetAndCancellation(t *testing.T) {
	t.Parallel()
	const streams = 192
	entered := make(chan struct{}, streams)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- runSyncWindowRanges(ctx, store.NativeMaxRangeNames*streams*2, streams, store.NativeMaxRangeNames, func(ctx context.Context, start, end int) error {
			if end-start > store.NativeMaxRangeNames {
				t.Error("unbounded range")
			}
			entered <- struct{}{}
			<-ctx.Done()
			return ctx.Err()
		})
	}()
	for range streams {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("did not use full stream count")
		}
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("workers did not join")
	}
}
