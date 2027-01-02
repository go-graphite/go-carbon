package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/s3store"
)

// No valid compressed representation is required to exercise the range
// transport. The reader-level differential below uses genuine sealed frames.
func s3RangeFixture(t *testing.T, slots int, serve func(http.ResponseWriter, *http.Request, string, []byte) bool) (s3FrameObject, []byte) {
	t.Helper()
	const frameBytes = 32 << 10
	var raw []byte
	var frames []s3FrameRange
	for id := range 80 {
		frame := bytes.Repeat([]byte{byte(id)}, frameBytes)
		offset := int64(len(raw))
		raw = append(raw, frame...)
		frames = append(frames, s3FrameRange{offset: offset, end: int64(len(raw)), digest: sha256.Sum256(frame)})
	}
	f := s3Fixture{objects: map[string][]byte{"first": raw, "second": raw}}
	cfg := f.endpoint(t, serve)
	client, err := s3store.NewClient(cfg.Client)
	if err != nil {
		t.Fatal(err)
	}
	s := &s3ReadSource{client: client, bucket: cfg.Bucket, slots: make(chan struct{}, slots), timeout: 2 * time.Second}
	return s3FrameObject{
		source: s, key: "first", size: int64(len(raw)),
		frame: func(id uint64) s3FrameRange { return frames[id] },
	}, raw
}

// spec: The Prometheus sealed-frame reader fetches frames 0, 1, 4 and 9 through 43 in 3 S3 range GETs.
func TestPerfS3ReadCoalescedRanges(t *testing.T) {
	var mu sync.Mutex
	counts := make(map[string]int)
	obj, raw := s3RangeFixture(t, 4, func(w http.ResponseWriter, req *http.Request, key string, b []byte) bool {
		mu.Lock()
		counts[req.Header.Get("Range")]++
		mu.Unlock()
		return false
	})
	ids := []uint64{0, 1, 4, 9}
	for id := uint64(10); id <= 43; id++ {
		ids = append(ids, id)
	}
	results := obj.readFrames(t.Context(), make(chan struct{}, 2), ids)
	for i, id := range ids {
		f := obj.frame(id)
		if receipt := results[i]; receipt.err != nil || !bytes.Equal(receipt.data, raw[f.offset:f.end]) {
			t.Fatalf("frame %d: %v", id, receipt.err)
		}
	}
	// The hole before frame 4 is exactly within the gap bound. Frame 9
	// starts a new range, and it can only group through frame 40.
	want := make(map[string]int)
	for _, span := range [][2]uint64{{0, 4}, {9, 40}, {41, 43}} {
		want[fmt.Sprintf("bytes=%d-%d", obj.frame(span[0]).offset, obj.frame(span[1]).end-1)]++
	}
	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(counts, want) {
		t.Fatalf("GET ranges %v, want %v", counts, want)
	}
}

func TestS3ReadParallelLimit(t *testing.T) {
	var mu sync.Mutex
	active := map[string]int{}
	peaks := map[string]int{}
	var totalPeak int
	admitted := make(chan string, 16)
	release := make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	obj, _ := s3RangeFixture(t, 3, func(w http.ResponseWriter, req *http.Request, key string, b []byte) bool {
		mu.Lock()
		active[key]++
		peaks[key] = max(peaks[key], active[key])
		totalPeak = max(totalPeak, active["first"]+active["second"])
		mu.Unlock()
		admitted <- key
		select {
		case <-release:
		case <-req.Context().Done():
		}
		mu.Lock()
		active[key]--
		mu.Unlock()
		return false
	})
	defer unblock()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	finished := make(chan []s3FrameResult, 2)
	ids := []uint64{0, 8, 16, 24}
	launch := func(o s3FrameObject) {
		go func() { finished <- o.readFrames(ctx, make(chan struct{}, 2), ids) }()
	}
	wait := func() string {
		t.Helper()
		select {
		case key := <-admitted:
			return key
		case <-ctx.Done():
			t.Fatal("parallel GET failed to enter endpoint:", ctx.Err())
			return ""
		}
	}
	launch(obj)
	if wait() != "first" || wait() != "first" {
		t.Fatal("first query failed to use both of its read slots")
	}
	obj.key = "second"
	launch(obj)
	if wait() != "second" || len(obj.source.slots) != 3 {
		t.Fatal("requests did not share the process read budget")
	}
	unblock()
	for range 2 {
		for _, result := range <-finished {
			if result.err != nil {
				t.Fatal(result.err)
			}
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if totalPeak != 3 || peaks["first"] != 2 || peaks["second"] > 2 || len(obj.source.slots) != 0 {
		t.Fatalf("total peak %d, query peaks %v, slots held %d", totalPeak, peaks, len(obj.source.slots))
	}
}

func TestS3ReadRangeCancellationReleasesSlots(t *testing.T) {
	var hold atomic.Bool
	hold.Store(true)
	started := make(chan struct{}, 2)
	obj, _ := s3RangeFixture(t, 2, func(w http.ResponseWriter, req *http.Request, key string, b []byte) bool {
		if !hold.Load() {
			return false
		}
		value := req.Header.Get("Range")
		var first, last int64
		if _, err := fmt.Sscanf(value, "bytes=%d-%d", &first, &last); err != nil {
			t.Error(err)
			return false
		}
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", first, last, len(b)))
		w.Header().Set("Content-Length", fmt.Sprint(last-first+1))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(b[first : first+1])
		w.(http.Flusher).Flush()
		started <- struct{}{}
		<-req.Context().Done()
		return true
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	budget := make(chan struct{}, 2)
	result := make(chan []s3FrameResult, 1)
	go func() { result <- obj.readFrames(ctx, budget, []uint64{0, 8}) }()
	for range 2 {
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("GET did not send response headers")
		}
	}
	cancel()
	select {
	case results := <-result:
		for _, slot := range results {
			if !errors.Is(slot.err, context.Canceled) {
				t.Fatalf("expected canceled range, got %v", slot.err)
			}
		}
	case <-time.After(time.Second):
		t.Fatal("canceled range did not return")
	}
	if len(budget) != 0 || len(obj.source.slots) != 0 {
		t.Fatal("canceled requests retained a read slot")
	}
	hold.Store(false)
	for _, got := range obj.readFrames(t.Context(), budget, []uint64{0, 8}) {
		if got.err != nil || len(got.data) == 0 {
			t.Fatalf("retry failed: %v", got.err)
		}
	}
}

func TestS3ReadCoalescedDigestMismatch(t *testing.T) {
	obj, _ := s3RangeFixture(t, 2, func(w http.ResponseWriter, r *http.Request, key string, b []byte) bool {
		corrupt := bytes.Clone(b)
		corrupt[32<<10] ^= 0x80 // An intervening frame is still authenticated.
		http.ServeContent(w, r, key, time.Time{}, bytes.NewReader(corrupt))
		return true
	})
	for _, got := range obj.readFrames(t.Context(), make(chan struct{}, 2), []uint64{0, 2}) {
		if !errors.Is(got.err, ErrS3Corrupt) || got.data != nil {
			t.Fatalf("coalesced response exposed corrupt bytes: %v", got.err)
		}
	}
}

func TestS3ReadSerialParallelParity(t *testing.T) {
	t.Parallel()
	fixture := publishS3Fixture(t, testS3Shard, frameSpanningInventory(t, 3))
	var ranges atomic.Int64
	cfg := fixture.endpoint(t, func(w http.ResponseWriter, r *http.Request, key string, b []byte) bool {
		if r.Header.Get("Range") != "" {
			ranges.Add(1)
		}
		return false
	})
	opts := ReaderOptions{BlocksCacheBytes: 64 << 10, PostingsCacheBytes: 64 << 10, SelectWorkers: 4}
	open := func(workers int) *Reader {
		t.Helper()
		cfg.QueryReadWorkers = workers
		reader, err := OpenS3Reader(t.Context(), cfg, opts)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = reader.Close() })
		return reader
	}
	var readers []*Reader
	for _, workers := range []int{0, 1, 4} {
		readers = append(readers, open(workers))
	}
	requests := []prom.SelectRequest{
		{Tenant: testTenant, Start: 11, End: 5888, Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "beta", Type: "="}}},
		{Tenant: testTenant, Start: 123, End: 456, Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "alpha|gamma", Type: "=~"}}},
		{Tenant: testTenant, Start: 0, End: 5999, LabelsOnly: true},
	}
	for i, req := range requests {
		var want []byte
		var serialGets int64
		for j, reader := range readers {
			before := ranges.Load()
			rows, err := reader.Select(t.Context(), req)
			if err != nil {
				t.Fatalf("request %d reader %d: %v", i, j, err)
			}
			got, err := json.Marshal(rawTestRows(rows))
			if err != nil {
				t.Fatal(err)
			}
			gets := ranges.Load() - before
			if j == 0 {
				want, serialGets = got, gets
			} else if !bytes.Equal(want, got) {
				t.Fatalf("request %d reader %d: serialized rows differ", i, j)
			}
			if i == 0 && j == 2 && gets >= serialGets {
				t.Fatalf("coalescing fetched %d ranges, serial fetched %d", gets, serialGets)
			}
		}
	}
}
