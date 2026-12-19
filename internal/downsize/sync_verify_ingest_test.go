package downsize

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestVerifyIngestGuardThresholds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := &verifyIngestGuard{streams: 8, limit: 8, high: 16, low: 4}
		for i, sample := range []struct {
			queue float64
			err   error
			want  int
			held  float64
		}{
			{15, nil, 8, 0},
			{16, nil, 1, 0},
			{17, nil, 1, 1},
			{5, nil, 1, 2},
			{4, nil, 3, 3},
			{5, nil, 3, 4},
			{16, nil, 1, 5},
			{4, nil, 3, 6},
			{3, nil, 5, 7},
			{0, nil, 7, 8},
			{0, nil, 8, 9},
			{16, nil, 1, 9},
			{0, errors.New("metrics unavailable"), 8, 10},
			{5, nil, 8, 10},
		} {
			g.update(sample.queue, sample.err)
			if got := g.heldSeconds(); g.limit != sample.want || got != sample.held {
				t.Fatalf("sample %d: limit=%d held=%g, want %d/%g", i, g.limit, got, sample.want, sample.held)
			}
			time.Sleep(time.Second) // virtual clock
		}
	})
}

func TestVerifyIngestGuardCancellation(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		g := &verifyIngestGuard{streams: 4, limit: 1}
		if err := g.acquire(t.Context()); err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- dispatchVerifyBatch(ctx, g, make(chan string), "held") }()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		g.release()

		ctx, cancel = context.WithCancel(t.Context())
		go func() { done <- dispatchVerifyBatch(ctx, g, make(chan string), "admitted") }()
		synctest.Wait()
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
		if g.active != 0 {
			t.Fatalf("permit leaked: %d active", g.active)
		}
	})
}

func TestVerifyIngestGuardMetrics(t *testing.T) {
	t.Parallel()
	const success = "# TYPE receiver_tcp_sample_success gauge\nreceiver_tcp_sample_success{ring=\"test\"} 1\n"
	const queues = "# TYPE receiver_tcp_receive_queue_bytes gauge\n"
	for _, tt := range []struct {
		name string
		body string
		want float64
		fail bool
	}{
		{"tcp and pickle", success + queues +
			"receiver_tcp_receive_queue_bytes{receiver=\"tcp\",ring=\"test\"} 100\n" +
			"receiver_tcp_receive_queue_bytes{receiver=\"http\",ring=\"test\"} 1000\n" +
			"receiver_tcp_receive_queue_bytes{receiver=\"pickle\",ring=\"test\"} 25\n", 125, false},
		{"zero queue", success + queues + "receiver_tcp_receive_queue_bytes{receiver=\"tcp\"} 0\n", 0, false},
		{"missing socket sample", queues + "receiver_tcp_receive_queue_bytes{receiver=\"tcp\"} 100\n", 0, true},
		{"failed socket sample", strings.Replace(success, "} 1", "} 0", 1) + queues + "receiver_tcp_receive_queue_bytes{receiver=\"tcp\"} 100\n", 0, true},
		{"missing TCP receiver", success + queues + "receiver_tcp_receive_queue_bytes{receiver=\"http\"} 100\n", 0, true},
		{"bad sample", success + queues + "receiver_tcp_receive_queue_bytes{receiver=\"tcp\"} NaN\n", 0, true},
		{"duplicate receiver", success + queues + "receiver_tcp_receive_queue_bytes{receiver=\"tcp\",ring=\"a\"} 1\n" +
			"receiver_tcp_receive_queue_bytes{receiver=\"tcp\",ring=\"b\"} 2\n", 0, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			g := newVerifyIngestGuard("http://[::1]:4242", 7007, verifyIngestOptions{})
			client := &http.Client{Transport: syncInfoRoundTrip(func(req *http.Request) (*http.Response, error) {
				names := req.URL.Query()["name[]"]
				if req.URL.Host != "[::1]:7007" || req.URL.Path != "/metrics" || strings.Join(names, ",") != tcpReceiveQueueMetric+","+tcpSampleOKMetric {
					t.Fatalf("unexpected metrics request: %s", req.URL)
				}
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(tt.body))}, nil
			})}
			got, err := g.read(t.Context(), client)
			if (err != nil) != tt.fail || got != tt.want {
				t.Fatalf("queue = %v, %v; want %g, error=%v", got, err, tt.want, tt.fail)
			}
		})
	}
}

func TestVerifyIngestGuardResume(t *testing.T) {
	t.Parallel()
	c, err := parseSyncCommand(syncCLIArgs(t))
	if err != nil {
		t.Fatal(err)
	}
	if c.verifyIngest != (verifyIngestOptions{false, verifyIngestHighBytes, verifyIngestLowBytes}) {
		t.Fatalf("default guard: %+v", c.verifyIngest)
	}
	if err := c.saveConfig(); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.config.Flags["verify-ingest-guard"]; ok {
		t.Fatal("default guard flag saved")
	}
	resume := []string{"--resume", c.sync.state}
	c, err = parseSyncCommand(append(append([]string(nil), resume...), "--verify-ingest-guard", "--verify-ingest-high-bytes=32", "--verify-ingest-low-bytes=8"))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.saveConfig(); err != nil {
		t.Fatal(err)
	}
	c, err = parseSyncCommand(resume)
	if err != nil || c.verifyIngest != (verifyIngestOptions{true, 32, 8}) {
		t.Fatalf("saved guard: %+v, %v", c.verifyIngest, err)
	}
	c, err = parseSyncCommand(append(append([]string(nil), resume...), "--verify-ingest-guard=false", "--verify-ingest-low-bytes=0"))
	if err != nil || c.verifyIngest != (verifyIngestOptions{false, 32, 0}) {
		t.Fatalf("overridden guard: %+v, %v", c.verifyIngest, err)
	}
	for _, invalid := range []string{"--verify-ingest-high-bytes=8", "--verify-ingest-low-bytes=-1"} {
		if _, err := parseSyncCommand(append(append([]string(nil), resume...), invalid)); err == nil {
			t.Fatalf("accepted %s", invalid)
		}
	}
}

type ingestGuardSync struct {
	*fakeSync
	started chan string
	release chan struct{}
}

func (b *ingestGuardSync) Digest(ctx context.Context, store string, names []string, from, until int64) (map[string][]syncDigest, error) {
	if store == syncT {
		b.started <- names[0]
		select {
		case <-b.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return b.fakeSync.Digest(ctx, store, names, from, until)
}

func TestVerifyIngestGuardSync(t *testing.T) {
	t.Parallel()
	state := unsyncedStateDir(t)
	synctest.Test(t, func(t *testing.T) {
		b := &ingestGuardSync{fakeSync: newFakeSync(), started: make(chan string, 8), release: make(chan struct{}, 4)}
		schema := []syncArchive{{Step: 60, Points: 32}}
		for i := range 8 {
			name := fmt.Sprintf("series.%d", i)
			b.put(syncD1, name, schema)
			b.put(syncT, name, schema)
		}
		var queue atomic.Int64
		g := &verifyIngestGuard{target: syncT, high: 16, low: 4, read: func(context.Context, *http.Client) (float64, error) {
			return float64(queue.Load()), nil
		}}
		o := syncOptions{to: syncT, from: []string{syncD1}, state: state, streams: 4, batch: 1, noCopy: true, includeShort: true, verifyIngest: g,
			now:     func() time.Time { return time.Unix(syncTestNow, 0) },
			windows: syncRanges{{"observed", syncTestNow - 600, syncTestNow - 60}},
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		done := make(chan error, 1)
		go func() { done <- runSync(ctx, o, b) }()
		started := func(want int) {
			t.Helper()
			synctest.Wait()
			if got := len(b.started); got != want {
				t.Fatalf("new target batches = %d, want %d", got, want)
			}
			for range want {
				<-b.started
			}
		}

		started(4)
		queue.Store(16)
		time.Sleep(verifyIngestPoll)
		synctest.Wait()
		for range 3 {
			b.release <- struct{}{}
		}
		started(0) // Existing work drains before the next batch is admitted.
		b.release <- struct{}{}
		started(1)
		b.release <- struct{}{}
		started(1) // The floor continues scheduling batches under pressure.

		queue.Store(4)
		time.Sleep(verifyIngestPoll)
		started(1) // One additional slot opens while the floor batch still runs.
		close(b.release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		var p progressSnapshot
		body, err := os.ReadFile(filepath.Join(state, "progress.json"))
		if err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(body, &p); err != nil {
			t.Fatal(err)
		}
		if p.Done != 8 || p.VerifyIngestHeldSeconds != verifyIngestPoll.Seconds() {
			t.Fatalf("progress: done=%d held=%g", p.Done, p.VerifyIngestHeldSeconds)
		}
	})
}
