package downsize

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// The cache governor halves an 8 MiB/s copy ceiling at 75% fill and blocks admission at 95% fill.
func TestPerfCacheGovernorThresholds(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		command, err := parseSyncCommand(syncCLIArgs(t))
		if err != nil {
			t.Fatal(err)
		}
		var fill atomic.Int64
		fill.Store(74)
		client := &http.Client{Transport: syncInfoRoundTrip(func(*http.Request) (*http.Response, error) {
			body := fmt.Sprintf(`{"cache":{"size":%d,"limit":100}}`, fill.Load())
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body))}, nil
		})}
		limiter := &syncRateLimit{bytesPerSecond: 8 << 20}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			limiter.govern(ctx, client, map[string]string{"target": "http://target"}, command.cacheGuard, time.Second)
		}()
		defer func() {
			cancel()
			<-done
		}()
		synctest.Wait()
		check := func(want int64, pause bool) {
			t.Helper()
			time.Sleep(time.Second)
			synctest.Wait()
			limiter.mu.Lock()
			defer limiter.mu.Unlock()
			if limiter.throttled != want || (limiter.paused != nil) != pause {
				t.Fatalf("fill=%d: reduced rate=%d, paused=%t; want %d, %t", fill.Load(), limiter.throttled, limiter.paused != nil, want, pause)
			}
		}
		check(0, false)
		fill.Store(75)
		check(4<<20, false)
		fill.Store(95)
		check(2<<20, true)
	})
}

// An operation gets one 10-minute verification read budget while the parent can still admit another read.
func TestPerfVerificationReadBudget(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		backend := &syncLiveBackend{}
		read, cancel := backend.readContext(t.Context())
		defer cancel()
		deadline, ok := read.Deadline()
		if !ok || time.Until(deadline) != 10*time.Minute {
			t.Fatalf("verification deadline = %s, want 10m", time.Until(deadline))
		}
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		if !errors.Is(read.Err(), context.DeadlineExceeded) || t.Context().Err() != nil {
			t.Fatalf("read=%v, parent=%v", read.Err(), t.Context().Err())
		}
	})
}

// Four native window range workers start 4 ranges before any range finishes and do not take a fifth.
func TestPerfNativeWindowRangeWorkers(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		starts := make(chan int, 8)
		done := make(chan error, 1)
		go func() {
			done <- runSyncWindowRanges(ctx, 16, 4, 2, func(ctx context.Context, start, end int) error {
				if end-start != 2 {
					t.Errorf("range %d:%d has wrong size", start, end)
				}
				starts <- start
				<-ctx.Done()
				return ctx.Err()
			})
		}()
		synctest.Wait()
		if got := len(starts); got != 4 {
			t.Errorf("started %d ranges, want 4", got)
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	})
}

// A 64 MiB full-history verification budget admits 145 names for 4 stores and 3600 one-second slots.
func TestPerfFullHistoryPointBudget(t *testing.T) {
	t.Parallel()
	if got := fullVerifyBatchNames(1000, 4, 1, 0, 3600, defaultFullVerifyBudget); got != 145 {
		t.Fatalf("point batch = %d, want 145", got)
	}
	if got := fullVerifyBatchNames(1000, 4, 1, 0, 3600, 1); got != 1 {
		t.Fatalf("minimum point batch = %d, want 1", got)
	}
}

// A sync CLI shares its 8-stream budget across phases, while the verifier honors an internal 3-stream override.
func TestPerfSeparateVerificationStreams(t *testing.T) {
	t.Parallel()
	if _, err := parseSyncCommand(syncCLIArgs(t, "--streams", "8", "--verify-streams", "3")); err == nil {
		t.Fatal("CLI accepted a separate verification budget")
	}
	command, err := parseSyncCommand(syncCLIArgs(t, "--streams", "8"))
	if err != nil || command.sync.verifyConcurrency() != 8 {
		t.Fatalf("CLI shared verification budget=%d, err=%v; want 8 streams", command.sync.verifyConcurrency(), err)
	}
	options := syncOptions{streams: 8, verifyStreams: 3}
	if got := options.verifyConcurrency(); got != 3 {
		t.Fatalf("verify streams = %d, want 3", got)
	}
	options.verifyStreams = 0
	if got := options.verifyConcurrency(); got != 8 {
		t.Fatalf("shared default streams = %d, want 8", got)
	}
}

// A sync copy with no transfer overrides has a 30-minute stall timeout and a 16 MiB batch budget.
func TestPerfSyncCopyStallBudget(t *testing.T) {
	t.Parallel()
	backend := &syncLiveBackend{}
	options := backend.copyOptions("donor", "target", "names", "journal", 0)
	if options.stallTimeout != 30*time.Minute || options.maxBytes != 16<<20 {
		t.Fatalf("stall timeout=%v, bytes=%d", options.stallTimeout, options.maxBytes)
	}
}

// Downsize guards hold at 98% of either the disk-write or directional NIC capacity.
func TestPerfDownsizeDeviceHeadroom(t *testing.T) {
	t.Parallel()
	baseline := hostSample{Time: float64(time.Now().Unix()), StoragePhase: "shared", PhysicalCores: 8, MemoryBytes: 1 << 30, AvailableBytes: 1 << 30, DiskBytes: 1 << 40, DiskFreeBytes: 1 << 40, NICCapacityBytes: 100, DiskWriteCapacity: 100}
	for _, pressure := range []struct {
		apply func(*hostSample, float64)
		want  string
	}{
		{func(sample *hostSample, used float64) { sample.DiskWriteBytes = used }, "disk write bandwidth"},
		{func(sample *hostSample, used float64) { sample.NICIngressBytes = used }, "NIC ingress"},
		{func(sample *hostSample, used float64) { sample.NICEgressBytes = used }, "NIC egress"},
	} {
		sample := baseline
		pressure.apply(&sample, 97)
		if hard, soft := guard(sample, storageSample{}, nil, nil, 0); hard != "" || soft != "" {
			t.Fatalf("97%% %s: hard=%q, soft=%q", pressure.want, hard, soft)
		}
		pressure.apply(&sample, 98)
		if hard, soft := guard(sample, storageSample{}, nil, nil, 0); hard != "" || soft != pressure.want {
			t.Fatalf("98%% %s: hard=%q, soft=%q", pressure.want, hard, soft)
		}
	}
}
