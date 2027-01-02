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

// spec: The cache governor halves an 8 MiB/s copy ceiling at 75% fill and blocks admission at 95% fill.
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

// spec: A stalled verification read stops within 10 minutes without canceling its parent or consuming the next read's budget.
func TestPerfVerificationReadBudget(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		backend := &syncLiveBackend{}
		read, cancel := backend.readContext(t.Context())
		defer cancel()
		stalled := make(chan error, 1)
		go func() {
			<-read.Done()
			stalled <- read.Err()
		}()
		synctest.Wait()
		if read.Err() != nil {
			t.Fatalf("new read already expired: %v", read.Err())
		}
		time.Sleep(10 * time.Minute)
		synctest.Wait()
		select {
		case err := <-stalled:
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatal(err)
			}
		default:
			t.Fatal("stalled verification read still active after 10 minutes")
		}
		next, stop := backend.readContext(t.Context())
		defer stop()
		if next.Err() != nil || t.Context().Err() != nil {
			t.Fatalf("next read=%v, parent=%v", next.Err(), t.Context().Err())
		}
	})
}

// spec: Four native window range workers start 4 ranges before any range finishes and do not take a fifth.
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

// spec: Default full-history verification budgets at most 64 MiB for each multi-name point batch, including all stores and temporary point copies.
func TestPerfFullHistoryPointBudget(t *testing.T) {
	t.Parallel()
	for _, fixture := range []struct {
		stores       int
		step, window int64
	}{{4, 1, 3600}, {2, 15, 86_400}, {8, 60, 30 * 86_400}} {
		names := fullVerifyBatchNames(1000, fixture.stores, fixture.step, 0, fixture.window, defaultFullVerifyBudget)
		pointsPerName := (fixture.window/fixture.step + 2) * int64(fixture.stores)
		bytes := int64(names) * pointsPerName * 8 * 4
		if names < 2 || bytes > 64<<20 {
			t.Errorf("%+v: %d names require %d bytes; need a multi-name batch within 64 MiB", fixture, names, bytes)
		}
	}
	if got := fullVerifyBatchNames(1000, 4, 1, 0, 3600, 1); got != 1 {
		t.Fatalf("minimum point batch = %d, want 1", got)
	}
}

// spec: A sync CLI shares its 8-stream budget across phases, while the verifier honors an internal 3-stream override.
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

// spec: A default sync copy bounds batched transfer payloads to 16 MiB and aborts retries without progress on healthy peers within 30 minutes plus one backoff interval.
func TestPerfSyncCopyStallBudget(t *testing.T) {
	t.Parallel()
	backend := &syncLiveBackend{}
	options := backend.copyOptions("donor", "target", "names", "journal", 0)
	if options.maxBytes <= 0 || options.maxBytes > 16<<20 {
		t.Errorf("sync copy batch budget %d bytes outside (0, 16 MiB]", options.maxBytes)
	}
	synctest.Test(t, func(t *testing.T) {
		waiter := &hostWaiter{tick: options.tick, maxBackoff: options.maxBackoff, stallTimeout: options.stallTimeout}
		budget := 30*time.Minute + options.maxBackoff
		ctx, cancel := context.WithTimeout(t.Context(), budget+time.Nanosecond)
		defer cancel()
		attempts := 0
		started := time.Now()
		err := waiter.retryTransient(ctx, "copy", nil, func() error {
			attempts++
			return &apiError{Status: 429}
		})
		if elapsed := time.Since(started); attempts < 2 || !errors.Is(err, errCopyStall) || elapsed > budget {
			t.Fatalf("copy did not retry and stop within %s: attempts=%d elapsed=%s error=%v", budget, attempts, elapsed, err)
		}
	})
}

// spec: Downsize guards hold at 98% of either the disk-write or directional NIC capacity.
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
