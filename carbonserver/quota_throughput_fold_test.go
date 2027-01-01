package carbonserver

import (
	"math"
	"sync/atomic"
	"testing"
	"time"
)

func TestThroughputFoldBounds(t *testing.T) {
	t.Parallel()
	for _, tt := range []struct{ quota, want int64 }{
		{0, 0}, {-1, 0}, {math.MaxInt64, 0},
		{1, 1}, {200_000, 1}, // small quotas keep exact enforcement
		{159_000_000, throughputFoldMax},
		{50_000_000, 50_000_000 / (throughputFoldShare * throughputStripes)},
	} {
		got := throughputFold(tt.quota)
		if got != tt.want {
			t.Errorf("throughputFold(%d) = %d, want %d", tt.quota, got, tt.want)
		}
		if tt.want > 0 && got*throughputStripes > max(throughputStripes, tt.quota/throughputFoldShare) {
			t.Errorf("quota %d: up to %d unfolded points exceed 1%%", tt.quota, got*throughputStripes)
		}
	}
}

// For a 159-million-point quota, single-point traffic to one stripe updates shared usage at most once per 256 points on average, and unfolded usage across all stripes stays within 1% of the quota.
func TestPerfLimitedThroughputFoldsInBatches(t *testing.T) {
	t.Parallel()
	const quota, sample = 159_000_000, 8192
	q := newThroughputUsagePerNamespace(0, &Quota{Throughput: quota}, &QuotaUsage{})
	r := q.dpRecorder()
	var previous, firstFold int64
	folds := 0
	for count := int64(1); count <= sample; count++ {
		q.increase(1, 3)
		if shared := atomic.LoadInt64(&r.dataPoints); shared != previous {
			if firstFold == 0 {
				firstFold = count
			}
			folds++
			previous = shared
		}
	}
	if folds == 0 || folds > sample/256 {
		t.Fatalf("%d single-point admissions changed shared usage %d times, want 1–%d", sample, folds, sample/256)
	}
	if got := r.total(); got != sample {
		t.Fatalf("accounted %d points, want %d", got, sample)
	}

	q = newThroughputUsagePerNamespace(0, &Quota{Throughput: quota}, &QuotaUsage{})
	r = q.dpRecorder()
	for stripe := range r.stripes {
		q.increase(firstFold-1, uint64(stripe))
	}
	if lag := r.total() - atomic.LoadInt64(&r.dataPoints); lag > quota/100 {
		t.Fatalf("shared usage misses %d points, want at most %d (1%% of quota)", lag, quota/100)
	}
	q.increase(quota, 0)
	if atomic.LoadInt64(&r.dataPoints) < quota || q.withinQuota(1, time.Hour) {
		t.Fatal("quota not enforced once folded usage reached it")
	}
}

func TestSmallThroughputQuotaStaysExact(t *testing.T) {
	t.Parallel()
	q := newThroughputUsagePerNamespace(0, &Quota{Throughput: 3}, &QuotaUsage{})
	for i := range 3 {
		if !q.withinQuota(1, time.Hour) {
			t.Fatalf("point %d rejected below the quota", i)
		}
		q.increase(1, uint64(i))
	}
	if q.withinQuota(1, time.Hour) {
		t.Fatal("small quota not enforced exactly")
	}
}

// BenchmarkLimitedThroughputAccounting is the per-point accounting of one
// limited namespace shared by every ingesting CPU, as for a level-1 quota.
func BenchmarkLimitedThroughputAccounting(b *testing.B) {
	q := newThroughputUsagePerNamespace(0, &Quota{Throughput: math.MaxInt64 - 1}, &QuotaUsage{})
	var next atomic.Uint64
	b.RunParallel(func(pb *testing.PB) {
		stripe := next.Add(1) * 7
		for pb.Next() {
			if q.withinQuota(1, time.Minute) {
				q.increase(1, stripe)
			}
		}
	})
}

func BenchmarkQuotaCounterIncrease(b *testing.B) {
	for _, tt := range []struct {
		name  string
		quota int64
	}{{"small", 3}, {"folded", 159000000}, {"unlimited", math.MaxInt64}} {
		b.Run(tt.name, func(b *testing.B) {
			q := newThroughputUsagePerNamespace(0, &Quota{Throughput: tt.quota}, &QuotaUsage{})
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				q.increase(1, uint64(i))
			}
		})
	}
}
