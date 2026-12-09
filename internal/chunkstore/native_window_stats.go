package chunkstore

import (
	"strings"
	"sync/atomic"
	"time"
)

const (
	NativeWindowFallbackCompressed = "compressed"
	NativeWindowFallbackIndex      = "stale_or_missing_index"
	NativeWindowFallbackOwnership  = "mixed_ownership"
	NativeWindowFallbackCells      = "unsupported_cells"
	windowStockChunk               = "chunk_archive"
	windowStockCodec               = "unsupported_codec"
	windowStockPolicy              = "policy_or_layout"
)

var nativeWindowFallbackReasons = [...]string{
	NativeWindowFallbackCompressed, NativeWindowFallbackIndex, NativeWindowFallbackOwnership,
	NativeWindowFallbackCells, windowStockChunk, windowStockCodec, windowStockPolicy,
}

type nativeWindowCounters struct {
	ranges, names, copies, complete, deferred, retries, expiredOnly, protected atomic.Uint64
	stock                                                                      [len(nativeWindowFallbackReasons)]atomic.Uint64
	planNanos, commitNanos, commitBytes, stripeNanos, reservationNanos         atomic.Uint64
	shadowNames, shadowRanges, shadowDifferences, shadowErrors                 atomic.Uint64
	shadowStockNames, shadowBatchBytes                                         atomic.Uint64
}

// NativeWindowStats counts fresh executions. Receipt replays do not contribute
// to the range or name counters.
type NativeWindowStats struct {
	Ranges, Names, Copies, Complete, Resolved, Deferred, Retries, ExpiredOnly, Protected uint64
	StockNames                                                                           uint64
	StockReasons                                                                         map[string]uint64
	PlanSeconds, CommitSeconds, StripeSeconds, ReservationSeconds                        float64
	CommitBytes                                                                          uint64
	ShadowNames, ShadowRanges, ShadowDifferences, ShadowErrors                           uint64
	ShadowStockNames, ShadowBatchBytes                                                   uint64
}

func (s *Store) NativeWindowStats() NativeWindowStats {
	c := &s.nativeWindowStats
	copies, complete := c.copies.Load(), c.complete.Load()
	stock := make(map[string]uint64, len(nativeWindowFallbackReasons))
	var stockNames uint64
	for i, reason := range nativeWindowFallbackReasons {
		count := c.stock[i].Load()
		stock[reason] = count
		stockNames += count
	}
	seconds := func(n uint64) float64 { return float64(n) / float64(time.Second) }
	return NativeWindowStats{
		Ranges: c.ranges.Load(), Names: c.names.Load(), Copies: copies, Complete: complete,
		Resolved: copies + complete, Deferred: c.deferred.Load(), Retries: c.retries.Load(),
		ExpiredOnly: c.expiredOnly.Load(), Protected: c.protected.Load(), StockNames: stockNames, StockReasons: stock,
		PlanSeconds: seconds(c.planNanos.Load()), CommitSeconds: seconds(c.commitNanos.Load()),
		StripeSeconds: seconds(c.stripeNanos.Load()), ReservationSeconds: seconds(c.reservationNanos.Load()), CommitBytes: c.commitBytes.Load(),
		ShadowNames: c.shadowNames.Load(), ShadowRanges: c.shadowRanges.Load(), ShadowDifferences: c.shadowDifferences.Load(), ShadowErrors: c.shadowErrors.Load(),
		ShadowStockNames: c.shadowStockNames.Load(), ShadowBatchBytes: c.shadowBatchBytes.Load(),
	}
}

func (s *Store) recordNativeWindowPlan(names []nativeWindowName) {
	c := &s.nativeWindowStats
	var copies, complete, expiredOnly, protected uint64
	var stock [len(nativeWindowFallbackReasons)]uint64
	for _, name := range names {
		p := name.piece
		if p.Deferred && p.Skipped != nil && strings.Contains(p.Skipped.Reason, "would evict newer out-of-window") {
			protected++
		}
		if p.Fallback != "" {
			for i, reason := range nativeWindowFallbackReasons {
				if p.Fallback == reason {
					stock[i]++
					break
				}
			}
			continue
		}
		if p.Deferred || !name.hasDonorCells {
			continue
		}
		switch {
		case !p.InPlace || p.Class.WindowCopiedPoints != 0:
			copies++
		case p.Class.WindowExpiredPoints == 0:
			complete++
		default:
			expiredOnly++
		}
		s.nativeCounters.combineStaleEvictedPoints.Add(uint64(p.Class.StaleEvictedPoints))
	}
	c.ranges.Add(1)
	c.names.Add(uint64(len(names)))
	c.copies.Add(copies)
	c.complete.Add(complete)
	c.expiredOnly.Add(expiredOnly)
	c.protected.Add(protected)
	for i, count := range stock {
		c.stock[i].Add(count)
	}
}

func (s *Store) recordNativeWindowShadow(names []nativeWindowName, bytes int) {
	c := &s.nativeWindowStats
	var stock uint64
	for _, name := range names {
		if name.piece.Fallback != "" {
			stock++
		}
	}
	c.shadowRanges.Add(1)
	c.shadowNames.Add(uint64(len(names)))
	c.shadowStockNames.Add(stock)
	c.shadowBatchBytes.Add(uint64(bytes))
}
