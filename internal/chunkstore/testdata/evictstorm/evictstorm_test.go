// This file is compiled as a cache package test with a Go source overlay.
// The working tree's vendor directory is never changed. Capacities and value
// lengths are scaled down 2048x; entry counts and shard counts are unscaled.
// This is an adversarial admission workload, not a production trace replay.
// Each row exercises one shard independently, without contention or disk I/O.
// Set timing excludes value allocation; ns/op measures the whole callback.
package cache

import (
	"encoding/binary"
	"fmt"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/internal/base"
)

func TestEvictStorm(t *testing.T) {
	const scale = int64(2048)
	const small = 32
	const large = (230 << 20) / int(scale)
	const baseShards = 356
	const basePrimary = int64(89<<30) / scale
	const reservation = int64(18<<30) / scale
	baseSlots := int((basePrimary-reservation)/baseShards) / small
	for _, arm := range []struct {
		gib     int64
		shards  int
		reserve int64
	}{
		{89, 356, 0}, {89, 356, reservation}, {89, 283, reservation}, {89, 512, reservation}, {89, 1024, reservation},
		{179, 356, reservation}, {179, 512, reservation}, {179, 1024, reservation},
	} {
		c := NewWithShards((arm.gib<<30)/scale, arm.shards)
		release := c.Reserve(int(arm.reserve))
		s := &c.shards[0] // Representative shard; the others remain empty.
		id := c.NewID()
		fn := base.FileNum(1).DiskFileNum()
		narrow := baseSlots * 4 / 5 * baseShards / arm.shards
		var sets, setNS, rejected uint64
		access := func(k uint64, n int) {
			h := s.Get(id, fn, k)
			if h.Get() == nil {
				h.Release()
				v := Alloc(n)
				binary.LittleEndian.PutUint64(v.Buf(), k)
				start := time.Now()
				h = s.Set(id, fn, k, v)
				setNS += uint64(time.Since(start).Nanoseconds())
				sets++
				if int64(n) > s.targetSize() {
					rejected++
				}
			}
			if got := binary.LittleEndian.Uint64(h.Get()); got != k {
				t.Fatalf("cache corruption: %d != %d", got, k)
			}
			h.Release()
		}
		phase := func(name string, n int, f func(int)) {
			bc, be, bs, bn, br := s.debugCold, s.debugEvictions, sets, setNS, rejected
			maxscan := uint64(0)
			start := time.Now()
			for i := 0; i < n; i++ {
				old := s.debugCold
				f(i)
				if d := s.debugCold - old; d > maxscan {
					maxscan = d
				}
			}
			fmt.Printf("primaryGiB=%d shards=%d reserveGiB=%d phase=%s ns/op=%.0f Set-ns/op=%.0f sets=%d scan/op=%.2f scan/ev=%.2f maxscan=%d rejected=%d hot=%d cold=%d ghosts=%d coldTarget=%d effective=%d\n", arm.gib, arm.shards, arm.reserve*scale>>30, name, float64(time.Since(start).Nanoseconds())/float64(n), float64(setNS-bn)/float64(sets-bs), sets-bs, float64(s.debugCold-bc)/float64(n), float64(s.debugCold-bc)/float64(s.debugEvictions-be), maxscan, rejected-br, s.countHot, s.countCold, s.countTest, s.coldTarget, s.targetSize())
		}
		// Initial working set fits in the effective shard budget.
		for i := 0; i < narrow; i++ {
			access(uint64(i), small)
		}
		phase("narrow", 10000, func(i int) { access(uint64(i%narrow), small); access(uint64(1<<50+i%4), large) })
		// Widening/scan expires test entries and trains the old frequent blocks hot.
		for r := 0; r < 100; r++ {
			for i := 0; i < narrow; i++ {
				access(uint64(i), small)
			}
			for i := 0; i < baseSlots/4; i++ {
				access(uint64(100000+r*baseSlots+i), small)
			}
		}
		phase("wide-early", 10000, func(i int) {
			k := uint64(10000000 + i)
			access(k, small)
			access(k, small)
			access(uint64(1<<50+i%4), large)
		})
		phase("wide-late", 10000, func(i int) {
			k := uint64(20000000 + i)
			access(k, small)
			access(k, small)
			access(uint64(1<<50+i%4), large)
		})
		// Narrow the large-block set from four IDs to two while the small-block
		// stream continues changing IDs (as it can while SSTs rewrite). This is
		// deliberately different from a fixed physical working set below.
		phase("narrow-churn", 10000, func(i int) {
			k := uint64(30000000 + i)
			access(k, small)
			access(k, small)
			access(uint64(1<<50+i%2), large)
		})
		// Also distinguish routing/name narrowing from a truly fixed block set.
		phase("narrow-fixed-early", 10000, func(i int) {
			k := uint64(i % narrow)
			access(k, small)
			access(k, small)
			access(uint64(1<<50+i%2), large)
		})
		phase("narrow-fixed-late", 10000, func(i int) {
			k := uint64(i % narrow)
			access(k, small)
			access(k, small)
			access(uint64(1<<50+i%2), large)
		})
		release()
		c.Unref()
	}
}
