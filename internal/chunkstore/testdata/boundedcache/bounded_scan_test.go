// Compiled inside Pebble's cache package through the runner's source overlay.
// This is an uncontended synthetic workload, not a production trace replay.
package cache

import (
	"encoding/binary"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/internal/base"
)

func TestBoundedScan(t *testing.T) {
	testSparseCold(t)
	const slots, small = 4096, 32
	for _, adversarial := range []bool{false, true} {
		c := NewWithShards(slots*small, 1)
		s := &c.shards[0]
		id := c.NewID()
		fn := base.FileNum(1).DiskFileNum()
		var sets, setNS, hits, gets uint64
		access := func(k uint64, size int) {
			gets++
			h := s.Get(id, fn, k)
			if h.Get() == nil {
				h.Release()
				v := Alloc(size)
				for j := 0; j < size; j += 8 {
					binary.LittleEndian.PutUint64(v.Buf()[j:], k)
				}
				start := time.Now()
				h = s.Set(id, fn, k, v)
				setNS += uint64(time.Since(start).Nanoseconds())
				sets++
			} else {
				hits++
			}
			if len(h.Get()) != size {
				t.Fatalf("bad length: %d != %d", len(h.Get()), size)
			}
			for j := 0; j < size; j += 8 {
				if binary.LittleEndian.Uint64(h.Get()[j:]) != k {
					t.Fatal("cache byte mismatch")
				}
			}
			h.Release()
		}
		phase := func(name string, n int, f func(int)) {
			bc, bh, bt, be, bs, bn, hi, ge := s.debugCold, s.debugHot, s.debugTest, s.debugEvictions, sets, setNS, hits, gets
			var maxCold, maxHands uint64
			for i := 0; i < n; i++ {
				oldC, oldH := s.debugCold, s.debugCold+s.debugHot+s.debugTest
				f(i)
				if d := s.debugCold - oldC; d > maxCold {
					maxCold = d
				}
				if d := s.debugCold + s.debugHot + s.debugTest - oldH; d > maxHands {
					maxHands = d
				}
			}
			rate := float64(hits-hi) / float64(gets-ge)
			if (name == "wide" || name == "churn") && rate < 0.66 {
				t.Fatalf("stream hit rate collapsed: %.4f", rate)
			}
			if name == "recovery" && rate < 0.90 {
				t.Fatalf("recovery hit rate collapsed: %.4f", rate)
			}
			if name == "recovery-late" && rate != 1 {
				t.Fatalf("fixed working set did not recover: %.4f", rate)
			}
			fmt.Printf("arm=%s adversarial=%t phase=%s Set-ns/op=%.0f sets=%d cold/op=%.2f hands/op=%.2f cold/ev=%.2f maxCold=%d maxHands=%d hit-rate=%.4f hot=%d cold=%d ghosts=%d coldTarget=%d\n", os.Getenv("CACHE_ARM"), adversarial, name, float64(setNS-bn)/float64(sets-bs), sets-bs, float64(s.debugCold-bc)/float64(n), float64(s.debugCold-bc+s.debugHot-bh+s.debugTest-bt)/float64(n), float64(s.debugCold-bc)/float64(s.debugEvictions-be), maxCold, maxHands, float64(hits-hi)/float64(gets-ge), s.countHot, s.countCold, s.countTest, s.coldTarget)
		}
		const narrow = slots * 4 / 5
		for i := 0; i < narrow; i++ {
			access(uint64(i), small)
		}
		// Repeated narrow hits plus a few fitting, larger metadata-like blocks.
		phase("narrow", 10000, func(i int) {
			k := uint64(i % narrow)
			access(k, small)
			access(uint64(1<<50+i%2), 256)
			// Measure actual Sets rather than only the two initial metadata misses.
			v := Alloc(small)
			for j := 0; j < small; j += 8 {
				binary.LittleEndian.PutUint64(v.Buf()[j:], k)
			}
			start := time.Now()
			h := s.Set(id, fn, k, v)
			setNS += uint64(time.Since(start).Nanoseconds())
			sets++
			for j := 0; j < small; j += 8 {
				if binary.LittleEndian.Uint64(h.Get()[j:]) != k {
					t.Fatal("Set byte mismatch")
				}
			}
			h.Release()
		})
		for r := 0; r < 40; r++ {
			for i := 0; i < narrow; i++ {
				access(uint64(i), small)
			}
			for i := 0; i < slots/4; i++ {
				access(uint64(100000+r*slots+i), small)
			}
		}
		if adversarial {
			// Explicitly seed the pathological but valid state: all but one resident
			// hot, cold target zero. The normal arm above trains policy through Get/Set.
			// No block is larger than the shard and no admission is rejected.
			s.sizeHot, s.sizeCold, s.sizeTest = 0, 0, 0
			s.countHot, s.countCold, s.countTest = 0, 0, 0
			for e := s.handCold; ; {
				if e.peekValue() != nil {
					e.ptype = etHot
					e.referenced.Store(false)
					s.sizeHot += e.size
					s.countHot++
				} else {
					e.ptype = etTest
					s.sizeTest += e.size
					s.countTest++
				}
				e = e.next()
				if e == s.handCold {
					break
				}
			}
			s.coldTarget = 0
			s.checkConsistency()
		}
		phase("wide", 20000, func(i int) {
			k := uint64(10000000 + i)
			access(k, small)
			access(k, small)
			access(uint64(1<<50+i%4), 256)
		})
		phase("churn", 20000, func(i int) {
			k := uint64(20000000 + i)
			access(k, small)
			access(k, small)
			access(uint64(1<<50+i%2), 256)
		})
		phase("recovery", 20000, func(i int) {
			access(uint64(i%narrow), small)
			access(uint64(i%narrow), small)
			access(uint64(1<<50+i%2), 256)
		})
		phase("recovery-late", 20000, func(i int) {
			access(uint64(i%narrow), small)
			access(uint64(i%narrow), small)
			access(uint64(1<<50+i%2), 256)
		})
		c.Unref()
	}
}

// A deterministic scaling gate: the old cold hand visits n entries to find
// the sole cold page. The new hand reclaims one hot page after 512 passes.
func testSparseCold(t *testing.T) {
	for _, n := range []int{1024, 4096, 32768} {
		c := NewWithShards(int64(n*32), 1)
		s := &c.shards[0]
		for i := 0; i < n; i++ {
			v := Alloc(32)
			s.Set(1, base.FileNum(1).DiskFileNum(), uint64(i), v).Release()
		}
		for e := s.handCold; ; {
			e.ptype = etHot
			e.referenced.Store(false)
			e = e.next()
			if e == s.handCold {
				break
			}
		}
		s.handCold.prev().ptype = etCold
		s.sizeHot, s.countHot = int64((n-1)*32), int64(n-1)
		s.sizeCold, s.countCold = 32, 1
		s.coldTarget = 0
		old := s.debugCold
		s.evict()
		visits := s.debugCold - old
		fmt.Printf("arm=%s sparse-entries=%d cold-visits=%d resident-bytes=%d\n", os.Getenv("CACHE_ARM"), n, visits, s.Size())
		if s.Size() != int64((n-1)*32) {
			t.Fatal("wrong resident accounting")
		}
		if os.Getenv("CACHE_ARM") == "after" && visits > 513 {
			t.Fatalf("unbounded cold hand: %d", visits)
		}
		s.checkConsistency()
		c.Unref()
	}
}
