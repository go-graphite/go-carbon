package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/bits"
)

// MaxScanNames bounds one nsum-v1 scan batch. A scan holds one read view and
// one small record per name, so it can cover more names than a transfer.
const MaxScanNames = 65536

// nsumLane2Seed derives the second lane's name hash from the request seed.
const nsumLane2Seed = 0x6a09e667f3bcc909

func splitMix(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ x>>31
}

func murmurMix(x uint64) uint64 {
	x ^= x >> 33
	x *= 0xff51afd7ed558ccd
	x ^= x >> 33
	x *= 0xc4ceb9fe1a85ec53
	return x ^ x>>33
}

// NameHash binds nsum-v1 terms to a name: FNV-1a 64 over the little-endian
// seed and the name bytes, finished with a SplitMix64 avalanche so that
// NameHash(seed, name) % buckets spreads names evenly. Scan buckets use it.
func NameHash(seed uint64, name string) uint64 {
	h := uint64(14695981039346656037)
	for i := 0; i < 8; i++ {
		h ^= seed >> (8 * i) & 0xff
		h *= 1099511628211
	}
	for i := 0; i < len(name); i++ {
		h ^= uint64(name[i])
		h *= 1099511628211
	}
	return splitMix(h)
}

// NameHash2 is NameHash for nsum-v1's optional second lane.
func NameHash2(seed uint64, name string) uint64 { return NameHash(seed^nsumLane2Seed, name) }

// AddNamed adds one point bound to nameHash (nsum-v1 lane 1). Like Add it is
// additive, order-free and ID-free and skips NaN and Inf; unlike Add a point
// moved to another name changes the sum, so sums over many names compare.
func (d *PointSum) AddNamed(nameHash uint64, timestamp int64, value float64) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return
	}
	d.Sum += splitMix(splitMix((uint64(timestamp)+0x9e3779b97f4a7c15)^nameHash) ^ bits.RotateLeft64(math.Float64bits(value), 29))
	d.Count++
}

// AddNamedAlt is the independent second lane: another name hash (NameHash2),
// offset, rotation and mixer, so a lane-1 collision is not a lane-2 one.
func (d *PointSum) AddNamedAlt(nameHash uint64, timestamp int64, value float64) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return
	}
	d.Sum += murmurMix(murmurMix((uint64(timestamp)+0xc2b2ae3d27d4eb4f)^nameHash) ^ bits.RotateLeft64(math.Float64bits(value), 47))
	d.Count++
}

// NamedSum is one name's nsum-v1 fold over its serving archive.
type NamedSum struct {
	Hash  uint64 // NameHash(seed, name)
	Found bool
	Step  int // serving archive step; zero when the window is outside retention
	Sum   uint64
	Sum2  uint64 // second lane, only when requested
	Count uint64
}

// NamedSumBatch folds each name's serving archive over [from, until) into
// nsum-v1 sums: the same Fetch(name, from-1, until) a render or the window
// digest reads, from one read view with shared iterators and no cache writes.
// Like the per-name window digest, it counts finite points by timestamp:
// from <= ts < until at every archive step, including a coarse slot spanning
// until. Later writes rolling into that slot can change the sum; callers must
// fence mutations rather than treating a frozen horizon as immutable data.
// visit gets the index into names, in catalog ID order; absent names report
// Found false.
func (s *Store) NamedSumBatch(ctx context.Context, names []string, from, until int, seed uint64, lane2 bool, visit func(int, NamedSum) error) error {
	if from <= 0 || until <= from {
		return errors.New("named sum needs 0 < from < until")
	}
	lo, hi := int64(from), int64(until)
	return s.digestBatch(ctx, names, MaxScanNames, func(ctx context.Context, i int) error {
		name := names[i]
		r := NamedSum{Hash: NameHash(seed, name)}
		series, err := s.Fetch(ctx, name, from-1, until)
		if errors.Is(err, ErrNotFound) {
			return visit(i, r)
		}
		if err != nil {
			return fmt.Errorf("named sum %s: %w", name, err)
		}
		r.Found = true
		if series != nil && series.Step > 0 {
			r.Step = series.Step
			var h2 uint64
			if lane2 {
				h2 = NameHash2(seed, name)
			}
			var d1, d2 PointSum
			step := int64(series.Step)
			ts := int64(series.FromTime)
			for _, v := range series.Values {
				if ts >= lo && ts < hi {
					d1.AddNamed(r.Hash, ts, v)
					if lane2 {
						d2.AddNamedAlt(h2, ts, v)
					}
				}
				ts += step
			}
			r.Sum, r.Sum2, r.Count = d1.Sum, d2.Sum, d1.Count
		}
		return visit(i, r)
	})
}
