package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/bits"
)

// MaxScanNames bounds one named sum batch. A scan holds one read view and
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
	d.Sum += namedTerm(nameHash, timestamp, math.Float64bits(value))
	d.Count++
}

// AddNamedAlt is the independent second lane: another name hash (NameHash2),
// offset, rotation and mixer, so a lane-1 collision is not a lane-2 one.
func (d *PointSum) AddNamedAlt(nameHash uint64, timestamp int64, value float64) {
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return
	}
	d.Sum += namedAltTerm(nameHash, timestamp, math.Float64bits(value))
	d.Count++
}

func namedTerm(nameHash uint64, ts int64, valueBits uint64) uint64 {
	return splitMix(splitMix((uint64(ts)+0x9e3779b97f4a7c15)^nameHash) ^ bits.RotateLeft64(valueBits, 29))
}

func namedAltTerm(nameHash uint64, ts int64, valueBits uint64) uint64 {
	return murmurMix(murmurMix((uint64(ts)+0xc2b2ae3d27d4eb4f)^nameHash) ^ bits.RotateLeft64(valueBits, 47))
}

// NamedSum is one name's fold over its serving archive.
type NamedSum struct {
	Hash  uint64 // NameHash(seed, name)
	Found bool
	Step  int // serving archive step; zero when the window is outside retention
	Sum   uint64
	Sum2  uint64 // second lane, only when requested
	Count uint64
}

// NamedSumBatch computes nsum-v1 (the serving step is not fingerprinted).
func (s *Store) NamedSumBatch(ctx context.Context, names []string, from, until int, seed uint64, lane2 bool, visit func(int, NamedSum) error) error {
	return s.namedSumBatch(ctx, names, from, until, seed, lane2, false, visit)
}

// NamedStepSumBatch computes nsum-v2, binding each finite point to its archive
// step while keeping the bucket index independent of the step.
func (s *Store) NamedStepSumBatch(ctx context.Context, names []string, from, until int, seed uint64, lane2 bool, visit func(int, NamedSum) error) error {
	return s.namedSumBatch(ctx, names, from, until, seed, lane2, true, visit)
}

// namedSumBatch folds each name's serving archive over [from, until) using
// the same Fetch(name, from-1, until) a render or the window
// digest reads, from one read view with shared iterators and no cache writes.
// Like the per-name window digest, it counts finite points by timestamp:
// from <= ts < until at every archive step, including a coarse slot spanning
// until. Later writes rolling into that slot can change the sum; callers must
// fence mutations rather than treating a frozen horizon as immutable data.
// visit gets the index into names, in catalog ID order; absent names report
// Found false.
func (s *Store) namedSumBatch(ctx context.Context, names []string, from, until int, seed uint64, lane2, bindStep bool, visit func(int, NamedSum) error) error {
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
			h1, h2 := r.Hash, uint64(0)
			step := int64(series.Step)
			if lane2 {
				h2 = NameHash2(seed, name)
			}
			if bindStep {
				h1 ^= splitMix(uint64(step))
				h2 ^= murmurMix(uint64(step))
			}
			start := int64(series.FromTime)
			first := min(int64(len(series.Values)), max(0, (lo-start+step-1)/step))
			end := min(int64(len(series.Values)), max(first, (hi-start+step-1)/step))
			ts := start + first*step
			for _, v := range series.Values[first:end] {
				if !math.IsNaN(v) && !math.IsInf(v, 0) {
					b := math.Float64bits(v)
					r.Sum += namedTerm(h1, ts, b)
					if lane2 {
						r.Sum2 += namedAltTerm(h2, ts, b)
					}
					r.Count++
				}
				ts += step
			}
		}
		return visit(i, r)
	})
}
