// Package sealrollup evaluates portable archive cells from an immutable
// checkpoint with classic Whisper aggregation and retention policies.
package sealrollup

import (
	"cmp"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"slices"
)

// Seal starts with occupied native slots. It rolls each finer archive into its
// neighbor and feeds the resulting winners to the next level. The fence is an
// exclusive upper bound on the time covered by a coarse cell. Existing closed
// cells survive where finer data cannot establish a replacement.
//
// The result is sorted by time within each archive and owns its backing slices.
// A checkpoint has slot winners but no original admission log, so Seal uses the
// checkpoint fence and archive contents as its complete input.
func Seal(c Config, fence int64, source [][]Sample) ([][]Sample, error) {
	return new(Workspace).Seal(c, fence, source, nil)
}

// Workspace reuses the physical-slot map while evaluating a group of policies.
// It is local to one worker. Returned samples do not borrow its storage.
type Workspace struct {
	slots map[int64]Sample
}

// Seal evaluates the same closed windows as Seal, with an optional previous
// checkpoint. Previously sealed cells can carry forward after the finer data
// ages out. A complete finer window is always evaluated from the current input.
func (w *Workspace) Seal(c Config, fence int64, source, previous [][]Sample) ([][]Sample, error) {
	return w.reduce(c, fence, fence, source, previous)
}

// Project evaluates one query window, including any open buckets with enough
// data to propagate. Retention uses the reader's clock, independently of end.
func (w *Workspace) Project(c Config, now, end int64, source [][]Sample) ([][]Sample, error) {
	return w.reduce(c, now, end, source, nil)
}

func (w *Workspace) reduce(c Config, now, fence int64, source, previous [][]Sample) ([][]Sample, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	if fence <= 0 || fence > math.MaxUint32 {
		return nil, fmt.Errorf("invalid rollup fence %d", fence)
	}
	if len(source) != len(c.Archives) || previous != nil && len(previous) != len(source) {
		return nil, fmt.Errorf("sample archives do not match retention policy")
	}
	sealed := make([][]Sample, len(source))
	if w.slots == nil {
		w.slots = make(map[int64]Sample)
	}
	slots := w.slots
	for i, a := range c.Archives {
		if len(slots) > 64<<10 {
			slots = make(map[int64]Sample)
			w.slots = slots
		} else {
			clear(slots)
		}
		for _, p := range source[i] {
			if p.Time <= 0 || p.Time > math.MaxUint32 || p.Time%a.Step != 0 {
				return nil, fmt.Errorf("invalid timestamp in archive %d", i)
			}
			slot := a.slot(p.Time)
			if _, duplicate := slots[slot]; duplicate {
				return nil, fmt.Errorf("unresolved ring-slot versions in archive %d", i)
			}
			slots[slot] = p
		}
		if i > 0 {
			for slot, p := range slots {
				if !closed(p.Time, a.Step, fence) {
					delete(slots, slot)
				}
			}
			if previous != nil {
				for _, p := range previous[i] {
					if !closed(p.Time, a.Step, fence) || p.Time%a.Step != 0 {
						return nil, fmt.Errorf("invalid previous timestamp in archive %d", i)
					}
					slot := a.slot(p.Time)
					if old, ok := slots[slot]; !ok || p.Time >= old.Time {
						slots[slot] = p
					}
				}
			}
			rollWindows(c.Method, c.XFilesFactor, c.Archives[i-1], a, now, fence, sealed[i-1], func(p Sample) {
				slot := a.slot(p.Time)
				if old, ok := slots[slot]; !ok || p.Time >= old.Time {
					slots[slot] = p
				}
			})
		}
		sealed[i] = make([]Sample, 0, len(slots))
		for _, p := range slots {
			sealed[i] = append(sealed[i], p)
		}
		slices.SortFunc(sealed[i], func(a, b Sample) int { return cmp.Compare(a.Time, b.Time) })
	}
	return sealed, nil
}

// PolicyDigest includes full retention counts and the exact float32 XFF bits.
// c must have passed Validate.
func PolicyDigest(c Config) [32]byte {
	b := []byte("sealed-archive-policy-v1")
	b = binary.BigEndian.AppendUint32(b, uint32(c.Method))
	b = binary.BigEndian.AppendUint32(b, math.Float32bits(c.XFilesFactor))
	for _, a := range c.Archives {
		b = binary.BigEndian.AppendUint64(b, uint64(a.Step))
		b = binary.BigEndian.AppendUint64(b, uint64(a.Count))
	}
	return sha256.Sum256(b)
}

// EncodeRecord writes the published singleton value of a baseline slot.
func EncodeRecord(p Sample, order uint64) []byte {
	var b [26]byte
	PutRecord(&b, p, order, false)
	return b[:]
}

// PutRecord writes a singleton slot and its correction flag into caller storage.
func PutRecord(b *[26]byte, p Sample, order uint64, correction bool) {
	b[0], b[1] = 1, 0
	if correction {
		b[1] = 1
	}
	binary.BigEndian.PutUint64(b[2:10], uint64(p.Time))
	binary.BigEndian.PutUint64(b[10:18], p.Bits)
	binary.BigEndian.PutUint64(b[18:], order)
}

// ReadRecord decodes a singleton archive value and preserves its float bits.
func ReadRecord(b []byte) (sample Sample, order uint64, correction bool, err error) {
	if len(b) != 26 || b[0] != 1 || b[1] > 1 {
		return Sample{}, 0, false, errors.New("invalid sealed archive record")
	}
	t := binary.BigEndian.Uint64(b[2:10])
	order = binary.BigEndian.Uint64(b[18:])
	if t == 0 || t > math.MaxUint32 || order == 0 {
		return Sample{}, 0, false, errors.New("invalid sealed archive record clock/order")
	}
	return Sample{Time: int64(t), Bits: binary.BigEndian.Uint64(b[10:18])}, order, b[1] == 1, nil
}
