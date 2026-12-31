package v2core

import (
	"cmp"
	"slices"
	"sort"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
)

// sealKeyPosMask selects the position from a sorted seal key.
const sealKeyPosMask = 1<<32 - 1

// sealKeys returns one key per application of v, ID<<32 | the application's
// first position, sorted by ID and stable. Positions are arrival order and
// an application's rows are consecutive, so each name's applications form
// one run in arrival order and last-write-wins per slot holds by
// construction. LSD radix passes run over the ID bits only, as many as the
// largest ID needs. IDs of 32 bits or more take a cold comparison sort on
// position-only keys (wide). The caller bounds v.Len() to 32 bits. It also
// returns the spare buffer for reuse, the largest ID and the point count.
func (v PendingView) sealKeys(keys, spare []uint64) (sorted, tmp []uint64, maxID uint64, wide bool, points int) {
	keys = sealScratch(keys, v.n)
	for si := range v.segs {
		s := &v.segs[si]
		start := uint64(s.start)
		if s.cold != nil {
			for i := range s.cold {
				b := &s.cold[i]
				id := b.rowID()
				keys = append(keys, id<<32|(start+uint64(i)))
				maxID = max(maxID, id)
				points += len(b.Points)
			}
			continue
		}
		base := s.firstRow()
		esc := sort.Search(len(s.escapes), func(i int) bool { return s.escapes[i].Row >= base })
		for pi := range s.packets {
			pk := &s.packets[pi]
			var deltas []uint32
			if pk.Flags&pendingMulti != 0 {
				deltas = s.deltas[pk.Deltas : pk.Deltas+pk.Rows]
			}
			for k := range pk.Rows {
				if deltas != nil && k > 0 && deltas[k] == deltas[k-1] {
					continue
				}
				row := pk.FirstRow + k
				id := uint64(s.rows[row].ID)
				for esc < len(s.escapes) && s.escapes[esc].Row < row {
					esc++
				}
				if esc < len(s.escapes) && s.escapes[esc].Row == row {
					id = s.escapes[esc].ID
				}
				keys = append(keys, id<<32|(start+uint64(row-base)))
				maxID = max(maxID, id)
			}
			points += int(pk.Rows)
		}
	}
	if maxID > sealKeyPosMask {
		for i := range keys {
			keys[i] &= sealKeyPosMask
		}
		slices.SortStableFunc(keys, func(a, b uint64) int { return cmp.Compare(v.idAt(int(a)), v.idAt(int(b))) })
		return keys, spare, maxID, true, points
	}
	n := len(keys)
	if n < 256 {
		slices.Sort(keys)
		return keys, spare, maxID, false, points
	}
	const bits = 11
	const mask = 1<<bits - 1
	var count [1 << bits]int
	// The packet walk reuses the spare by row position after sorting.
	tmp = sealScratch(spare, v.n)[:n]
	src := keys
	for shift := uint(32); shift < 64 && maxID>>(shift-32) != 0; shift += bits {
		clear(count[:])
		for _, k := range src {
			count[(k>>shift)&mask]++
		}
		sum := 0
		for d, c := range count {
			count[d] = sum
			sum += c
		}
		for _, k := range src {
			d := (k >> shift) & mask
			tmp[count[d]] = k
			count[d]++
		}
		src, tmp = tmp, src
	}
	return src, tmp[:0], maxID, false, points
}

// sealScratch returns s emptied with room for n. Scratch retained between
// seals is sized by the current seal: a buffer over twice that (a first-wave
// or catch-up seal) is dropped, so one large seal does not pin its peak.
func sealScratch[S ~[]E, E any](s S, n int) S {
	if cap(s) > 2*max(n, 4096) {
		return make(S, 0, n)
	}
	return reserveSealScratch(s, n)
}

// The old contents are dead at a seal boundary. Leave room for normal
// variation in seal size without copying or clearing the old storage.
func reserveSealScratch[S ~[]E, E any](s S, n int) S {
	if cap(s) < n {
		return make(S, 0, n+n/8)
	}
	return s[:0]
}

// idAt returns the ID of the application holding pos.
func (v PendingView) idAt(pos int) uint64 {
	s := v.seg(pos)
	if s.cold != nil {
		return s.cold[pos-s.start].rowID()
	}
	row := s.firstRow() + uint32(pos-s.start)
	if e, ok := s.escape(row); ok {
		return e.ID
	}
	return uint64(s.rows[row].ID)
}

// sealBatches decodes rows in packet order and places one batch per sorted
// key. The radix spare maps each application's first row to its destination,
// so decoding never searches for a packet or rereads a row's ID.
func (v PendingView) sealBatches(keys, spare []uint64, samples []sealrollup.Sample, batches []sealrollup.Batch) ([]uint64, bool) {
	positions := sealScratch(spare, v.n)[:v.n]
	for i, k := range keys {
		positions[uint32(k)] = uint64(i)
	}

	offset := 0
	hasCold := false
	for si := range v.segs {
		s := &v.segs[si]
		if s.cold != nil {
			hasCold = true
			for i := range s.cold {
				b := &s.cold[i]
				end := offset + len(b.Points)
				ps := samples[offset:end:end]
				for k, p := range b.Points {
					ps[k] = sealrollup.Sample{Time: p.Time, Bits: p.Bits, Sequence: p.Seq}
				}
				batches[positions[s.start+i]] = sealrollup.Batch{Order: b.Order, Now: b.Clock, Points: ps}
				offset = end
			}
			continue
		}
		base := s.firstRow()
		esc := sort.Search(len(s.escapes), func(i int) bool { return s.escapes[i].Row >= base })
		for pi := range s.packets {
			pk := &s.packets[pi]
			end := pk.FirstRow + pk.Rows
			for lo := pk.FirstRow; lo < end; {
				d, hi := s.delta(pk, lo), lo+1
				if pk.Flags&pendingMulti != 0 {
					for hi < end && s.deltas[pk.Deltas+hi-pk.FirstRow] == d {
						hi++
					}
				}
				order := pk.FirstOrder + uint64(d)
				next := offset + int(hi-lo)
				ps := samples[offset:next:next]
				for k := lo; k < hi; k++ {
					r := &s.rows[k]
					t := pk.Base + int64(r.DT)
					if esc < len(s.escapes) && s.escapes[esc].Row == k {
						t = s.escapes[esc].Time
						esc++
					}
					seq := order
					if pk.Flags&pendingSeq != 0 {
						seq = s.seqs[pk.Seqs+k-pk.FirstRow]
					}
					ps[k-lo] = sealrollup.Sample{Time: t, Bits: r.Bits, Sequence: seq}
				}
				batches[positions[s.start+int(lo-base)]] = sealrollup.Batch{Order: order, Now: pk.Clock, Points: ps}
				offset, lo = next, hi
			}
		}
	}
	return positions[:0], hasCold
}

// sealCold returns the original descriptor if pos is a cold application.
func (v PendingView) sealCold(pos int) *coreBatch {
	s := v.seg(pos)
	if s.cold != nil {
		return &s.cold[pos-s.start]
	}
	return nil
}

// sealKeySeen reports whether this seal staged id: a bitset probe when the
// IDs were dense enough for one, otherwise a binary search of the sorted keys.
func sealKeySeen(keys, seen []uint64, maxID, id uint64, keyID func(uint64) uint64) bool {
	if id > maxID {
		return false
	}
	if len(seen) != 0 {
		return seen[id>>6]&(1<<(id&63)) != 0
	}
	_, ok := slices.BinarySearchFunc(keys, id, func(k, id uint64) int { return cmp.Compare(keyID(k), id) })
	return ok
}
