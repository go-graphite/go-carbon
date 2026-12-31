package v2part

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
	"math/bits"

	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
)

const maxDenseSlots = 4096

var denseMagic = []byte{'G', 'C', 'D', 1}
var headerMagic = []byte{'G', 'C', 'P', 1}

const (
	denseRaw  = 0
	denseMat  = 2
	denseNone = 3
)

type denseRecord struct {
	Slot, Time           int64
	Bits, Order, Upto    uint64
	Kind                 byte
	Correction, Replayed bool
}

func decodeSingleton(slot int64, b []byte) (denseRecord, error) {
	if slot < 0 {
		return denseRecord{}, errors.New("invalid sealed archive record")
	}
	sample, order, correction, err := sealrollup.ReadRecord(b)
	if err != nil {
		return denseRecord{}, err
	}
	return denseRecord{Slot: slot, Time: sample.Time, Bits: sample.Bits, Order: order, Correction: correction}, nil
}

func zigzag(v int64) uint64 { return uint64(v<<1) ^ uint64(v>>63) }

func uvarintLen(v uint64) int { return (bits.Len64(v|1) + 6) / 7 }

// appendDenseRun packs a nonempty, bounded run of strictly increasing slots.
func appendDenseRun(out []byte, records []denseRecord, table *[]uint64) []byte {
	out = append(out, denseMagic...)
	mode := byte(denseTagged)
	step := alignedStep(records)
	if step != 0 {
		mode |= denseAligned
	}
	var replayed bool
	for _, r := range records {
		replayed = replayed || r.Replayed
	}
	if replayed {
		out = append(out, mode|denseExtended, extReplayed)
	} else {
		out = append(out, mode)
	}
	out = binary.AppendUvarint(out, uint64(len(records)))
	var slot int64
	for _, r := range records {
		out = binary.AppendUvarint(out, uint64(r.Slot-slot))
		slot = r.Slot
	}
	if step != 0 {
		out = binary.AppendUvarint(out, uint64(records[0].Time))
		out = binary.AppendUvarint(out, uint64(step))
	} else {
		var ts, dt int64
		for _, r := range records {
			delta := r.Time - ts
			out = binary.AppendVarint(out, delta-dt)
			ts, dt = r.Time, delta
		}
	}
	var order uint64
	for _, r := range records {
		out = binary.AppendUvarint(out, r.Order^order)
		order = r.Order
	}
	at := len(out)
	out = append(out, make([]byte, (len(records)+7)/8)...)
	for i, r := range records {
		if r.Correction {
			out[at+i/8] |= 1 << uint(i%8)
		}
	}
	if replayed {
		at := len(out)
		out = append(out, make([]byte, (len(records)+7)/8)...)
		for i, r := range records {
			if r.Replayed {
				out[at+i/8] |= 1 << uint(i%8)
			}
		}
	}
	return appendValues(out, records, table)
}

// liveDenseSlots resolves each slot to its last Raw record or seal-produced
// materialized record. Merge-only versions have no singleton representation.
func liveDenseSlots(rs []denseRecord) []denseRecord {
	live := rs[:0]
	for _, r := range rs {
		if r.Kind != denseRaw && (r.Kind != denseMat || r.Upto != 0) {
			continue
		}
		if len(live) > 0 && live[len(live)-1].Slot == r.Slot {
			live[len(live)-1] = r
		} else {
			live = append(live, r)
		}
	}
	return live
}

// Run mode bits, independent flags; a reader rejects any other bit. An aligned
// run stores slots only: every timestamp is ts0 + (slot - slot0) * step, so the
// header carries ts0 and step instead of a timestamp column. Ring wrap,
// unaligned and single-slot runs keep the delta-of-delta timestamp column.
// Older merged runs use denseModeOrderDoD; new merges use denseModeOrderLinear.
// denseExtended marks a run with an extension byte right after the mode, the
// one place later run formats add columns: the mode byte has no free bit.
// Readers reject an extension byte of zero or with unknown bits.
//
// Kind and order-summary extensions are used by merged runs. The offline
// checkpoint writer emits exact orders and one Raw record per occupied slot.
const (
	extKinds        = 1 << 0
	extOrderMaximum = 1 << 1
	extReplayed     = 1 << 2
	extKnown        = extKinds | extOrderMaximum | extReplayed
)

const (
	denseInteger         = 1 << 0
	denseAligned         = 1 << 1
	denseModeOrderDoD    = 1 << 2
	denseExtended        = 1 << 3
	denseModeOrderLinear = 1 << 4
	denseModes           = denseInteger | denseAligned | denseModeOrderDoD | denseExtended | denseModeOrderLinear | denseTagged
)

// alignedStep returns the run's slot step in seconds, or 0 if any timestamp
// is not ts0 + (slot - slot0) * step. Callers have validated strictly
// increasing slots and timestamps in (0, MaxUint32].
func alignedStep(records []denseRecord) int64 {
	if len(records) < 2 {
		return 0
	}
	t0, s0 := records[0].Time, records[0].Slot
	dt, ds := records[1].Time-t0, records[1].Slot-s0
	if dt <= 0 || dt%ds != 0 {
		return 0
	}
	step := dt / ds
	for _, r := range records[2:] {
		ds := r.Slot - s0
		if ds > (math.MaxUint32-t0)/step || r.Time != t0+ds*step {
			return 0
		}
	}
	return step
}

// splitDenseHeader returns a dense value's folded envelope and its run. A value
// without a header returns a nil envelope and the value itself.
func splitDenseHeader(v []byte) (envelope, run []byte, err error) {
	if !bytes.HasPrefix(v, headerMagic) {
		return nil, v, nil
	}
	n, k := binary.Uvarint(v[len(headerMagic):])
	if k <= 0 || n == 0 || n >= uint64(len(v)-len(headerMagic)-k) {
		return nil, nil, errors.New("invalid dense run header")
	}
	p := v[len(headerMagic)+k:]
	return p[:n], p[n:], nil
}

// Value column codecs. A run's tag byte (mode bit denseTagged) names one codec
// for all its values: decimal runs store v = m / 10^e with one exponent e per
// run and integer mantissas m as zigzag first or second differences, whichever
// packs smaller. Other runs, and decimal runs whose mantissa differences average
// more than decimalMaxCost bytes, store their float64 bits verbatim: as raw
// little-endian words when the run has at least wordsMinRun values and at least
// one in twenty repeats an earlier one (zstd then matches whole 8-byte values),
// else as eight byte planes (zstd then packs the near-constant sign and
// exponent bytes). Every decimal
// value's float64 bits are checked at encode, so NaN payloads, -0 and
// infinities always keep their exact bits.
const (
	denseTagged   = 0x80
	valuePlanes   = 0 << 5
	valueDelta1   = 1 << 5
	valueDelta2   = 2 << 5
	valueWords    = 3 << 5
	maxDecimalExp = 18
	wordsMinRun   = 64
	// A run repeats values when fewer than wordsDistinctNum/wordsDistinctDen
	// of them are distinct.
	wordsDistinctNum = 19
	wordsDistinctDen = 20
	// Above this mean varint size per value, mantissas are wide and noisy:
	// the byte planes' constant exponent and zero low bytes compress better.
	decimalMaxCost = 4
)

var pow10 = [maxDecimalExp + 1]float64{1, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9,
	1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16, 1e17, 1e18}

// decimalMantissa returns m with float64(m)/10^e bit-identical to bits.
func decimalMantissa(bits uint64, e int) (int64, bool) {
	s := math.Float64frombits(bits) * pow10[e]
	if !(s >= -(1<<53) && s <= 1<<53) {
		return 0, false
	}
	m := int64(math.Round(s))
	return m, math.Float64bits(float64(m)/pow10[e]) == bits
}

// repeatsValues reports whether fewer than wordsDistinctNum/wordsDistinctDen of
// the run's values are distinct, counting them in an open-addressing table
// (reused from *table when given) and stopping at the limit.
func repeatsValues(records []denseRecord, table *[]uint64) bool {
	shift := 64 - bits.Len(uint(2*len(records)-1))
	size := 1 << (64 - shift)
	var t []uint64
	if table != nil && cap(*table) >= size {
		t = (*table)[:size]
		clear(t)
	} else {
		t = make([]uint64, size)
		if table != nil {
			*table = t
		}
	}
	limit := len(records) * wordsDistinctNum / wordsDistinctDen
	distinct, zero := 0, false
	for _, r := range records {
		v := r.Bits
		if v == 0 { // 0 marks a free slot, so +0.0 is counted aside
			if !zero {
				zero, distinct = true, distinct+1
			}
		} else {
			i := (v * 0x9e3779b97f4a7c15) >> shift
			for t[i] != 0 && t[i] != v {
				i = (i + 1) & uint64(size-1)
			}
			if t[i] == 0 {
				t[i], distinct = v, distinct+1
			}
		}
		if distinct >= limit {
			return false
		}
	}
	return true
}

func appendValues(out []byte, records []denseRecord, table *[]uint64) []byte {
	e := 0
	for _, r := range records {
		for ; e <= maxDecimalExp; e++ {
			if _, ok := decimalMantissa(r.Bits, e); ok {
				break
			}
		}
		if e > maxDecimalExp {
			break
		}
	}
	if e <= maxDecimalExp {
		var prev, prevDelta int64
		cost1, cost2 := 0, 0
		ok := true
		for _, r := range records {
			m, exact := decimalMantissa(r.Bits, e)
			if !exact {
				ok = false
				break
			}
			d := m - prev
			cost1 += uvarintLen(zigzag(d))
			cost2 += uvarintLen(zigzag(d - prevDelta))
			prev, prevDelta = m, d
		}
		if ok && min(cost1, cost2) <= decimalMaxCost*len(records) {
			tag := byte(valueDelta1)
			if cost2 < cost1 {
				tag = valueDelta2
			}
			out = append(out, tag|byte(e))
			prev, prevDelta = 0, 0
			for _, r := range records {
				m, _ := decimalMantissa(r.Bits, e)
				d := m - prev
				if tag == valueDelta2 {
					out = binary.AppendUvarint(out, zigzag(d-prevDelta))
				} else {
					out = binary.AppendUvarint(out, zigzag(d))
				}
				prev, prevDelta = m, d
			}
			return out
		}
	}
	if len(records) >= wordsMinRun && repeatsValues(records, table) {
		out = append(out, valueWords)
		for _, r := range records {
			out = binary.LittleEndian.AppendUint64(out, r.Bits)
		}
		return out
	}
	out = append(out, valuePlanes)
	for plane := uint(0); plane < 8; plane++ {
		for _, r := range records {
			out = append(out, byte(r.Bits>>(plane*8)))
		}
	}
	return out
}

// decodeDenseRun decodes every record of a run, Upto included (0 for Raw, Ghost
// and runs without kinds).
func decodeDenseRun(dst []denseRecord, archive uint32, firstSlot int64, data []byte) ([]denseRecord, error) {
	if !bytes.HasPrefix(data, denseMagic) {
		r, e := decodeSingleton(firstSlot, data)
		if e != nil {
			return nil, e
		}
		return append(dst[:0], r), nil
	}
	bad := errors.New("invalid dense archive run")
	if len(data) < 6 || archive == MetadataArchive || firstSlot < 0 {
		return nil, bad
	}
	// Mode bits are independent flags; the value column takes one of
	// untagged planes, untagged integers or a tag.
	mode := data[4]
	if mode&^denseModes != 0 || mode&(denseInteger|denseTagged) == denseInteger|denseTagged || mode&(denseModeOrderDoD|denseModeOrderLinear) == denseModeOrderDoD|denseModeOrderLinear {
		return nil, bad
	}
	aligned, kinds, summary, replayed, p := mode&denseAligned != 0, false, false, false, data[5:]
	if mode&denseExtended != 0 {
		ext := p[0]
		if ext == 0 || ext&^extKnown != 0 || ext&extKinds != 0 && (aligned || ext&extOrderMaximum != 0) || ext&extOrderMaximum != 0 && mode&(denseModeOrderDoD|denseModeOrderLinear) != 0 {
			return nil, bad
		}
		kinds, summary, replayed, p = ext&extKinds != 0, ext&extOrderMaximum != 0, ext&extReplayed != 0, p[1:]
		if replayed && (kinds || summary) {
			return nil, bad
		}
	}
	take := func() (uint64, bool) {
		v, n := binary.Uvarint(p)
		if n <= 0 {
			return 0, false
		}
		p = p[n:]
		return v, true
	}
	count, ok := take()
	if !ok || count == 0 || count > maxDenseSlots || count > uint64(len(p)) {
		return nil, bad
	}
	dod := data[4]&denseModeOrderDoD != 0
	var rs []denseRecord
	if cap(dst) >= int(count) {
		rs = dst[:int(count)]
		clear(rs)
	} else {
		rs = make([]denseRecord, int(count))
	}
	var slot int64
	for i := range rs {
		v, ok := take()
		if !ok || v > math.MaxInt64 || slot > math.MaxInt64-int64(v) || (i > 0 && v == 0 && !kinds) {
			return nil, bad
		}
		slot += int64(v)
		rs[i].Slot = slot
	}
	if rs[0].Slot != firstSlot {
		return nil, bad
	}
	if aligned {
		t0, ok0 := take()
		step, ok1 := take()
		if !ok0 || !ok1 || len(rs) < 2 || t0 == 0 || t0 > math.MaxUint32 || step == 0 || step > math.MaxUint32 {
			return nil, bad
		}
		// The last slot bounds every offset; slots strictly increase.
		if uint64(rs[len(rs)-1].Slot-firstSlot) > (math.MaxUint32-t0)/step {
			return nil, bad
		}
		for i := range rs {
			rs[i].Time = int64(t0) + (rs[i].Slot-firstSlot)*int64(step)
		}
	} else {
		var ts, dt int64
		for i := range rs {
			v, n := binary.Varint(p)
			if n <= 0 {
				return nil, bad
			}
			p = p[n:]
			if (v > 0 && dt > math.MaxInt64-v) || (v < 0 && dt < math.MinInt64-v) {
				return nil, bad
			}
			dt += v
			if dt < -math.MaxUint32 || dt > math.MaxUint32 {
				return nil, bad
			}
			ts += dt
			if ts <= 0 || ts > math.MaxUint32 {
				return nil, bad
			}
			rs[i].Time = ts
		}
	}
	var order uint64
	var pd int64
	switch {
	case summary:
		order, ok = take()
		if !ok || order == 0 {
			return nil, bad
		}
	case mode&denseModeOrderLinear != 0:
		first, ok0 := take()
		u, ok1 := take()
		if !ok0 || !ok1 || first == 0 || len(rs) < 2 || len(p) == 0 {
			return nil, bad
		}
		step := int64(u>>1) ^ -int64(u&1)
		width := int(p[0])
		p = p[1:]
		if width > 8 || len(p) < width*(len(rs)-1) {
			return nil, bad
		}
		for plane := 0; plane < width; plane++ {
			for i := 1; i < len(rs); i++ {
				rs[i].Order |= uint64(p[plane*(len(rs)-1)+i-1]) << uint(plane*8)
			}
		}
		p = p[width*(len(rs)-1):]
		for i := range rs {
			u := rs[i].Order
			rs[i].Order = first + uint64(step)*uint64(i) + uint64(int64(u>>1)^-int64(u&1))
			if rs[i].Order == 0 {
				return nil, bad
			}
		}
	default:
		for i := range rs {
			v, ok := take()
			if !ok {
				return nil, bad
			}
			if dod {
				delta := pd + (int64(v>>1) ^ -int64(v&1))
				if order += uint64(delta); i > 0 {
					pd = delta
				}
			} else {
				order ^= v
			}
			if order == 0 {
				return nil, bad
			}
			rs[i].Order = order
		}
	}
	nflags := (len(rs) + 7) / 8
	if len(p) < nflags {
		return nil, bad
	}
	flags := p[:nflags]
	p = p[nflags:]
	if n := uint(len(rs) % 8); n != 0 && flags[len(flags)-1]>>n != 0 {
		return nil, bad
	}
	if summary {
		// Fill the compatibility clocks with flags in the same record pass.
		for i := range rs {
			rs[i].Order = order
			rs[i].Correction = flags[i/8]&(1<<uint(i%8)) != 0
		}
	} else {
		for i := range rs {
			rs[i].Correction = flags[i/8]&(1<<uint(i%8)) != 0
		}
	}
	if replayed {
		if len(p) < nflags {
			return nil, bad
		}
		flags, p = p[:nflags], p[nflags:]
		if n := uint(len(rs) % 8); n != 0 && flags[len(flags)-1]>>n != 0 {
			return nil, bad
		}
		var found bool
		for i := range rs {
			rs[i].Replayed = flags[i/8]&(1<<uint(i%8)) != 0
			found = found || rs[i].Replayed
		}
		if !found {
			return nil, bad
		}
	}
	if kinds {
		nkinds := (len(rs) + 3) / 4
		if len(p) < nkinds {
			return nil, bad
		}
		if n := uint(len(rs) % 4); n != 0 && p[nkinds-1]>>(2*n) != 0 {
			return nil, bad
		}
		canonical := false // the writer sets the bit only for versions
		for i := range rs {
			rs[i].Kind = p[i/4] >> uint(2*(i%4)) & 3
			canonical = canonical || rs[i].Kind != denseRaw || i > 0 && rs[i].Slot == rs[i-1].Slot
		}
		if !canonical {
			return nil, bad
		}
		p = p[nkinds:]
		for i := range rs {
			if rs[i].Kind != denseMat && rs[i].Kind != denseNone {
				continue
			}
			v, ok := take()
			if !ok {
				return nil, bad
			}
			rs[i].Upto = v
		}
	}
	tag := byte(valuePlanes)
	legacyInteger := mode&denseInteger != 0
	switch {
	case legacyInteger: // first differences, plain varints, e = 0
		tag = valueDelta1
	case mode&denseTagged != 0:
		if len(p) == 0 {
			return nil, bad
		}
		tag, p = p[0], p[1:]
	}
	var err error
	if p, err = decodeValues(rs, tag, legacyInteger, p); err != nil {
		return nil, bad
	}
	if len(p) != 0 {
		return nil, bad
	}
	return rs, nil
}

// decodeValues fills rs' value bits from a value column coded as tag. legacy
// selects the untagged integer run's signed varints.
func decodeValues(rs []denseRecord, tag byte, legacy bool, p []byte) ([]byte, error) {
	bad := errors.New("invalid dense value column")
	kind, e := tag&^31, int(tag&31)
	if kind == valueWords {
		if e != 0 || len(p) < 8*len(rs) {
			return nil, bad
		}
		for i := range rs {
			rs[i].Bits = binary.LittleEndian.Uint64(p[8*i:])
		}
		return p[8*len(rs):], nil
	}
	if kind == valuePlanes {
		if e != 0 || len(p) < 8*len(rs) {
			return nil, bad
		}
		for plane := uint(0); plane < 8; plane++ {
			for i := range rs {
				rs[i].Bits |= uint64(p[int(plane)*len(rs)+i]) << (plane * 8)
			}
		}
		return p[8*len(rs):], nil
	}
	if (kind != valueDelta1 && kind != valueDelta2) || e > maxDecimalExp {
		return nil, bad
	}
	var prev, delta int64
	for i := range rs {
		var v int64
		if legacy {
			x, n := binary.Varint(p)
			if n <= 0 {
				return nil, bad
			}
			v, p = x, p[n:]
		} else {
			u, n := binary.Uvarint(p)
			if n <= 0 {
				return nil, bad
			}
			v, p = int64(u>>1)^-int64(u&1), p[n:]
		}
		if kind == valueDelta2 {
			if (v > 0 && delta > math.MaxInt64-v) || (v < 0 && delta < math.MinInt64-v) {
				return nil, bad
			}
			v += delta
		}
		if (v > 0 && prev > math.MaxInt64-v) || (v < 0 && prev < math.MinInt64-v) {
			return nil, bad
		}
		delta = v
		prev += v
		if prev < -(1<<53) || prev > 1<<53 {
			return nil, bad
		}
		rs[i].Bits = math.Float64bits(float64(prev) / pow10[e])
	}
	return p, nil
}
