package promcodec

import (
	"encoding/binary"
	"math"
	"math/bits"
)

// PromPacked combines compact timestamp headers with exact decimal deltas or
// framed value XOR. It is intended for closed runs, not foreground ingestion.
const PromPacked uint8 = 4

const promIntBlock = 32

func appendPromPackedInts(dst []byte, vs []int64) []byte {
	for len(vs) > 0 {
		n := min(promIntBlock, len(vs))
		var mask uint64
		for _, v := range vs[:n] {
			mask |= uint64(v)<<1 ^ uint64(v>>63)
		}
		width := bits.Len64(mask)
		dst = append(dst, byte(width))
		if width == 0 {
			vs = vs[n:]
			continue
		}
		b := promBits{data: dst, pos: len(dst) * 8}
		for _, v := range vs[:n] {
			b.put(uint64(v)<<1^uint64(v>>63), width)
		}
		dst = b.data
		vs = vs[n:]
	}
	return dst
}

func readPromPackedInts(data []byte, out []int64) ([]byte, error) {
	for len(out) > 0 {
		if len(data) == 0 || data[0] > 64 {
			return nil, errInvalidChunk
		}
		width := int(data[0])
		data = data[1:]
		n := min(promIntBlock, len(out))
		if width == 0 {
			clear(out[:n])
			out = out[n:]
			continue
		}
		size := (width*n + 7) / 8
		if len(data) < size {
			return nil, errInvalidChunk
		}
		b := promBits{data: data[:size]}
		for i := range out[:n] {
			u := b.get(width)
			out[i] = int64(u>>1) ^ -int64(u&1)
		}
		if b.bad || size > 0 && width*n%8 != 0 && data[size-1]&byte((1<<(8-width*n%8))-1) != 0 {
			return nil, errInvalidChunk
		}
		data, out = data[size:], out[n:]
	}
	return data, nil
}

func appendPromIntSection(vs []int64) ([]byte, bool) {
	plain := appendPromInts(nil, vs)
	packed := appendPromPackedInts(nil, vs)
	if len(packed) < len(plain) {
		return packed, true
	}
	return plain, false
}

func encodePromPacked(ps []Point) []byte {
	if len(ps) == 1 {
		return AppendPackedPoint(nil, ps[0])
	}
	var values, ts, ds [promRunSamples]int64
	exponent, decimal := promDecimalValues(ps, values[:])
	var best []byte
	if decimal {
		best = encodePromDecimal(ps, values[:len(ps)], exponent)
	} else {
		best = encodePromGorilla(ps)
	}
	for i := 2; i < len(ps); i++ {
		ts[i-2] = ps[i].Timestamp - 2*ps[i-1].Timestamp + ps[i-2].Timestamp
	}
	n := max(0, len(ps)-2)
	timestamps, packed := appendPromIntSection(ts[:n])
	flags := byte(0)
	if packed {
		flags = 1
	}
	header := func(flags byte) []byte {
		out := []byte{1, PromPacked, flags, byte(len(ps) - 1)}
		if flags&8 == 0 {
			out = binary.AppendVarint(out, int64(exponent))
		}
		out = binary.AppendUvarint(out, uint64(ps[0].Timestamp))
		if len(ps) > 1 {
			out = binary.AppendUvarint(out, uint64(ps[1].Timestamp-ps[0].Timestamp))
		}
		return append(out, timestamps...)
	}
	if decimal {
		for i := 2; i < len(ps); i++ {
			ds[i-2] = values[i] - 2*values[i-1] + values[i-2]
		}
		encoded, vp := appendPromIntSection(ds[:n])
		if vp {
			flags |= 2
		}
		for i := 2; i < len(ps); i++ {
			ds[i-2] = values[i] - values[i-1]
		}
		deltas, dp := appendPromIntSection(ds[:n])
		if len(deltas) < len(encoded) {
			encoded = deltas
			flags = flags&^2 | 4
			if dp {
				flags |= 2
			}
		}
		out := header(flags)
		out = binary.AppendVarint(out, values[0])
		if len(ps) > 1 {
			out = binary.AppendVarint(out, values[1]-values[0])
		}
		out = append(out, encoded...)
		if len(out) < len(best) {
			best = out
		}
	}
	out := appendPromXORFrames(header(flags&1|8), ps)
	if len(out) < len(best) {
		best = out
	}
	return best
}

// AppendPackedPoint appends the same frame the full codec would choose for
// one point. Size comparisons preserve its preference for the first encoding
// on ties, without allocating or writing the losing candidates.
func AppendPackedPoint(dst []byte, p Point) []byte {
	const gorillaBytes = 20 // Four header bytes and two 64-bit words.
	if p.Timestamp >= 0 {
		stamp := uint64(p.Timestamp)
		xorBytes := 4 + uvarintBytes(stamp) + 8
		var mantissa [1]int64
		if exponent, exact := promDecimalValues([]Point{p}, mantissa[:]); exact {
			v := mantissa[0]
			header := 4 + uvarintBytes(zigzag(int64(exponent)))
			legacyBytes := header + singletonPromIntBytes(p.Timestamp) + singletonPromIntBytes(v)
			decimalBytes := header + uvarintBytes(stamp) + uvarintBytes(zigzag(v))
			if legacyBytes <= decimalBytes && legacyBytes <= xorBytes {
				dst = append(dst, 1, PromDecimal, promDecimalExact, 0)
				dst = binary.AppendVarint(dst, int64(exponent))
				dst = appendPromInts(dst, []int64{p.Timestamp})
				return appendPromInts(dst, mantissa[:])
			}
			if decimalBytes <= xorBytes {
				dst = append(dst, 1, PromPacked, 0, 0)
				dst = binary.AppendVarint(dst, int64(exponent))
				dst = binary.AppendUvarint(dst, stamp)
				return binary.AppendVarint(dst, v)
			}
		} else if gorillaBytes <= xorBytes {
			return appendGorillaPoint(dst, p)
		}
		dst = append(dst, 1, PromPacked, 8, 0)
		dst = binary.AppendUvarint(dst, stamp)
		return binary.LittleEndian.AppendUint64(dst, math.Float64bits(p.Value))
	}
	return appendGorillaPoint(dst, p)
}

func appendGorillaPoint(dst []byte, p Point) []byte {
	flag := byte(0)
	if p.Timestamp%1000 == 0 {
		flag = 1
		p.Timestamp /= 1000
	}
	dst = append(dst, 1, PromGorilla, flag, 0)
	dst = binary.BigEndian.AppendUint64(dst, uint64(p.Timestamp))
	return binary.BigEndian.AppendUint64(dst, math.Float64bits(p.Value))
}

func uvarintBytes(v uint64) int { return (max(1, bits.Len64(v)) + 6) / 7 }

func zigzag(v int64) uint64 { return uint64(v)<<1 ^ uint64(v>>63) }

// A zero is a one-element zero run. Neither a nonnegative timestamp nor
// an exact decimal mantissa can require the MinInt64 escape.
func singletonPromIntBytes(v int64) int {
	if v == 0 {
		return 2
	}
	return uvarintBytes(zigzag(v) + 1)
}

// Each XOR frame chooses a fresh common bit window. An outlier cannot leave
// the rest of the run stuck in a broad Gorilla window. No float arithmetic is
// involved, including for NaN payloads, infinities and negative zero.
func appendPromXORFrames(dst []byte, ps []Point) []byte {
	previous := math.Float64bits(ps[0].Value)
	dst = binary.LittleEndian.AppendUint64(dst, previous)
	ps = ps[1:]
	for len(ps) > 0 {
		n := min(promIntBlock, len(ps))
		var xs [promIntBlock]uint64
		var mask uint64
		for i, p := range ps[:n] {
			next := math.Float64bits(p.Value)
			xs[i] = previous ^ next
			mask |= xs[i]
			previous = next
		}
		width, trailing := 0, 0
		if mask != 0 {
			trailing = bits.TrailingZeros64(mask)
			width = bits.Len64(mask) - trailing
		}
		dst = append(dst, byte(width))
		if width > 0 {
			dst = append(dst, byte(trailing))
			b := promBits{data: dst, pos: len(dst) * 8}
			for _, x := range xs[:n] {
				b.put(x>>trailing, width)
			}
			dst = b.data
		}
		ps = ps[n:]
	}
	return dst
}

func readPromXORFrames(data []byte, count int, out []Point) ([]byte, error) {
	if len(data) < 8 || count == 0 {
		return nil, errInvalidChunk
	}
	previous := binary.LittleEndian.Uint64(data)
	out[0].Value = math.Float64frombits(previous)
	data = data[8:]
	for i := 1; i < count; {
		if len(data) == 0 || data[0] > 64 {
			return nil, errInvalidChunk
		}
		width := int(data[0])
		data = data[1:]
		trailing := 0
		if width > 0 {
			if len(data) == 0 || int(data[0])+width > 64 {
				return nil, errInvalidChunk
			}
			trailing = int(data[0])
			data = data[1:]
		}
		n := min(promIntBlock, count-i)
		size := (n*width + 7) / 8
		used := n * width % 8
		if len(data) < size || used != 0 && data[size-1]&byte((1<<(8-used))-1) != 0 {
			return nil, errInvalidChunk
		}
		points := out[i : i+n]
		if width == 0 {
			value := math.Float64frombits(previous)
			for j := range points {
				points[j].Value = value
			}
		} else {
			b := promBits{data: data[:size]}
			for j := range points {
				previous ^= b.get(width) << trailing
				points[j].Value = math.Float64frombits(previous)
			}
		}
		data = data[size:]
		i += n
	}
	return data, nil
}

func decodePromPacked(data []byte, count int, dst []Point) ([]Point, error) {
	flags := data[2]
	xor := flags&8 != 0
	if flags&^15 != 0 || xor && flags&6 != 0 {
		return nil, errInvalidChunk
	}
	data = data[4:]
	var e int64
	var k int
	if !xor {
		e, k = binary.Varint(data)
		if k <= 0 || e < -308 || e > 308 {
			return nil, errInvalidChunk
		}
		data = data[k:]
	}
	u, k := binary.Uvarint(data)
	if k <= 0 || u > math.MaxInt64 {
		return nil, errInvalidChunk
	}
	data = data[k:]
	t := int64(u)
	var d int64
	if count > 1 {
		u, k = binary.Uvarint(data)
		if k <= 0 || u == 0 || u > math.MaxInt64 {
			return nil, errInvalidChunk
		}
		d = int64(u)
		data = data[k:]
	}
	out := resizePromPoints(dst, count)
	data, err := readPromPackedTimes(data, out, t, d, flags&1 != 0)
	if err != nil {
		return nil, err
	}
	if xor {
		data, err = readPromXORFrames(data, count, out)
		if err != nil || len(data) != 0 {
			return nil, errInvalidChunk
		}
		return out, nil
	}
	if err := readPromPackedValues(data, out, int(e), flags); err != nil {
		return nil, err
	}
	return out, nil
}

// The common scrape cadence is encoded as one run of zero second
// differences. Prove the final timestamp fits before writing the run.
func readPromPackedTimes(data []byte, out []Point, t, d int64, packed bool) ([]byte, error) {
	out[0].Timestamp = t
	if len(out) == 1 {
		return data, nil
	}
	n := len(out) - 2
	if n == 0 || !packed && len(data) >= 2 && data[0] == 0 && int(data[1]) == n {
		if d > (math.MaxInt64-t)/int64(len(out)-1) {
			return nil, errInvalidChunk
		}
		for i := range out[1:] {
			t += d
			out[i+1].Timestamp = t
		}
		if n != 0 {
			data = data[2:]
		}
		return data, nil
	}
	var steps [promRunSamples - 2]int64
	rest, err := readPromPackedSection(data, steps[:n], packed)
	if err != nil || t > math.MaxInt64-d {
		return nil, errInvalidChunk
	}
	t += d
	out[1].Timestamp = t
	for i, dd := range steps[:n] {
		d += dd
		if d <= 0 || t > math.MaxInt64-d {
			return nil, errInvalidChunk
		}
		t += d
		out[i+2].Timestamp = t
	}
	return rest, nil
}

func readPromPackedValues(data []byte, out []Point, exponent int, flags byte) error {
	v, k := binary.Varint(data)
	if k <= 0 || v <= -1<<53 || v >= 1<<53 {
		return errInvalidChunk
	}
	data = data[k:]
	var vd int64
	if len(out) > 1 {
		vd, k = binary.Varint(data)
		if k <= 0 {
			return errInvalidChunk
		}
		data = data[k:]
	}
	var deltas [promRunSamples - 2]int64
	n := max(0, len(out)-2)
	rest, err := readPromPackedSection(data, deltas[:n], flags&2 != 0)
	if err != nil || len(rest) != 0 {
		return errInvalidChunk
	}
	pow := promPow10(exponent)
	// A validated 53-bit mantissa scaled by 10^292 stays finite.
	checkInf := exponent > 292
	f := promDecimalValue(v, exponent, pow)
	if checkInf && math.IsInf(f, 0) {
		return errInvalidChunk
	}
	out[0].Value = f
	if len(out) == 1 {
		return nil
	}
	if vd <= -1<<54 || vd >= 1<<54 {
		return errInvalidChunk
	}
	v += vd
	if v <= -1<<53 || v >= 1<<53 {
		return errInvalidChunk
	}
	f = promDecimalValue(v, exponent, pow)
	if checkInf && math.IsInf(f, 0) {
		return errInvalidChunk
	}
	out[1].Value = f
	delta := flags&4 != 0
	for i, change := range deltas[:n] {
		if change <= -1<<55 || change >= 1<<55 {
			return errInvalidChunk
		}
		if delta {
			vd = change
		} else {
			vd += change
		}
		if vd <= -1<<54 || vd >= 1<<54 {
			return errInvalidChunk
		}
		v += vd
		if v <= -1<<53 || v >= 1<<53 {
			return errInvalidChunk
		}
		f := promDecimalValue(v, exponent, pow)
		if checkInf && math.IsInf(f, 0) {
			return errInvalidChunk
		}
		out[i+2].Value = f
	}
	return nil
}

func readPromPackedSection(data []byte, out []int64, packed bool) ([]byte, error) {
	if packed {
		return readPromPackedInts(data, out)
	}
	_, rest, err := readPromIntsInto(data, out)
	return rest, err
}
