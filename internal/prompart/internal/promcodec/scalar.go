package promcodec

import (
	"encoding/binary"
	"math"
	"math/bits"
)

const (
	PromGorilla    uint8 = 1
	PromDecimal    uint8 = 2
	promRunSamples       = 128
)

type promBits struct {
	data []byte
	pos  int
	bad  bool
}

func (b *promBits) put(v uint64, n int) {
	for n > 0 {
		offset := b.pos % 8
		if offset == 0 {
			b.data = append(b.data, 0)
		}
		take := min(8-offset, n)
		b.data[b.pos/8] |= byte(v>>(n-take)&((1<<take)-1)) << (8 - offset - take)
		b.pos += take
		n -= take
	}
}
func (b *promBits) get(n int) uint64 {
	if n < 0 || n > 64 || b.pos+n > len(b.data)*8 {
		b.bad = true
		return 0
	}
	if n == 0 {
		return 0
	}
	data, offset := b.data[b.pos/8:], b.pos%8
	b.pos += n
	if n <= 8-offset {
		return uint64(data[0]<<offset) >> (8 - n)
	}
	if len(data) >= 8 {
		v := binary.BigEndian.Uint64(data) << offset
		if n > 64-offset {
			v |= uint64(data[8]) >> (8 - offset)
		}
		return v >> (64 - n)
	}
	// Close to the end of a frame there may be fewer than eight bytes.
	var v uint64
	for n > 0 {
		take := min(8-offset, n)
		v = v<<take | uint64(data[0]<<offset)>>(8-take)
		data = data[1:]
		offset = 0
		n -= take
	}
	return v
}

// Gorilla-style delta-of-delta timestamps and XOR windows, using seconds only
// when every timestamp is an exact multiple of 1000. Both units decode to ms.
func encodePromGorilla(ps []Point) []byte {
	unit := int64(1000)
	for _, p := range ps {
		if p.Timestamp%1000 != 0 {
			unit = 1
			break
		}
	}
	b := promBits{data: make([]byte, 0, len(ps)*4+24)}
	var t, delta int64
	var previous uint64
	leading, trailing := 64, 0
	for i, p := range ps {
		next := p.Timestamp / unit
		d := next - t
		if i == 0 {
			b.put(uint64(next), 64)
		} else if i == 1 {
			b.put(uint64(d), 64)
		} else {
			dd := d - delta
			switch {
			case dd == 0:
				b.put(0, 1)
			case dd >= -64 && dd <= 63:
				b.put(2, 2)
				b.put(uint64(dd), 7)
			case dd >= -256 && dd <= 255:
				b.put(6, 3)
				b.put(uint64(dd), 9)
			case dd >= -2048 && dd <= 2047:
				b.put(14, 4)
				b.put(uint64(dd), 12)
			default:
				b.put(15, 4)
				b.put(uint64(dd), 64)
			}
		}
		v := math.Float64bits(p.Value)
		x := v ^ previous
		if i == 0 {
			b.put(v, 64)
		} else if x == 0 {
			b.put(0, 1)
		} else {
			b.put(1, 1)
			l, z := bits.LeadingZeros64(x), bits.TrailingZeros64(x)
			if leading != 64 && l >= leading && z >= trailing {
				b.put(0, 1)
				b.put(x>>trailing, 64-leading-trailing)
			} else {
				b.put(1, 1)
				b.put(uint64(l), 6)
				b.put(uint64(64-l-z-1), 6)
				b.put(x>>z, 64-l-z)
				leading, trailing = l, z
			}
		}
		t, delta, previous = next, d, v
	}
	flag := byte(0)
	if unit == 1000 {
		flag = 1
	}
	dst := []byte{1, PromGorilla, flag, byte(len(ps) - 1)}
	return append(dst, b.data...)
}

func decodePromGorilla(data []byte, count int, dst []Point) ([]Point, error) {
	if len(data) < 4 || data[2] > 1 {
		return nil, errInvalidChunk
	}
	b := promBits{data: data[4:]}
	unit := int64(1)
	if data[2] == 1 {
		unit = 1000
	}
	ps := resizePromPoints(dst, count)
	var t, d int64
	var v uint64
	leading, trailing := 64, 0
	for i := range ps {
		if i == 0 {
			t = int64(b.get(64))
		} else if i == 1 {
			d = int64(b.get(64))
			t += d
		} else {
			code := 0
			for code < 4 && b.get(1) != 0 {
				code++
			}
			n := []int{0, 7, 9, 12, 64}[code]
			var dd int64
			if n > 0 {
				dd = int64(b.get(n))
				if n < 64 {
					dd = dd << (64 - n) >> (64 - n)
				}
			}
			d += dd
			t += d
		}
		if i == 0 {
			v = b.get(64)
		} else if b.get(1) != 0 {
			if b.get(1) != 0 {
				leading = int(b.get(6))
				n := int(b.get(6)) + 1
				trailing = 64 - leading - n
			}
			if leading == 64 || trailing < 0 {
				return nil, errInvalidChunk
			}
			v ^= b.get(64-leading-trailing) << trailing
		}
		if b.bad || t < math.MinInt64/unit || t > math.MaxInt64/unit {
			return nil, errInvalidChunk
		}
		ps[i] = Point{Timestamp: t * unit, Value: math.Float64frombits(v)}
		if i > 0 && ps[i].Timestamp <= ps[i-1].Timestamp {
			return nil, errInvalidChunk
		}
	}
	if (b.pos+7)/8 != len(b.data) || b.pos%8 != 0 && b.data[len(b.data)-1]&byte((1<<(8-b.pos%8))-1) != 0 {
		return nil, errInvalidChunk
	}
	return ps, nil
}

// Decimal run flags (byte 2). Rounded runs kept twelve significant digits and
// decode as m*10^e with an inexact power for e < 0: one stored value could
// decode one ulp apart in runs with different exponents, which PromQL reads as
// a counter reset. They remain readable. New runs are exact: every value
// decodes to its original bits, or the run is written as Gorilla XOR.
const (
	promDecimalRounded uint8 = 0
	promDecimalExact   uint8 = 1
)

func promPow10(e int) float64 {
	if e < 0 {
		return math.Pow10(-e)
	}
	return math.Pow10(e)
}

// promDecimalValue decodes an exact-run mantissa; pow is promPow10(e). For
// |m| < 2^53 and |e| <= 22 both operands are exact, so the single IEEE
// operation returns the double nearest m×10^e, as strconv.ParseFloat does.
// Outside that range the encoder accepts only mantissas it verified.
func promDecimalValue(m int64, e int, pow float64) float64 {
	if e < 0 {
		return float64(m) / pow
	}
	return float64(m) * pow
}

// promDecimalMantissa rounds v to an integer mantissa below 2^53 at exponent e.
func promDecimalMantissa(v float64, e int, pow float64) (int64, bool) {
	f := v / pow
	if e < 0 {
		f = v * pow
	}
	f = math.Round(f)
	if !(f > -0x1p53 && f < 0x1p53) {
		return 0, false
	}
	return int64(f), true
}

// promDecimalExponent returns the exponent of the shortest decimal mantissa
// below 2^53 that decodes to v. A value with at most fifteen significant
// digits is found by the first pass (its 15-digit mantissa rounds to within
// 0.25 of an integer); sixteen digits cover the rest that fit 2^53.
func promDecimalExponent(v float64) (int, bool) {
	lg := int(math.Floor(math.Log10(math.Abs(v))))
	for digits := 15; digits <= 16; digits++ {
		e := lg - digits + 1
		if e < -308 || e > 308 {
			return 0, false
		}
		pow := promPow10(e)
		m, ok := promDecimalMantissa(v, e, pow)
		if !ok {
			return 0, false
		}
		for _, c := range [...]int64{m, m - 1, m + 1} {
			if c == 0 || promDecimalValue(c, e, pow) != v {
				continue
			}
			for c%10 == 0 {
				c /= 10
				e++
			}
			return e, true
		}
	}
	return 0, false
}

// promDecimalValues chooses one exponent and verified mantissas for an exact
// run. NaN, infinities, signed zero, subnormals and values without an exact
// mantissa below 2^53 at the run exponent fall back to XOR.
func promDecimalValues(ps []Point, values []int64) (int, bool) {
	exponent := 309
	for _, p := range ps {
		v := p.Value
		a := math.Abs(v)
		if math.IsNaN(v) || math.IsInf(v, 0) || v == 0 && math.Signbit(v) || a != 0 && a < 0x1p-1022 {
			return 0, false
		}
		if v == 0 {
			continue
		}
		e := 0
		if a >= 0x1p53 || math.Trunc(v) != v {
			var ok bool
			if e, ok = promDecimalExponent(v); !ok {
				return 0, false
			}
		}
		exponent = min(exponent, e)
	}
	if exponent == 309 {
		exponent = 0
	}
	pow := promPow10(exponent)
	for i, p := range ps {
		m, ok := promDecimalMantissa(p.Value, exponent, pow)
		if !ok || math.Float64bits(promDecimalValue(m, exponent, pow)) != math.Float64bits(p.Value) {
			return 0, false
		}
		values[i] = m
	}
	return exponent, true
}

// Zero runs remove the byte-per-sample floor for constant scrape intervals and
// counters. Nonzero deltas use unsigned zigzag + 1; overflow has an escape.
func appendPromInts(dst []byte, vs []int64) []byte {
	for i := 0; i < len(vs); {
		if vs[i] == 0 {
			j := i + 1
			for j < len(vs) && vs[j] == 0 {
				j++
			}
			dst = append(dst, 0)
			dst = binary.AppendUvarint(dst, uint64(j-i))
			i = j
			continue
		}
		u := uint64(vs[i])<<1 ^ uint64(vs[i]>>63)
		if u == math.MaxUint64 {
			dst = append(dst, 1, 0)
		} else {
			dst = binary.AppendUvarint(dst, u+1)
		}
		i++
	}
	return dst
}
func readPromIntsInto(data []byte, out []int64) ([]int64, []byte, error) {
	n := len(out)
	for i := 0; i < n; {
		u, k := binary.Uvarint(data)
		if k <= 0 {
			return nil, nil, errInvalidChunk
		}
		data = data[k:]
		if u == 0 {
			run, k := binary.Uvarint(data)
			if k <= 0 || run == 0 || run > uint64(n-i) {
				return nil, nil, errInvalidChunk
			}
			data = data[k:]
			i += int(run)
		} else {
			if u == 1 {
				if len(data) == 0 || data[0] != 0 {
					return nil, nil, errInvalidChunk
				}
				data = data[1:]
				out[i] = math.MinInt64
			} else {
				u--
				out[i] = int64(u>>1) ^ -int64(u&1)
			}
			i++
		}
	}
	return out, data, nil
}

func encodePromFloatRun(ps []Point, codec uint8) []byte {
	if codec == PromPacked {
		return encodePromPacked(ps)
	}
	if codec != PromDecimal {
		return encodePromGorilla(ps)
	}
	var values [promRunSamples]int64
	exponent, ok := promDecimalValues(ps, values[:])
	if !ok {
		return encodePromGorilla(ps)
	}
	return encodePromDecimal(ps, values[:len(ps)], exponent)
}

func encodePromDecimal(ps []Point, values []int64, exponent int) []byte {
	var ds [promRunSamples]int64
	dst := []byte{1, PromDecimal, promDecimalExact, byte(len(ps) - 1)}
	dst = binary.AppendVarint(dst, int64(exponent))
	var t, d int64
	for i, p := range ps {
		next := p.Timestamp
		dd := next - t - d
		ds[i] = dd
		d = next - t
		t = next
	}
	dst = appendPromInts(dst, ds[:len(ps)])
	var v, vd int64
	for i := range ps {
		next := values[i]
		ds[i] = next - v - vd
		vd = next - v
		v = next
	}
	return appendPromInts(dst, ds[:len(ps)])
}

func resizePromPoints(dst []Point, n int) []Point {
	if cap(dst) < n {
		return make([]Point, n)
	}
	return dst[:n]
}
func decodePromFloatRunInto(data []byte, dst []Point) ([]Point, error) {
	n, err := SampleCount(data)
	if err != nil {
		return nil, err
	}
	if data[1] == PromPacked {
		return decodePromPacked(data, n, dst)
	}
	if data[1] == PromGorilla {
		return decodePromGorilla(data, n, dst)
	}
	if data[1] != PromDecimal || data[2] > promDecimalExact {
		return nil, errInvalidChunk
	}
	exact := data[2] == promDecimalExact
	e, k := binary.Varint(data[4:])
	if k <= 0 || e < -308 || e > 308 {
		return nil, errInvalidChunk
	}
	data = data[4+k:]
	var ts, vs [promRunSamples]int64
	_, data, err = readPromIntsInto(data, ts[:n])
	if err == nil {
		_, data, err = readPromIntsInto(data, vs[:n])
	}
	if err != nil || len(data) != 0 {
		return nil, errInvalidChunk
	}
	out := resizePromPoints(dst, n)
	var t, d, v, vd int64
	limit := int64(1 << 62)
	scale := math.Pow10(int(e))
	divide := false
	if exact {
		limit = 1 << 53
		divide = e < 0
		scale = promPow10(int(e))
	}
	for i := range out {
		d += ts[i]
		t += d
		vd += vs[i]
		v += vd
		f := float64(v) * scale
		if divide {
			f = float64(v) / scale
		}
		if t < 0 || v <= -limit || v >= limit || math.IsInf(f, 0) || i > 0 && t <= out[i-1].Timestamp {
			return nil, errInvalidChunk
		}
		out[i] = Point{Timestamp: t, Value: f}
	}
	return out, nil
}
