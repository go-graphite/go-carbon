// Package histogramwire encodes Prometheus remote-write Histogram messages
// while retaining the exact bits of zero and NaN fields.
package histogramwire

import (
	"encoding/binary"
	"fmt"
	"math"
	"slices"

	"github.com/prometheus/prometheus/model/histogram"
	"google.golang.org/protobuf/encoding/protowire"
)

type Histogram struct {
	Timestamp int64
	Int       *histogram.Histogram
	Float     *histogram.FloatHistogram
}

func vint(b []byte, n protowire.Number, v uint64) []byte {
	b = protowire.AppendTag(b, n, protowire.VarintType)
	return protowire.AppendVarint(b, v)
}
func fixed(b []byte, n protowire.Number, v float64) []byte {
	b = protowire.AppendTag(b, n, protowire.Fixed64Type)
	return protowire.AppendFixed64(b, math.Float64bits(v))
}
func msg(b []byte, n protowire.Number, v []byte) []byte {
	b = protowire.AppendTag(b, n, protowire.BytesType)
	return protowire.AppendBytes(b, v)
}
func spans(b []byte, n protowire.Number, ss []histogram.Span) []byte {
	for _, s := range ss {
		v := vint(nil, 1, protowire.EncodeZigZag(int64(s.Offset)))
		v = vint(v, 2, uint64(s.Length))
		b = msg(b, n, v)
	}
	return b
}
func ints(b []byte, n protowire.Number, vs []int64) []byte {
	if len(vs) == 0 {
		return b
	}
	var v []byte
	for _, x := range vs {
		v = protowire.AppendVarint(v, protowire.EncodeZigZag(x))
	}
	return msg(b, n, v)
}
func floats(b []byte, n protowire.Number, vs []float64) []byte {
	if len(vs) == 0 {
		return b
	}
	var v []byte
	for _, x := range vs {
		v = binary.LittleEndian.AppendUint64(v, math.Float64bits(x))
	}
	return msg(b, n, v)
}
func (h *Histogram) Marshal() ([]byte, error) {
	if (h.Int == nil) == (h.Float == nil) {
		return nil, fmt.Errorf("histogram must have exactly one count type")
	}
	var b []byte
	var schema int32
	var sum, threshold float64
	var hint histogram.CounterResetHint
	var pos, neg []histogram.Span
	var custom []float64
	if h.Float != nil {
		v := h.Float
		b = fixed(b, 2, v.Count)
		b = fixed(b, 7, v.ZeroCount)
		b = floats(b, 10, v.NegativeBuckets)
		b = floats(b, 13, v.PositiveBuckets)
		schema, sum, threshold, hint, pos, neg, custom = v.Schema, v.Sum, v.ZeroThreshold, v.CounterResetHint, v.PositiveSpans, v.NegativeSpans, v.CustomValues
	} else {
		v := h.Int
		b = vint(b, 1, v.Count)
		b = vint(b, 6, v.ZeroCount)
		b = ints(b, 9, v.NegativeBuckets)
		b = ints(b, 12, v.PositiveBuckets)
		schema, sum, threshold, hint, pos, neg, custom = v.Schema, v.Sum, v.ZeroThreshold, v.CounterResetHint, v.PositiveSpans, v.NegativeSpans, v.CustomValues
	}
	b = fixed(b, 3, sum)
	b = vint(b, 4, protowire.EncodeZigZag(int64(schema)))
	b = fixed(b, 5, threshold)
	b = spans(b, 8, neg)
	b = spans(b, 11, pos)
	b = vint(b, 14, uint64(hint))
	b = vint(b, 15, uint64(h.Timestamp))
	b = floats(b, 16, custom)
	return b, nil
}
func walk(b []byte, fn func(protowire.Number, protowire.Type, []byte, uint64) error) error {
	for len(b) > 0 {
		n, t, k := protowire.ConsumeTag(b)
		if k < 0 {
			return protowire.ParseError(k)
		}
		b = b[k:]
		var p []byte
		var v uint64
		switch t {
		case protowire.BytesType:
			p, k = protowire.ConsumeBytes(b)
		case protowire.VarintType:
			v, k = protowire.ConsumeVarint(b)
		case protowire.Fixed64Type:
			v, k = protowire.ConsumeFixed64(b)
		default:
			k = protowire.ConsumeFieldValue(n, t, b)
		}
		if k < 0 {
			return protowire.ParseError(k)
		}
		if err := fn(n, t, p, v); err != nil {
			return err
		}
		b = b[k:]
	}
	return nil
}

func (h *Histogram) Unmarshal(b []byte) error {
	var timestamp int64
	var ih histogram.Histogram
	var fh histogram.FloatHistogram
	var countField, zeroField protowire.Number
	err := walk(b, func(n protowire.Number, t protowire.Type, p []byte, v uint64) error {
		expected := protowire.VarintType
		switch n {
		case 2, 3, 5, 7:
			expected = protowire.Fixed64Type
		case 8, 11:
			expected = protowire.BytesType
		case 9, 12:
			if t == protowire.BytesType {
				expected = t
			}
		case 10, 13, 16:
			expected = protowire.Fixed64Type
			if t == protowire.BytesType {
				expected = t
			}
		default:
			if n < 1 || n > 16 {
				return nil
			}
		}
		if t != expected {
			return fmt.Errorf("histogram: invalid field %d", n)
		}
		switch n {
		case 1, 2:
			if countField != 0 {
				return fmt.Errorf("histogram: repeated count")
			}
			countField = n
			if n == 1 {
				ih.Count = v
			} else {
				fh.Count = math.Float64frombits(v)
			}
		case 3:
			ih.Sum = math.Float64frombits(v)
		case 4:
			if v > math.MaxUint32 {
				return fmt.Errorf("histogram: invalid schema")
			}
			ih.Schema = int32(protowire.DecodeZigZag(v))
		case 5:
			ih.ZeroThreshold = math.Float64frombits(v)
		case 6, 7:
			if zeroField != 0 {
				return fmt.Errorf("histogram: repeated zero count")
			}
			zeroField = n
			if n == 6 {
				ih.ZeroCount = v
			} else {
				fh.ZeroCount = math.Float64frombits(v)
			}
		case 8, 11:
			var s histogram.Span
			if err := walk(p, func(n protowire.Number, t protowire.Type, _ []byte, v uint64) error {
				if n == 1 || n == 2 {
					if t != protowire.VarintType || v > math.MaxUint32 {
						return fmt.Errorf("histogram: invalid span")
					}
					if n == 1 {
						s.Offset = int32(protowire.DecodeZigZag(v))
					} else {
						s.Length = uint32(v)
					}
				}
				return nil
			}); err != nil {
				return err
			}
			if n == 8 {
				ih.NegativeSpans = append(ih.NegativeSpans, s)
			} else {
				ih.PositiveSpans = append(ih.PositiveSpans, s)
			}
		case 9, 12:
			var vs []int64
			if t == protowire.VarintType {
				vs = append(vs, protowire.DecodeZigZag(v))
			} else {
				for len(p) > 0 {
					x, k := protowire.ConsumeVarint(p)
					if k < 0 {
						return protowire.ParseError(k)
					}
					p = p[k:]
					vs = append(vs, protowire.DecodeZigZag(x))
				}
			}
			if n == 9 {
				ih.NegativeBuckets = append(ih.NegativeBuckets, vs...)
			} else {
				ih.PositiveBuckets = append(ih.PositiveBuckets, vs...)
			}
		case 10, 13, 16:
			var vs []float64
			if t == protowire.Fixed64Type {
				vs = append(vs, math.Float64frombits(v))
			} else {
				if len(p)%8 != 0 {
					return fmt.Errorf("histogram: invalid counts")
				}
				for len(p) > 0 {
					vs = append(vs, math.Float64frombits(binary.LittleEndian.Uint64(p)))
					p = p[8:]
				}
			}
			switch n {
			case 10:
				fh.NegativeBuckets = append(fh.NegativeBuckets, vs...)
			case 13:
				fh.PositiveBuckets = append(fh.PositiveBuckets, vs...)
			case 16:
				ih.CustomValues = append(ih.CustomValues, vs...)
			}
		case 14:
			if v > 3 {
				return fmt.Errorf("histogram: invalid reset hint")
			}
			ih.CounterResetHint = histogram.CounterResetHint(v)
		case 15:
			timestamp = int64(v)
		}
		return nil
	})
	if err != nil {
		return err
	}
	if countField == 0 || zeroField != 0 && zeroField != countField+5 ||
		countField == 1 && len(fh.PositiveBuckets)+len(fh.NegativeBuckets) != 0 ||
		countField == 2 && len(ih.PositiveBuckets)+len(ih.NegativeBuckets) != 0 {
		return fmt.Errorf("histogram: inconsistent count types")
	}
	if countField == 2 {
		fh.Schema, fh.Sum, fh.ZeroThreshold, fh.CounterResetHint, fh.PositiveSpans, fh.NegativeSpans, fh.CustomValues = ih.Schema, ih.Sum, ih.ZeroThreshold, ih.CounterResetHint, ih.PositiveSpans, ih.NegativeSpans, ih.CustomValues
		if !matchSpans(fh.PositiveSpans, len(fh.PositiveBuckets)) || !matchSpans(fh.NegativeSpans, len(fh.NegativeBuckets)) {
			return fmt.Errorf("histogram: span lengths differ from bucket count")
		}
		*h = Histogram{Timestamp: timestamp, Float: &fh}
	} else {
		if !matchSpans(ih.PositiveSpans, len(ih.PositiveBuckets)) || !matchSpans(ih.NegativeSpans, len(ih.NegativeBuckets)) {
			return fmt.Errorf("histogram: span lengths differ from bucket count")
		}
		*h = Histogram{Timestamp: timestamp, Int: &ih}
	}
	return nil
}

func matchSpans(spans []histogram.Span, buckets int) bool {
	remaining := uint64(buckets)
	for _, span := range spans {
		if uint64(span.Length) > remaining {
			return false
		}
		remaining -= uint64(span.Length)
	}
	return remaining == 0
}

// Equal compares the TSDB sample fields, including exact floating-point bits.
func (h Histogram) Equal(other Histogram) bool {
	if h.Timestamp != other.Timestamp {
		return false
	}
	if h.Int != nil && other.Int != nil {
		a, b := h.Int, other.Int
		return a.Schema == b.Schema && a.CounterResetHint == b.CounterResetHint &&
			a.Count == b.Count && a.ZeroCount == b.ZeroCount &&
			equalFloat(a.Sum, b.Sum) && equalFloat(a.ZeroThreshold, b.ZeroThreshold) &&
			slices.Equal(a.PositiveSpans, b.PositiveSpans) && slices.Equal(a.NegativeSpans, b.NegativeSpans) &&
			slices.Equal(a.PositiveBuckets, b.PositiveBuckets) && slices.Equal(a.NegativeBuckets, b.NegativeBuckets) &&
			slices.EqualFunc(a.CustomValues, b.CustomValues, equalFloat)
	}
	if h.Float != nil && other.Float != nil {
		a, b := h.Float, other.Float
		return a.Schema == b.Schema && a.CounterResetHint == b.CounterResetHint &&
			equalFloat(a.Count, b.Count) && equalFloat(a.ZeroCount, b.ZeroCount) &&
			equalFloat(a.Sum, b.Sum) && equalFloat(a.ZeroThreshold, b.ZeroThreshold) &&
			slices.Equal(a.PositiveSpans, b.PositiveSpans) && slices.Equal(a.NegativeSpans, b.NegativeSpans) &&
			slices.EqualFunc(a.PositiveBuckets, b.PositiveBuckets, equalFloat) &&
			slices.EqualFunc(a.NegativeBuckets, b.NegativeBuckets, equalFloat) &&
			slices.EqualFunc(a.CustomValues, b.CustomValues, equalFloat)
	}
	return false
}

func equalFloat(a, b float64) bool {
	return math.Float64bits(a) == math.Float64bits(b)
}
