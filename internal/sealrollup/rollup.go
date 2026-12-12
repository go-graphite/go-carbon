package sealrollup

import "math"

// Sample preserves occupied NaNs and signed zeros at the archive boundary.
type Sample struct {
	Time int64
	Bits uint64
}

func aggregateBits(method Method, values []Sample) uint64 {
	switch method {
	case Average, Sum:
		var result float64
		for _, v := range values {
			result += math.Float64frombits(v.Bits)
		}
		if math.IsNaN(result) {
			return sumNaNBits(values)
		}
		if method == Average {
			result /= float64(len(values))
		}
		return math.Float64bits(result)
	case First:
		return values[0].Bits
	case Last:
		return values[len(values)-1].Bits
	case Min, Max:
		result := values[0].Bits
		for _, v := range values[1:] {
			x, y := math.Float64frombits(v.Bits), math.Float64frombits(result)
			if method == Min && x < y || method == Max && x > y {
				result = v.Bits
			}
		}
		return result
	}
	panic("unvalidated aggregation method")
}

// Match classic Whisper's amd64 sum on every architecture. The accumulator
// keeps its first NaN, quieting a signaling input, or gets the negative
// default NaN when opposite infinities meet before any NaN input.
func sumNaNBits(values []Sample) uint64 {
	var acc float64
	for _, v := range values {
		x := math.Float64frombits(v.Bits)
		if math.IsNaN(x) {
			return v.Bits | 1<<51
		}
		if acc += x; math.IsNaN(acc) {
			break
		}
	}
	return 0xfff8000000000000
}
