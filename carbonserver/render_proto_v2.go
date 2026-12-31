package carbonserver

import (
	"encoding/binary"
	"math"
	"unsafe"

	"google.golang.org/protobuf/encoding/protowire"
)

func renderProtoV2DelimitedSize(n int) int {
	return 1 + protowire.SizeBytes(n)
}

func renderProtoV2MetricSize(r *response) int {
	size := 0
	if len(r.Name) != 0 {
		size += renderProtoV2DelimitedSize(len(r.Name))
	}
	for _, v := range [...]int32{int32(r.StartTime), int32(r.StopTime), int32(r.StepTime)} {
		if v != 0 {
			size += 1 + protowire.SizeVarint(uint64(v))
		}
	}
	if n := len(r.Values); n != 0 {
		size += renderProtoV2DelimitedSize(n*8) + renderProtoV2DelimitedSize(n)
	}
	return size
}

// marshalRenderProtoV2 writes the same field order and packed representation as
// MultiFetchResponse.MarshalVT. wireSize includes the enclosing metrics fields.
func marshalRenderProtoV2(metrics []response, wireSize int) []byte {
	out := make([]byte, 0, wireSize)
	for i := range metrics {
		r := &metrics[i]
		out = append(out, 0x0a) // MultiFetchResponse.metrics (field 1)
		out = protowire.AppendVarint(out, uint64(renderProtoV2MetricSize(r)))
		if len(r.Name) != 0 {
			out = append(out, 0x0a) // name (field 1)
			out = protowire.AppendString(out, r.Name)
		}
		// startTime, stopTime, stepTime (fields 2–4) are signed int32 varints.
		for j, v := range [...]int32{int32(r.StartTime), int32(r.StopTime), int32(r.StepTime)} {
			if v != 0 {
				out = append(out, byte(2+j)<<3)
				out = protowire.AppendVarint(out, uint64(v))
			}
		}
		if n := len(r.Values); n != 0 {
			out = append(out, 0x2a) // packed values (field 5)
			out = protowire.AppendVarint(out, uint64(n*8))
			start := len(out)
			out = out[:start+n*8]
			packed := out[start:]
			out = append(out, 0x32) // packed isAbsent (field 6)
			out = protowire.AppendVarint(out, uint64(n))
			start = len(out)
			out = out[:start+n]
			writeRenderProtoV2Values(r.Values, packed, out[start:])
		}
	}
	return out
}

// Both output slices are freshly zeroed. Leave the fixed64 zero for NaNs
// and the absence byte zero for present values.
func writeRenderProtoV2Values(values []float64, packed, absent []byte) {
	// Group the packed bytes into fixed64 slots with byte alignment.
	slots := unsafe.Slice((*[8]byte)(unsafe.Pointer(unsafe.SliceData(packed))), len(packed)/8)[:len(values)]
	absent = absent[:len(values)]
	for i, v := range values {
		if math.IsNaN(v) {
			absent[i] = 1
		} else {
			binary.LittleEndian.PutUint64(slots[i][:], math.Float64bits(v))
		}
	}
}
