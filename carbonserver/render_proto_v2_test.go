package carbonserver

import (
	"bytes"
	"encoding/binary"
	"math"
	"math/rand/v2"
	"strings"
	"testing"
	"unsafe"

	protov2 "github.com/go-graphite/protocol/carbonapi_v2_pb"
)

func TestMarshalRenderProtoV2Differential(t *testing.T) {
	rng := rand.New(rand.NewPCG(0x5eed, 0xdecade))
	special := []float64{
		0, math.Copysign(0, -1), math.Inf(1), math.Inf(-1),
		math.SmallestNonzeroFloat64, -math.SmallestNonzeroFloat64,
		math.NaN(), math.Float64frombits(0xfff0000000000001),
	}
	times := []int64{0, 1, 127, 128, -1, math.MinInt32, math.MaxInt32, 1 << 31, 1 << 32, math.MaxInt64}
	names := []string{"", "series", strings.Repeat("測.é", 39), strings.Repeat("🌒", 4097)}
	sizes := []int{0, 1, 15, 16, 127, 128, 2047, 2048}

	for trial := range 190 {
		var series []response
		switch trial {
		case 0:
			// A top-level result with zero metrics.
		case 1:
			// A present zero-length message, plus all special float encodings.
			series = []response{{}, {Name: names[3], StartTime: -1, StopTime: 1 << 31, StepTime: 1<<32 + 128, Values: special}}
		default:
			n := rng.IntN(10) + 1
			if trial == 2 {
				n = 513
			}
			series = make([]response, n)
			for i := range series {
				values := make([]float64, sizes[rng.IntN(len(sizes))])
				for j := range values {
					values[j] = math.Float64frombits(rng.Uint64())
					if rng.IntN(3) == 0 {
						values[j] = special[rng.IntN(len(special))]
					}
				}
				series[i] = response{
					Name:      names[rng.IntN(len(names))],
					StartTime: times[rng.IntN(len(times))],
					StopTime:  int64(rng.Uint64()),
					StepTime:  times[rng.IntN(len(times))],
					Values:    values,
				}
			}
		}

		var reference protov2.MultiFetchResponse
		wireSize := 0
		for i := range series {
			metric := series[i].proto2()
			reference.Metrics = append(reference.Metrics, metric)
			size := renderProtoV2MetricSize(&series[i])
			if want := metric.SizeVT(); size != want {
				t.Fatalf("trial %d metric %d: metric size %d, want %d", trial, i, size, want)
			}
			wireSize += renderProtoV2DelimitedSize(size)
		}
		want, err := reference.MarshalVT()
		if err != nil {
			t.Fatal(err)
		}
		if wireSize != len(want) {
			t.Fatalf("trial %d: wire size %d, want %d", trial, wireSize, len(want))
		}
		got := marshalRenderProtoV2(series, wireSize)
		if !bytes.Equal(got, want) {
			t.Fatalf("trial %d: wire bytes differ from MarshalVT", trial)
		}

		var decoded protov2.MultiFetchResponse
		if err := decoded.UnmarshalVT(got); err != nil {
			t.Fatalf("trial %d: decode: %v", trial, err)
		}
		if len(decoded.Metrics) != len(series) {
			t.Fatalf("trial %d: decoded %d metrics, want %d", trial, len(decoded.Metrics), len(series))
		}
		for i, metric := range decoded.Metrics {
			r := &series[i]
			if metric.Name != r.Name || metric.StartTime != int32(r.StartTime) ||
				metric.StopTime != int32(r.StopTime) || metric.StepTime != int32(r.StepTime) ||
				len(metric.Values) != len(r.Values) || len(metric.IsAbsent) != len(r.Values) {
				t.Fatalf("trial %d metric %d: decoded metadata differs", trial, i)
			}
			for j, v := range r.Values {
				missing := math.IsNaN(v)
				if missing {
					v = 0
				}
				if math.Float64bits(metric.Values[j]) != math.Float64bits(v) || metric.IsAbsent[j] != missing {
					t.Fatalf("trial %d metric %d point %d: decoded value or absence differs", trial, i, j)
				}
			}
		}
	}
}

func TestWriteRenderProtoV2Values(t *testing.T) {
	values := []float64{
		math.NaN(), math.Inf(-1), math.Copysign(0, -1), math.SmallestNonzeroFloat64,
		math.Float64frombits(0xfff0000000000001),
	}
	packed := make([]byte, len(values)*8)
	absent := make([]byte, len(values))
	writeRenderProtoV2Values(values, packed, absent)
	if !bytes.Equal(absent, []byte{1, 0, 0, 0, 1}) {
		t.Fatalf("absence bytes %v", absent)
	}
	wantBits := []uint64{0, 0xfff0000000000000, 1 << 63, 1, 0}
	for i, want := range wantBits {
		if got := binary.LittleEndian.Uint64(packed[i*8:]); got != want {
			t.Fatalf("point %d: got bits %016x, want %016x", i, got, want)
		}
	}
}

func TestMarshalRenderProtoV2AbsentBlocks(t *testing.T) {
	const n = renderProtoV2BlockPoints
	values := make([]float64, 3*n+1)
	for i := range values {
		values[i] = math.NaN()
	}
	values[n] = math.Copysign(0, -1)
	values[2*n-1] = math.Inf(1)
	values[3*n] = math.Float64frombits(0xfff0000000000001)
	series := []response{
		{Name: "short", Values: []float64{1}},
		{Name: "blocks", Values: values},
	}
	expected := protov2.MultiFetchResponse{}
	size := 0
	for i := range series {
		metric := series[i].proto2()
		expected.Metrics = append(expected.Metrics, metric)
		size += renderProtoV2DelimitedSize(metric.SizeVT())
	}
	want, err := expected.MarshalVT()
	if err != nil {
		t.Fatal(err)
	}
	if got := marshalRenderProtoV2(series, size); !bytes.Equal(got, want) {
		t.Fatal("wire bytes differ for complete gaps, mixed blocks and a partial tail")
	}
}

func TestWriteRenderProtoV2ValuesRandomized(t *testing.T) {
	const (
		trials   = 1_000_000
		maxLen   = 4096
		exponent = uint64(0x7ff0000000000000)
		mantissa = uint64(0x000fffffffffffff)
	)
	rng := rand.New(rand.NewPCG(0x2d165b, 0x761f86))
	special := []uint64{0, 1 << 63, exponent, 1<<63 | exponent, 1, 1<<63 | 1}
	values := make([]float64, maxLen)
	got, want := make([]byte, 9*maxLen+1), make([]byte, 9*maxLen+1)
	littleEndian := binary.NativeEndian.Uint16([]byte{1, 0}) == 1
	for trial := range trials {
		// Exercise every length, with longer random slices interspersed
		// among the short ones for the remainder of the differential.
		n := rng.IntN(65)
		if trial <= maxLen {
			n = trial
		} else if trial%8 == 0 {
			n = rng.IntN(maxLen + 1)
		}
		pattern := rng.IntN(4)
		for i := range n {
			bits := rng.Uint64()
			absent := pattern == 1 || pattern == 2 && i%2 == 0 || pattern == 3 && bits&3 == 0
			switch {
			case absent:
				// Generate both signs and quiet and signaling payloads.
				bits = (bits & (1<<63 | mantissa)) | exponent
				if bits&mantissa == 0 {
					bits |= 1
				}
			case bits>>60 == 0:
				bits = special[bits%uint64(len(special))]
			case bits&exponent == exponent && bits&mantissa != 0:
				bits &^= 1 << 52
			}
			values[i] = math.Float64frombits(bits)
		}

		// Protobuf tags and lengths can leave the fixed64 field unaligned.
		offset := trial & 1
		gotBytes, wantBytes := got[offset:offset+9*n], want[offset:offset+9*n]
		clear(gotBytes)
		clear(wantBytes)
		writeRenderProtoV2Values(values[:n], gotBytes[:8*n], gotBytes[8*n:])
		writeOriginalRenderProtoV2Values(values[:n], wantBytes[:8*n], wantBytes[8*n:], littleEndian && trial&2 == 0)
		if !bytes.Equal(gotBytes[8*n:], wantBytes[8*n:]) {
			t.Fatalf("trial %d, length %d, pattern %d: absence bytes differ", trial, n, pattern)
		}
		if !bytes.Equal(gotBytes[:8*n], wantBytes[:8*n]) {
			t.Fatalf("trial %d, length %d, pattern %d: fixed64 bytes differ", trial, n, pattern)
		}
	}
	t.Logf("%d randomized value slices matched the original encoder", trials)
}

// writeOriginalRenderProtoV2Values is the original encoder, including its portable path.
func writeOriginalRenderProtoV2Values(values []float64, packed, absent []byte, littleEndian bool) {
	if littleEndian {
		// Fixed64 protobuf fields have the same byte order as native float64
		// on little-endian hosts. Only the copy is patched for absent points.
		copy(packed, unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(values))), len(packed)))
		for i, v := range values {
			if math.IsNaN(v) {
				binary.LittleEndian.PutUint64(packed[i*8:], 0)
				absent[i] = 1
			}
		}
		return
	}
	for i, v := range values {
		if math.IsNaN(v) {
			v = 0
			absent[i] = 1
		}
		binary.LittleEndian.PutUint64(packed[i*8:], math.Float64bits(v))
	}
}
