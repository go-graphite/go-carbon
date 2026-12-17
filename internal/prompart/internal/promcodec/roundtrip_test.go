package promcodec

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"math"
	"math/rand/v2"
	"testing"

	"github.com/prometheus/prometheus/model/value"
)

func TestProductionScalarFrames(t *testing.T) {
	const base = 1_728_000_000_000
	for _, tc := range []struct {
		name   string
		points []Point
		hex    [3]string
	}{
		{
			name: "exact decimal",
			points: []Point{{Timestamp: base + 2, Value: 115.528941864},
				{Timestamp: base + 501, Value: 115.53723058}, {Timestamp: base + 1503, Value: 115.53723058}},
			hex: [3]string{
				"010100020000019254d38002405ce1da2ef9d76100000000000001f3d6a7bbd2a737d7e1f700",
				"010201021185809ccdca649ef89bcdca64ef07d184fee0dc06b89d8ad9dc0698e7f307",
				"01040602118280cea6a532f303ef07d084fee0dc0698e7f30700",
			},
		},
		{
			name: "framed XOR",
			points: []Point{
				{Timestamp: base + 1, Value: 0.1},
				{Timestamp: base + 18, Value: math.Float64frombits(0x7ff8000000000042)},
				{Timestamp: base + 1041, Value: math.Float64frombits(value.StaleNaN)},
				{Timestamp: base + 9009, Value: math.Copysign(0, -1)},
				{Timestamp: base + 13007, Value: math.Inf(1)},
			},
			hex: [3]string{
				"010100040000019254d380013fb999999999999a0000000000000011c1ee020ccccccccccef8fba001000000000008f0000000000001b21c0fbffc000000000000ffffffffffffff83f5ffe0000000000000",
				"010100040000019254d380013fb999999999999a0000000000000011c1ee020ccccccccccef8fba001000000000008f0000000000001b21c0fbffc000000000000ffffffffffffff83f5ffe0000000000000",
				"010408048180cea6a53211dd0fc36c843e9a9999999999b93f3f0140419999999999d80010000000000083ffc000000000000fff80000000000000",
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for i, codec := range []uint8{PromGorilla, PromDecimal, PromPacked} {
				encoded, err := Encode(tc.points, codec)
				if err != nil || hex.EncodeToString(encoded) != tc.hex[i] {
					t.Fatalf("codec %d changed production bytes: %x, error %v", codec, encoded, err)
				}
				checkScalarBits(t, encoded, tc.points)
				for n := range encoded {
					if got, err := Decode(encoded[:n]); got != nil || err == nil {
						t.Fatalf("codec %d accepted truncation to %d bytes", codec, n)
					}
				}
				if got, err := Decode(append(encoded, 0)); got != nil || err == nil {
					t.Fatalf("codec %d accepted trailing byte", codec)
				}
			}
		})
	}
}

func TestScalarFrameLimits(t *testing.T) {
	for _, start := range []int64{math.MinInt64, -64, math.MaxInt64 - MaxSamples} {
		want := make([]Point, MaxSamples)
		bits := [...]uint64{0, 1 << 63, 1, 0x7ff8000000000001, value.StaleNaN, 0xfff0000000000000, 0x3fb999999999999a}
		for i := range want {
			want[i] = Point{Timestamp: start + int64(i), Value: math.Float64frombits(bits[i%len(bits)])}
		}
		encoded, err := Encode(want, PromPacked)
		if err != nil {
			t.Fatal(err)
		}
		checkScalarBits(t, encoded, want)
		encoded[3] = 255
		if got, err := Decode(encoded); got != nil || err == nil {
			t.Fatal("oversized scalar frame was accepted")
		}
	}
}

func checkScalarBits(t *testing.T, data []byte, want []Point) {
	t.Helper()
	got, err := Decode(data)
	if err != nil || len(got) != len(want) {
		t.Fatalf("scalar readback count %d, want %d, error %v", len(got), len(want), err)
	}
	for i, point := range want {
		if got[i].Timestamp != point.Timestamp || math.Float64bits(got[i].Value) != math.Float64bits(point.Value) {
			t.Fatalf("sample %d changed from (%d,%016x) to (%d,%016x)", i, point.Timestamp,
				math.Float64bits(point.Value), got[i].Timestamp, math.Float64bits(got[i].Value))
		}
	}
}

// Reconstruct the original single-point candidate loop with the same strict
// length comparisons. This catches changes to the chosen bytes on ties.
func referencePackedPoint(p Point) []byte {
	ps := []Point{p}
	if p.Timestamp < 0 {
		return encodePromGorilla(ps)
	}
	best := encodePromFloatRun(ps, PromDecimal)
	var values [1]int64
	if exponent, exact := promDecimalValues(ps, values[:]); exact {
		decimal := binary.AppendVarint([]byte{1, PromPacked, 0, 0}, int64(exponent))
		decimal = binary.AppendUvarint(decimal, uint64(p.Timestamp))
		decimal = binary.AppendVarint(decimal, values[0])
		if len(decimal) < len(best) {
			best = decimal
		}
	}
	xor := binary.AppendUvarint([]byte{1, PromPacked, 8, 0}, uint64(p.Timestamp))
	xor = appendPromXORFrames(xor, ps)
	if len(xor) < len(best) {
		best = xor
	}
	return best
}

func TestAppendPackedPointMatchesReference(t *testing.T) {
	check := func(p Point) {
		var scratch [32]byte
		got := AppendPackedPoint(scratch[:1], p)
		want := referencePackedPoint(p)
		if got[0] != 0 || !bytes.Equal(got[1:], want) {
			t.Fatalf("point (%d, %016x): got %x, want %x", p.Timestamp, math.Float64bits(p.Value), got[1:], want)
		}
		checkScalarBits(t, got[1:], []Point{p})
	}
	values := []float64{0, math.Copysign(0, -1), 1, -64, 63, 64, 127, 128, -16384, 0.1, 115.528941864,
		1e-300, 1e300, math.SmallestNonzeroFloat64, math.MaxFloat64, math.Inf(-1), math.Float64frombits(value.StaleNaN)}
	stamps := []int64{math.MinInt64, -1000, -1, 0, 1, 63, 64, 127, 128, 8191, 8192, 1_728_000_000_000,
		1<<49 - 1, 1 << 49, math.MaxInt64}
	for _, stamp := range stamps {
		for _, v := range values {
			check(Point{Timestamp: stamp, Value: v})
		}
	}
	rng := rand.New(rand.NewPCG(42, 17))
	for range 512 {
		check(Point{Timestamp: rng.Int64() >> rng.IntN(63), Value: math.Float64frombits(rng.Uint64())})
	}
}
