package chunkstore

import (
	"math"
	"reflect"
	"testing"
)

// spec: The chunk header decoder returns 0 chunk values by value, filling a caller-owned chunk instead.
func TestPerfChunkHeaderAvoidsStackCopy(t *testing.T) {
	signature := reflect.TypeOf(decodeChunkHeader)
	if signature.NumIn() != 2 || signature.In(1) != reflect.TypeFor[*chunk]() || signature.NumOut() != 2 || signature.Out(0).Kind() != reflect.Int {
		t.Fatalf("chunk header decoder uses a by-value chunk: %v", signature)
	}
}

// spec: A canonical proof of 128 scalar points performs 0 heap allocations for the uncompressed run.
func TestPerfCanonicalScalarRunAllocations(t *testing.T) {
	points := make([]Point, 128)
	for index := range points {
		points[index] = Point{Timestamp: 1700000040 + int64(60*index), Value: float64(42 + index)}
	}
	encoded, err := EncodeSealedPoints(points, 60)
	if err != nil {
		t.Fatal(err)
	}
	if allocations := leastAllocsPerRun(10, func() {
		first, last, count, known := CanonicalSealedRun(encoded, 60)
		if !known || first != points[0].Timestamp || last != points[127].Timestamp || count != 128 {
			t.Fatal("scalar proof did not cover all 128 points")
		}
	}); allocations != 0 {
		t.Fatalf("scalar proof allocated %g times", allocations)
	}
}

// spec: Adaptive sealed encoding fits 512 points drawn from 4 non-integer values in fewer than 80 bytes and preserves their exact bits.
func TestPerfAdaptiveSealedFloatSize(t *testing.T) {
	points := make([]Point, 512)
	values := [...]uint64{0x3fb999999999989a, 0x402443a4374eddbb, 0x3de99108cc913ed3, 0xbfc5555555554645}
	for index := range points {
		points[index] = Point{Timestamp: 1700000040 + int64(60*index), Value: math.Float64frombits(values[index%len(values)])}
	}
	encoded, err := EncodeSealedPointsFloatMin(points, 60)
	if err != nil || len(encoded) >= 80 {
		t.Fatalf("adaptive float frame is %d bytes: %v", len(encoded), err)
	}
	decoded, err := DecodeSealedPoints(encoded)
	if err != nil {
		t.Fatal(err)
	}
	assertFloatPoints(t, points, decoded)
}

// spec: Encoding a sealed run of 128 equal integer values allocates at most 2 times.
func TestPerfSealedIntegerRunFastPath(t *testing.T) {
	points := sealedEncodeFixture("constant", 128, 1)
	if allocations := leastAllocsPerRun(10, func() {
		if _, err := EncodeSealedPoints(points, 60); err != nil {
			t.Fatal(err)
		}
	}); allocations > 2 {
		t.Fatalf("sealed integer run allocated %g times", allocations)
	}
}

// spec: Decoding an exact 128-point block uses 0 warm heap allocations and encoding it allocates only its result.
func TestPerfExactBlockAllocations(t *testing.T) {
	if raceDetector {
		t.Skip("the race detector changes heap allocation counts")
	}
	var input, output chunk
	for slot := range 128 {
		input.set(slot, Point{Timestamp: 1700000040 + int64(slot)*60, Value: math.Sin(float64(slot))})
	}
	encoded := encodeExactChunk(&input)
	if allocations := leastAllocsPerRun(20, func() {
		if err := decodeChunk(encoded, &output); err != nil || output != input {
			t.Fatalf("exact decode did not preserve the block: %v", err)
		}
	}); allocations != 0 {
		t.Fatalf("exact decode allocated %g times", allocations)
	}
	if allocations := leastAllocsPerRun(20, func() {
		if len(encodeExactChunk(&input)) != len(encoded) {
			t.Fatal("unstable encoded size")
		}
	}); allocations != 1 {
		t.Fatalf("exact encode allocated %g times, want 1 result allocation", allocations)
	}
}

// spec: A warm transfer receipt encoder allocates 0 times for the same proof, excluding construction of the proof.
func TestPerfTransferReceiptEncoderAllocations(t *testing.T) {
	if raceDetector {
		t.Skip("the race detector changes heap allocation counts")
	}
	var encoder transferProofEncoder
	proof := TransferProof{Source: TransferVersion{Name: "receipt.metric", ID: 1, Generation: 1}, Counts: []int{17}}
	if allocations := leastAllocsPerRun(20, func() {
		if _, err := encoder.digest(&proof); err != nil {
			t.Fatal(err)
		}
	}); allocations != 0 {
		t.Fatalf("warm receipt encoding allocated %g times", allocations)
	}
}
