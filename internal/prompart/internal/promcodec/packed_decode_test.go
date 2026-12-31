package promcodec

import (
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/prometheus/prometheus/model/value"
)

func TestPackedDecodeMatchesScalarReference(t *testing.T) {
	for _, step := range []int64{7, 1000, 9821} {
		for _, size := range []int{1, 2, 3, 32, 33, 127, 128} {
			for _, gap := range []bool{false, true} {
				points := make([]Point, size)
				start := int64(1728000000000)
				for i := range points {
					bits := math.Float64bits(float64(i%13) / 10)
					switch i {
					case 2:
						bits = 1 << 63
					case 6:
						bits = value.StaleNaN
					case 11:
						bits = 0x7ff8000000000042
					}
					points[i] = Point{Timestamp: start, Value: math.Float64frombits(bits)}
					start += step
					if gap && i%10 == 4 {
						start += 1 << 12
					}
				}
				ref, err := Decode(encodePromGorilla(points))
				if err != nil {
					t.Fatal(err)
				}
				// Force the packed XOR format even for the short cases where
				// the writer prefers a smaller decimal or Gorilla frame.
				wire := []byte{1, PromPacked, 8, byte(size - 1)}
				wire = binary.AppendUvarint(wire, uint64(points[0].Timestamp))
				if size > 1 {
					wire = binary.AppendUvarint(wire, uint64(points[1].Timestamp-points[0].Timestamp))
				}
				deltas := make([]int64, max(0, size-2))
				for i := range deltas {
					deltas[i] = points[i+2].Timestamp - 2*points[i+1].Timestamp + points[i].Timestamp
				}
				checkScalarBits(t, appendPromXORFrames(appendPromInts(wire, deltas), points), ref)
				wire[2] |= 1
				checkScalarBits(t, appendPromXORFrames(appendPromPackedInts(wire, deltas), points), ref)
			}
		}
	}
}

func TestPackedTimestampOverflow(t *testing.T) {
	for _, remainingDeltas := range [][]byte{{0, 1}, {0}} {
		flags := byte(8)
		if len(remainingDeltas) == 1 {
			flags |= 1
		}
		wire := []byte{1, PromPacked, flags, 2}
		wire = binary.AppendUvarint(wire, math.MaxInt64-1)
		wire = binary.AppendUvarint(wire, 1)
		wire = append(wire, remainingDeltas...)
		wire = appendPromXORFrames(wire, make([]Point, 3))
		if out, err := Decode(wire); out != nil || !errors.Is(err, errInvalidChunk) {
			t.Fatalf("timestamp overflow returned %v, %v", out, err)
		}
	}
}
