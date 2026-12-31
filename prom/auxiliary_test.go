package prom

import (
	"bytes"
	"encoding/hex"
	"math"
	"testing"
)

func TestAuxiliaryWriteRequestWire(t *testing.T) {
	// WriteRequest fields 1 and 3. The timeseries has one label and one
	// exemplar with a label, fixed64 -0 and timestamp 7.
	wire, err := hex.DecodeString("0a1f0a070a0178120279301a140a070a01741202763111000000000000008018071a0b08011201782201682a0175")
	if err != nil {
		t.Fatal(err)
	}
	batch := AuxiliaryBatch{
		Series: []ExemplarSeries{{
			Labels: []Label{{Name: "x", Value: "y0"}},
			Exemplars: []Exemplar{{
				Labels: []Label{{Name: "t", Value: "v1"}}, Value: math.Copysign(0, -1), Timestamp: 7,
			}},
		}},
		Metadata: []MetricMetadata{{Type: 1, MetricFamilyName: "x", Help: "h", Unit: "u"}},
	}
	if got := AppendAuxiliary(nil, batch); !bytes.Equal(got, wire) {
		t.Fatalf("wire = %x, want %x", got, wire)
	}
	got, err := DecodeAuxiliary(wire)
	if err != nil || !bytes.Equal(AppendAuxiliary(nil, got), wire) {
		t.Fatalf("decode = %+v, %v", got, err)
	}
	if _, err := DecodeAuxiliary(wire[:len(wire)-1]); err == nil {
		t.Fatal("accepted truncated data")
	}
	if _, err := DecodeAuxiliaryRequest([]byte(`{"version":1,"tenant":"example","Matchers":[[{"Name":"job","Type":"=~","Value":"["}]]}`)); err == nil {
		t.Fatal("accepted invalid matcher")
	}
}
