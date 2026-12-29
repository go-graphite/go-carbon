package v2core

import (
	"bytes"
	"math"
	"reflect"
	"testing"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
)

func TestPackedRollupMetadataCompact(t *testing.T) {
	const timeNS = 1_000_000_000
	for _, want := range []RollupMetadata{
		{
			Version:    4,
			ID:         PackID(1, 21, 100),
			Frontier:   sealrollup.Frontier{MaxTime: 1798500000, Order: 987650, Policy: [32]byte{0x42, 0x80}},
			LastUpdate: 1798500010*timeNS + 17,
			Revision:   21,
		},
		{
			Version:       4,
			ID:            PackID(maxPackedGroups-1, 4095, math.MaxUint32),
			Frontier:      sealrollup.Frontier{MaxTime: math.MinInt64 + 9, Order: math.MaxUint64, Policy: [32]byte{0x51}},
			LastUpdate:    math.MaxInt64 - 17,
			Revision:      math.MaxUint64,
			ResetOrder:    math.MaxUint64 - 5,
			BaselineOrder: math.MaxUint64 - 6,
			Expired:       true,
		},
	} {
		compact := appendRollupMetadataSlim(nil, want)
		if compact[3] != rollupMetadataCompact {
			t.Fatalf("packed ID %#x wrote encoding %d", want.ID, compact[3])
		}
		old := AppendRollupMetadata(nil, want)
		old[3] = 6 // fixed-width slim encoding used before compact envelopes
		if want.ID == PackID(1, 21, 100) && len(compact) >= len(old) {
			t.Fatalf("compact encoding used %d bytes, old encoding used %d", len(compact), len(old))
		}
		for _, data := range [][]byte{compact, old} {
			got, slim, err := decodeRollupMetadataHeader(data)
			if err != nil || !slim || !reflect.DeepEqual(got, want) {
				t.Fatalf("encoding %d decoded %+v, slim=%v, error=%v, want %+v", data[3], got, slim, err, want)
			}
		}
		for n := range len(compact) {
			if _, _, err := decodeRollupMetadataHeader(compact[:n]); err == nil {
				t.Fatalf("accepted compact envelope truncated to %d bytes", n)
			}
		}
		if _, _, err := decodeRollupMetadataHeader(append(bytes.Clone(compact), 0)); err == nil {
			t.Fatal("accepted a compact envelope with trailing bytes")
		}
	}
}
