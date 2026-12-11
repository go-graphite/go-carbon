package partsformat

import (
	"encoding/binary"
	"encoding/hex"
	"testing"
)

func TestGCP3KeyGolden(t *testing.T) {
	const golden = "474350030000000e6578616d706c652f63656c6c2d3308ac7ffffffffffffff9010203040000000000000000000000000000000e6578616d706c652e6d657472696300000000800000000000000100000002"
	name := ID("example.metric")
	want := Key{Group: "example/cell-3", VShard: 2220, Partition: -7, Part: PartID{1, 2, 3, 4}, Metric: name, BlockStart: 1, Ordinal: 2}
	raw, err := Encode(want)
	if err != nil || hex.EncodeToString(raw) != golden {
		t.Fatalf("encoded key %x: %v", raw, err)
	}
	if got, err := Decode(raw); err != nil || got != want {
		t.Fatalf("decoded key %+v: %v", got, err)
	}
	for n := range raw {
		if _, err := Decode(raw[:n]); err == nil {
			t.Fatalf("accepted truncated key of length %d", n)
		}
	}
	if _, err := Decode(append(raw, 0)); err == nil {
		t.Fatal("accepted trailing key byte")
	}
	for _, mutate := range []func([]byte){
		func(b []byte) { b[3]++ },
		func(b []byte) { binary.BigEndian.PutUint32(b[4:8], ^uint32(0)) },
		func(b []byte) { b[23] ^= 1 }, // Routed shard byte.
		func(b []byte) { binary.BigEndian.PutUint32(b[48:52], ^uint32(0)) },
	} {
		b, err := hex.DecodeString(golden)
		if err != nil {
			t.Fatal(err)
		}
		mutate(b)
		if _, err := Decode(b); err == nil {
			t.Fatalf("accepted invalid key %x", b)
		}
	}
}
