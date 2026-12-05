package cache

import (
	"bytes"
	"math"
	"testing"

	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/receiver/stream/codec"
)

func TestStreamDictionaryAliasReplay(t *testing.T) {
	const metric = "stream.alias.replay"
	plain, stream := New(), New()
	plain.SetMaxSize(0)
	stream.SetMaxSize(0)
	name := []byte(metric)
	owner := stream.ResolveStreamName(name).(*StreamSeries)
	alias := &StreamSeries{name: owner.name, cache: stream, hash: owner.hash}

	const flags = codec.FlagZstd
	encoder, err := codec.NewEncoder(codec.Options{Flags: flags})
	if err != nil {
		t.Fatal(err)
	}
	defer encoder.Close()
	decoder, err := codec.NewDecoder(codec.Options{Flags: flags})
	if err != nil {
		t.Fatal(err)
	}
	defer decoder.Close()
	decoder.SetNameResolver(func([]byte) any { return alias })

	var ownerSlot any = owner
	stream.AddStreamPoint(name, 1, 0, &ownerSlot)
	plain.AddPoint(name, 1, 0)
	valueBits := []uint64{0x8000000000000000, 0x7ff8000000000123, 0xfff0000000000000}
	for frame := range 3 {
		for i, bits := range valueBits {
			value, ts := math.Float64frombits(bits), int64(frame*len(valueBits)+i+1)
			if err := encoder.Add(name, value, ts); err != nil {
				t.Fatal(err)
			}
			plain.AddPoint(name, value, ts)
		}
		wire, err := encoder.Flush(nil)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		_, err = decoder.ReadFrame(bytes.NewReader(wire), func(_ uint32, name []byte, value float64, ts int64, slot *any) {
			if frame == 1 && n == 0 {
				// Exercise the batch entry point with a borrowed dictionary slot.
				stream.AddStreamPoints(name, []points.Point{{Value: value, Timestamp: ts}}, slot)
			} else {
				stream.AddStreamPoint(name, value, ts, slot)
			}
			if *slot != owner {
				t.Fatal("dictionary alias did not acquire the direct identity")
			}
			n++
		})
		if err != nil {
			t.Fatal(err)
		}
		if n != len(valueBits) {
			t.Fatalf("decoded %d points, want %d", n, len(valueBits))
		}
		want, wantOK := plain.Pop(metric)
		got, gotOK := stream.Pop(metric)
		if !wantOK || !gotOK {
			t.Fatal("expected admitted points in both caches")
		}
		if len(got.Data) != len(want.Data) {
			t.Fatalf("admitted %d points, want %d", len(got.Data), len(want.Data))
		}
		for i, point := range got.Data {
			if point.Timestamp != want.Data[i].Timestamp || math.Float64bits(point.Value) != math.Float64bits(want.Data[i].Value) {
				t.Fatalf("frame %d point %d differs from ordinary admission", frame, i)
			}
		}
	}
}
