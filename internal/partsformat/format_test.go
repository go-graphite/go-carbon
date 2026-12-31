package partsformat

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
)

func TestPortableIdentityAndVShardRanges(t *testing.T) {
	ids := []ID{"sample;a=1;b=2", "sample;a=1;b=3", ID("sample\x00binary"), ID("\xffname")}
	var keys [][]byte
	for _, id := range ids {
		for _, partition := range []int64{-2, -1, 0, 1, 1 << 40} {
			k := Key{VShard: Route(id), Partition: partition, Metric: id, Archive: 60, BlockStart: -123, Part: PartID{7}, Ordinal: 9}
			a, err := Encode(k)
			if err != nil {
				t.Fatal(err)
			}
			b, err := Encode(k)
			if err != nil || !bytes.Equal(a, b) {
				t.Fatal("replica encoding differs")
			}
			got, err := Decode(a)
			if err != nil || got != k {
				t.Fatalf("roundtrip %v %v", got, err)
			}
			lo, hi, err := VShardRange(k.VShard)
			if err != nil || bytes.Compare(a, lo) < 0 || bytes.Compare(a, hi) >= 0 {
				t.Fatal("outside virtual shard")
			}
			prefix, err := PartitionPrefixForGroup(k.Group, k.VShard, partition)
			if err != nil || !bytes.HasPrefix(a, prefix) {
				t.Fatal("outside partition")
			}
			keys = append(keys, a)
		}
	}
	slices.SortFunc(keys, bytes.Compare)
	for _, id := range ids {
		var previous int64 = -1 << 63
		for _, b := range keys {
			k, _ := Decode(b)
			if k.Metric != id {
				continue
			}
			if k.Partition < previous {
				t.Fatal("partition order changed")
			}
			previous = k.Partition
		}
	}
}
func TestRejectInvalidKeys(t *testing.T) {
	id := ID("metric")
	k := Key{VShard: Route(id), Partition: 1, Metric: id}
	a, err := Encode(k)
	if err != nil {
		t.Fatal(err)
	}
	for n := 0; n < len(a); n++ {
		if _, err = Decode(a[:n]); err == nil {
			t.Fatalf("truncated%d accepted", n)
		}
	}
	k.VShard = (k.VShard + 1) % VirtualShards
	if _, err = Encode(k); err == nil {
		t.Fatal("wrong routing accepted")
	}
}

func TestImmutablePartRangesDoNotOverlap(t *testing.T) {
	// Find many metric IDs in the same vshard. Every key of the first part
	// must precede every key of the next, independent of metric sort order.
	var ids []ID
	for i := 0; len(ids) < 30; i++ {
		id := ID(fmt.Sprintf("sample.%d", i))
		if Route(id) == 0 {
			ids = append(ids, id)
		}
	}
	var previousLargest []byte
	for part := byte(1); part < 6; part++ {
		var keys [][]byte
		for _, id := range ids {
			k, err := Encode(Key{VShard: 0, Partition: 7, Metric: id, Part: PartID{part}})
			if err != nil {
				t.Fatal(err)
			}
			keys = append(keys, k)
		}
		slices.SortFunc(keys, bytes.Compare)
		if previousLargest != nil && bytes.Compare(previousLargest, keys[0]) >= 0 {
			t.Fatal("immutable SST ranges overlap")
		}
		previousLargest = keys[len(keys)-1]
	}
}

func TestPlacementGroupsBoundNamespaceCopies(t *testing.T) {
	rules := []PlacementRule{{"infra", "platform"}, {"infra.redis", "databases"}}
	for _, tc := range []struct {
		name ID
		want Group
	}{
		{"containers.cpu;host=a", "containers"}, {"standalone;tag=with.dot", "standalone"},
		{"infra.redis.reads", "databases"}, {"infra.redis;host=a", "databases"},
		{"infra.rediscover.ops", "platform"},
	} {
		group, err := AssignGroup(tc.name, rules)
		if err != nil || group != tc.want {
			t.Fatalf("placement %q=%q,%v", tc.name, group, err)
		}
		k := Key{Group: group, VShard: Route(tc.name), Partition: -1, Metric: tc.name, Part: PartID{1}}
		encoded, err := Encode(k)
		if err != nil {
			t.Fatal(err)
		}
		decoded, err := Decode(encoded)
		if err != nil || decoded != k {
			t.Fatalf("placement roundtrip %v %v", decoded, err)
		}
		lo, hi, err := GroupRange(group)
		if err != nil || bytes.Compare(encoded, lo) < 0 || bytes.Compare(encoded, hi) >= 0 {
			t.Fatal("group copy range excludes member")
		}
		lo, hi, err = VShardRangeForGroup(group, k.VShard)
		if err != nil || bytes.Compare(encoded, lo) < 0 || bytes.Compare(encoded, hi) >= 0 {
			t.Fatal("resize range excludes member")
		}
		other := k
		other.Group += "-other"
		foreign, _ := Encode(other)
		if bytes.Compare(foreign, lo) >= 0 && bytes.Compare(foreign, hi) < 0 {
			t.Fatal("placement group aliases another group")
		}
		for n := 0; n < len(encoded); n++ {
			if _, err = Decode(encoded[:n]); err == nil {
				t.Fatalf("truncated placement key%d accepted", n)
			}
		}
	}
	if _, err := AssignGroup("infra.x", []PlacementRule{{"infra", "a"}, {"infra", "b"}}); err == nil {
		t.Fatal("ambiguous assignment accepted")
	}
	if _, err := AssignGroup(";x=y", nil); err == nil {
		t.Fatal("empty base accepted")
	}
}
