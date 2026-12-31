package v2core

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/v2part"
)

func TestYoungMergeSingletons(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "parts"), 0700); err != nil {
		t.Fatal(err)
	}
	catalog := youngReplayCatalog(t, root)
	single := youngReplayAdmit(t, catalog, "single.source", youngPartHistory)
	disjoint := youngReplayAdmit(t, catalog, "disjoint.sources", youngPartHistory)
	overlap := youngReplayAdmit(t, catalog, "overlap.versions", youngPartHistory)
	interleaved := []*PolicyIdentity{
		youngReplayAdmit(t, catalog, "interleaved.first", youngPartHistory),
		youngReplayAdmit(t, catalog, "interleaved.second", youngPartHistory),
		youngReplayAdmit(t, catalog, "interleaved.third", youngPartHistory),
	}
	planner := newCoreRollups()
	planner.identities = catalog
	planner.parallelism = 1
	planner.now = func() time.Time { return time.Unix(youngEpoch+120, 0) }

	var disk []v2part.Descriptor
	var packed []youngPart
	var order uint64
	for i, offset := range []int64{30, 10, 20, 80, 60, 90, 50, 70} {
		var batches []Batch
		add := func(h *PolicyIdentity, offset int64, bits uint64) {
			order++
			batches = append(batches, Batch{
				ID: h.id, Registered: h, Clock: youngEpoch + 120, Order: order,
				Points: []Row{{Time: youngEpoch + offset, Bits: bits, Seq: 1}},
			})
		}
		if i == 1 {
			add(single, 50, 1<<63)
		}
		add(disjoint, offset, uint64(i+1))
		add(overlap, 40, 0x7ff8000000000030+uint64(i))
		add(interleaved[i%len(interleaved)], offset, uint64(i+1)<<52)
		seq := uint64(i + 1)
		plan, err := planner.planParts(coreSealInput{Batches: batches, Next: coreFrontier{NextPart: seq}})
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.Parts) != 1 {
			t.Fatalf("seal %d made %d parts", i, len(plan.Parts))
		}
		part := plan.Parts[0]
		part.Spec.Scope.Part = v2part.PartID{1, byte(seq)}
		part.Spec.Source.Stream = "singleton-oracle"
		part.Spec.Source.Incarnation = v2part.PartID{1}
		part.Spec.Source.Seq = seq
		a, err := writeYoungInput(root, part)
		if err != nil {
			t.Fatal(err)
		}
		b, err := retainYoungPacked(part)
		if err != nil {
			t.Fatal(err)
		}
		disk, packed = append(disk, a), append(packed, b)
		plan.Commit()
	}

	saved := mergePartID
	t.Cleanup(func() { mergePartID = saved })
	mergePartID = func(id *v2part.PartID) error { *id = v2part.PartID{0xff}; return nil }
	for _, prefix := range []bool{false, true} {
		t.Run(fmt.Sprintf("prefix=%t", prefix), func(t *testing.T) {
			aPath, bPath := filepath.Join(t.TempDir(), "disk.sst"), filepath.Join(t.TempDir(), "young.sst")
			a, err := mergeParts(t.Context(), root, aPath, disk, 0, 0, prefix, nil, catalog.partDict(), catalog)
			if err != nil {
				t.Fatal(err)
			}
			b, err := mergeYoungParts(bPath, packed, 0, 0, prefix, catalog)
			if err != nil {
				t.Fatal(err)
			}
			read := func(path string) []byte {
				t.Helper()
				data, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				return data
			}
			if a.SHA256 != b.SHA256 || !bytes.Equal(read(aPath), read(bPath)) {
				t.Fatalf("merged parts differ: disk SHA %x, packed SHA %x", a.SHA256, b.SHA256)
			}
			names := 0
			if err := v2part.ReadExpanded(t.Context(), bPath, &b, func(k v2part.Key, _ []byte) error {
				if k.Archive == v2part.MetadataArchive {
					names++
				}
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			if names != 6 {
				t.Fatalf("merged part contains %d of 6 envelopes", names)
			}
		})
	}

	t.Run("corrupt packed input", func(t *testing.T) {
		broken := *packed[len(packed)-1].packed
		broken.slab = broken.slab[:len(broken.slab)-1]
		inputs := append([]youngPart(nil), packed...)
		inputs[len(inputs)-1].packed = &broken
		path := filepath.Join(t.TempDir(), "corrupt.sst")
		if _, err := mergeYoungParts(path, inputs, 0, 0, true, catalog); !errors.Is(err, errYoungPacked) {
			t.Fatalf("truncated packed input: want %v, got %v", errYoungPacked, err)
		}
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("corrupt merge left its output: %v", err)
		}
	})
}
