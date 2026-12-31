package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/v2convert"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func TestResizePlanCoverage(t *testing.T) {
	type layout struct {
		owner     int
		month     time.Month
		shards    []uint16
		wantMoved []uint16
		wantKept  []uint16
		wantClass string
	}
	layouts := []layout{
		{0, time.January, []uint16{0, 4}, nil, []uint16{0, 4}, "fully_kept"},
		{0, time.February, []uint16{2, 6}, []uint16{2, 6}, nil, "fully_moved"},
		{0, time.March, []uint16{0, 2}, []uint16{2}, []uint16{0}, "straddling"},
		{1, time.April, []uint16{1, 3}, []uint16{3}, []uint16{1}, "straddling"},
	}
	names := make(map[uint16]string)
	for i := 0; len(names) < 7; i++ {
		name := fmt.Sprintf("resize.fixture.%d", i)
		shard := v2part.Route(v2part.ID(name))
		if shard <= 6 {
			names[shard] = name
		}
	}
	clock := func(month time.Month) int64 { return time.Date(2026, month, 2, 0, 0, 0, 0, time.UTC).Unix() }
	source := v2part.Provenance{Incarnation: v2part.PartID{1}, Stream: "resize", MinOrder: 1, MaxOrder: 1}
	baseline := v2convert.NativeBaseline{Snapshot: v2part.Digest{1}, Source: source, Group: "local", Part: v2part.PartID{2}, Order: 1}
	var rows []v2core.KV
	retention := chunkstore.Retention{Step: 10, Count: 100}
	for _, spec := range layouts {
		for _, shard := range spec.shards {
			stamp := clock(spec.month)
			input := chunkstore.Snapshot{
				Metadata: chunkstore.Metadata{
					MetricConfig: chunkstore.MetricConfig{
						Name: names[shard], AggregationMethod: chunkstore.Last, Retentions: []chunkstore.Retention{retention},
					},
					ID: uint64(shard) + 1, Revision: 1, LastUpdate: time.Unix(stamp, 0),
				},
				Archives: []chunkstore.Archive{{Retention: retention, Points: []chunkstore.Point{{Timestamp: stamp, Value: 1}}}},
			}
			records, err := v2convert.NativeRecords(input, baseline)
			if err != nil {
				t.Fatal(err)
			}
			for _, r := range records {
				rows = append(rows, v2core.KV{Key: r.Key, Value: r.Value})
			}
		}
	}
	core := filepath.Join(t.TempDir(), "core")
	cfg := v2core.Config{Rollups: true, Producers: 1, Shards: 2, MaxRows: 100, PartitionSeconds: 86400}
	if err := v2core.BootstrapRollups(core, cfg, rows, source, nil); err != nil {
		t.Fatal(err)
	}
	// The first file has a hole containing moved vshard 2. Legacy descriptors
	// have no exact inventory, so the endpoint interval would misclassify it.
	makeResizeLegacyPart(t, filepath.Join(core, "owner-000"), v2core.RollupMonthPartition(clock(time.January)))

	for _, selection := range []resizeSelection{{OldShards: 2, NewShards: 4}, {OldShards: 2, NewShards: 2, MoveOwnersFrom: 1}} {
		var stream bytes.Buffer
		const limit = 512
		if err := writeResizePlan(t.Context(), &stream, core, selection, limit); err != nil {
			t.Fatal(err)
		}
		lines := bytes.Split(bytes.TrimSuffix(stream.Bytes(), []byte("\n")), []byte("\n"))
		header := struct {
			Version int
			resizeSelection
		}{}
		if err := json.Unmarshal(lines[0], &header); err != nil || header.Version != 1 || header.resizeSelection != selection {
			t.Fatalf("bad header %s: %v", lines[0], err)
		}
		got := make(map[int64]resizePart)
		for _, line := range lines[1 : len(lines)-1] {
			var chunk struct{ Parts []resizePart }
			if err := json.Unmarshal(line, &chunk); err != nil || len(line)+1 > limit || len(chunk.Parts) == 0 {
				t.Fatalf("bad chunk (%d bytes): %s (%v)", len(line)+1, line, err)
			}
			for _, part := range chunk.Parts {
				if _, exists := got[part.Partition]; exists {
					t.Fatalf("duplicate part for %d", part.Partition)
				}
				got[part.Partition] = part
			}
		}
		var footer struct {
			Complete bool
			Parts    int `json:"part_count"`
			Chunks   int `json:"chunk_count"`
		}
		if err := json.Unmarshal(lines[len(lines)-1], &footer); err != nil || !footer.Complete ||
			footer.Parts != len(layouts) || len(got) != len(layouts) || footer.Chunks != len(lines)-2 || footer.Chunks < 2 {
			t.Fatalf("bad footer: %+v (%v)", footer, err)
		}
		for _, want := range layouts {
			if selection.OldShards == selection.NewShards {
				if want.owner == 0 {
					want.wantMoved, want.wantKept, want.wantClass = nil, want.shards, "fully_kept"
				} else {
					want.wantMoved, want.wantKept, want.wantClass = want.shards, nil, "fully_moved"
				}
			}
			part := got[v2core.RollupMonthPartition(clock(want.month))]
			if part.Owner != want.owner || part.Class != want.wantClass || part.Names != uint64(len(want.shards)) ||
				!reflect.DeepEqual(part.Moved, want.wantMoved) || !reflect.DeepEqual(part.Kept, want.wantKept) {
				t.Fatalf("selection %+v: part %+v, want %+v", selection, part, want)
			}
		}
	}
}

func makeResizeLegacyPart(t *testing.T, dir string, partition int64) {
	t.Helper()
	db, err := pebble.Open(dir, &pebble.Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := db.Close(); err != nil {
			t.Error(err)
		}
	}()
	var legacy v2part.Descriptor
	if err := v2core.VisitSealedParts(t.Context(), db, func(d *v2part.Descriptor, _ []byte) error {
		if d.Scope.Partition == partition {
			legacy = *d
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	legacy.VShards = nil
	encoded, err := legacy.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	binding := append([]byte{255, 'V', '2', 'P', 0}, legacy.SHA256[:]...)
	if err := db.Set(binding, encoded, pebble.Sync); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "parts", fmt.Sprintf("%x.sst.descriptor", legacy.SHA256))
	if err := os.WriteFile(path, encoded, 0600); err != nil {
		t.Fatal(err)
	}
}
