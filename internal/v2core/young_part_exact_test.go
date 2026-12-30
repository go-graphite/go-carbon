package v2core

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"fmt"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func TestYoungPartReplayExact(t *testing.T) {
	if coreTestProcess(t) {
		return
	}
	ctx := t.Context()
	root := t.TempDir()
	catalog := youngReplayCatalog(t, root)
	if err := os.Mkdir(filepath.Join(root, "parts"), 0700); err != nil {
		t.Fatal(err)
	}
	names := []string{"duplicate", "deleted", "revived", "ttl", "dense", "dense.untouched"}
	var identities []*PolicyIdentity
	for _, name := range names {
		identities = append(identities, youngReplayAdmit(t, catalog, name, youngPartHistory))
	}
	planner := newCoreRollups()
	planner.identities = catalog
	planner.parallelism = 1

	const base = youngEpoch
	var nextOrder uint64
	var disk []v2part.Descriptor
	type replayArm struct {
		name   string
		retain func(plannedRollupPart) (youngPart, error)
		parts  []youngPart
	}
	arms := []replayArm{
		{name: "scalar", retain: retainYoungPart},
		{name: "packed", retain: retainYoungPacked},
	}
	if writeYoungEncoded != nil {
		arms = append(arms, replayArm{name: "encoded", retain: retainYoungEncoded})
	}
	for seal := range 3 {
		seq := uint64(seal + 1)
		var batches []Batch
		add := func(metric int, rows ...Row) {
			nextOrder++
			h := identities[metric]
			batches = append(batches, Batch{ID: h.id, Registered: h, Clock: base + 50_000, Order: nextOrder, Points: rows})
		}
		point := func(offset int64, bits uint64) Row {
			return Row{Time: base + offset, Bits: bits, Seq: 1}
		}
		// Different apply orders for the same slot within a seal; a later
		// seal also corrects the already-published slot. Preserve NaN bits.
		add(0, point(10, math.Float64bits(1+float64(seal))), point(20+int64(seal)*10, math.Float64bits(4)))
		add(0, point(10, 0x7ff8000000000030+uint64(seal)))
		add(1, point(20+int64(seal)*10, math.Float64bits(8)))
		if seal != 1 {
			add(2, point(20+int64(seal)*10, math.Float64bits(16)))
		}
		add(3, point(int64(seal)*10, math.Float64bits(32)), point(120+int64(seal)*10, 1<<63))
		if seal == 0 {
			dense := make([]Row, v2part.MaxDenseSlots+20)
			for i := range dense {
				dense[i] = point(1000+int64(i)*10, math.Float64bits(float64(i)))
			}
			add(4, dense...)
			add(5, dense...)
			// A correction at a max-run boundary takes its earlier version
			// with it to the next physical run.
			add(4, point(1000+int64(v2part.MaxDenseSlots-1)*10, math.Float64bits(64)))
		}

		plan, err := planner.planParts(coreSealInput{Batches: batches, Next: coreFrontier{NextPart: seq}})
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.Parts) != 1 {
			t.Fatalf("seal %d planned %d parts", seq, len(plan.Parts))
		}
		part := plan.Parts[0]
		part.Spec.Source.Stream, part.Spec.Source.Incarnation, part.Spec.Source.Seq = "exact", v2part.PartID{1}, seq
		deleted, _ := identities[1].DictID()
		revived, _ := identities[2].DictID()
		for _, segment := range part.Segments {
			for i := range segment {
				kv := &segment[i]
				isDeleted := kv.vshard == identities[1].vshard && kv.rank == deleted
				isRevived := kv.vshard == identities[2].vshard && kv.rank == revived
				if kv.record != nil || seal != 2 || !isDeleted && !isRevived {
					continue
				}
				md, _, err := decodeRollupMetadataHeader(kv.value)
				if err != nil {
					t.Fatal(err)
				}
				md.Version, md.Expired, md.ResetOrder = 4, isDeleted, 2
				kv.value = appendRollupMetadataSlim(nil, md)
			}
		}
		if seal == 2 {
			h := identities[1]
			if changed, err := catalog.partDict().Delete("bench", h.vshard, []byte(names[1])); err != nil || !changed {
				t.Fatalf("dictionary delete: changed=%v err=%v", changed, err)
			}
		}
		a, err := writeYoungInput(root, part)
		if err != nil {
			t.Fatal(err)
		}
		for i := range arms {
			arm := &arms[i]
			retained, err := arm.retain(part)
			if err != nil {
				t.Fatalf("%s seal %d: %v", arm.name, seq, err)
			}
			if seal == 0 && os.Getenv("V2_YOUNG_PART_MUTATE") == arm.name {
				switch arm.name {
				case "encoded":
					retained.encoded[10] ^= 1
				case "packed":
					retained.packed.slab[len(retained.packed.slab)-1] ^= 1
				}
			}
			arm.parts = append(arm.parts, retained)
		}
		disk = append(disk, a)
		plan.Commit()

		// Compare actual SST renders with a RAM query over the same visible
		// prefix before any first merge or RAM-side SST exists.
		want, rows := youngSSTRenderDigest(t, root, disk, catalog, identities)
		for _, arm := range arms {
			t.Run(fmt.Sprintf("render/seal-%d/%s", seq, arm.name), func(t *testing.T) {
				got, youngRows := youngRAMRenderDigest(t, arm.parts, identities)
				if rows == 0 || got != want || youngRows != rows {
					t.Fatalf("young render: %s %x (%d rows), SST %x (%d rows)", arm.name, got, youngRows, want, rows)
				}
				t.Logf("before first merge render %x rows=%d", got, rows)
			})
		}
	}

	saved := mergePartID
	mergePartID = func(id *v2part.PartID) error { *id = v2part.PartID{0xff}; return nil }
	defer func() { mergePartID = saved }()
	for _, tt := range []struct {
		name   string
		prefix bool
		retire int64
	}{
		{"interior", false, 0},
		{"prefix", true, 0},
		{"expiry", true, base + 10*youngPartHistory.Archives[0].Count + 120},
	} {
		t.Run(tt.name, func(t *testing.T) {
			aPath := filepath.Join(root, tt.name+"-a.sst")
			a, err := mergeParts(ctx, root, aPath, disk, tt.retire, tt.retire, tt.prefix, nil, catalog.partDict(), catalog)
			if err != nil {
				t.Fatal(err)
			}
			aRows := youngStoredRows(t, aPath, a)
			if tt.retire > 0 && (disk[0].Coverage.MinExpiry >= tt.retire || a.Coverage.MinExpiry < tt.retire) {
				t.Fatalf("TTL fixture did not retire the intended data: input min=%d, output min=%d, cutoff=%d", disk[0].Coverage.MinExpiry, a.Coverage.MinExpiry, tt.retire)
			}
			compareDir := func(path string, d v2part.Descriptor) [32]byte {
				dir := t.TempDir()
				if _, _, err := retainSealedPart(dir, path, d); err != nil {
					t.Fatal(err)
				}
				sum, rows := youngSSTRenderDigest(t, dir, []v2part.Descriptor{d}, catalog, identities)
				if rows == 0 {
					t.Fatal("empty merged render")
				}
				return sum
			}
			ra := compareDir(aPath, a)
			for _, arm := range arms {
				t.Run(arm.name, func(t *testing.T) {
					path := filepath.Join(root, tt.name+"-"+arm.name+".sst")
					got, err := mergeYoungParts(path, arm.parts, tt.retire, tt.retire, tt.prefix, catalog)
					if err != nil {
						t.Fatal(err)
					}
					gotRows := youngStoredRows(t, path, got)
					if !slices.Equal(aRows, gotRows) {
						t.Fatalf("merged rows differ: SST %x (%d), %s %x (%d)", a.SHA256, len(aRows), arm.name, got.SHA256, len(gotRows))
					}
					if a.SHA256 != got.SHA256 {
						t.Fatalf("merged SSTs differ with identical rows: %x vs %x", a.SHA256, got.SHA256)
					}
					rb := compareDir(path, got)
					if ra != rb {
						t.Fatalf("merged render SST %x, %s %x", ra, arm.name, rb)
					}
					t.Logf("merged rows=%d SST=%x render=%x", len(aRows), got.SHA256, ra)
				})
			}
		})
	}
}

func TestYoungPartSingleArchiveOrders(t *testing.T) {
	root := t.TempDir()
	catalog := youngReplayCatalog(t, root)
	if err := os.Mkdir(filepath.Join(root, "parts"), 0700); err != nil {
		t.Fatal(err)
	}
	single := youngReplayAdmit(t, catalog, "single", sealrollup.Config{
		Method: sealrollup.Last, Archives: []sealrollup.Archive{{Step: 1, Count: 86400}},
	})
	history := youngReplayAdmit(t, catalog, "history", youngPartHistory)
	planner := newCoreRollups()
	planner.identities = catalog
	planner.parallelism = 1
	// Two dense runs have different maxima, each covering different orders.
	var batches [5]Batch
	for i := range batches {
		h := single
		if i == 4 {
			h = history
		}
		batches[i] = Batch{ID: h.id, Registered: h, Clock: youngEpoch + 8000, Order: uint64(i + 1)}
	}
	for slot := range v2part.MaxDenseSlots + 2 {
		batch := 2*(slot/v2part.MaxDenseSlots) + slot%2
		bits := math.Float64bits(float64(slot))
		batches[batch].Points = append(batches[batch].Points, Row{Time: youngEpoch + int64(slot), Bits: bits, Seq: 1})
	}
	batches[4].Points = []Row{{Time: youngEpoch, Bits: 1 << 63, Seq: 1}}
	var disk []v2part.Descriptor
	var packed []youngPart
	for i, input := range [][]Batch{batches[:], {
		{ID: single.id, Registered: single, Clock: youngEpoch + 8010, Order: 6,
			Points: []Row{{Time: youngEpoch + 1, Bits: math.Float64bits(99), Seq: 1}}},
	}} {
		seq := uint64(i + 1)
		plan, err := planner.planParts(coreSealInput{Batches: input, Next: coreFrontier{NextPart: seq}})
		if err != nil {
			t.Fatal(err)
		}
		if len(plan.Parts) != 1 {
			t.Fatalf("seal %d planned %d parts for mixed policies", seq, len(plan.Parts))
		}
		part := plan.Parts[0]
		part.Spec.Source.Stream, part.Spec.Source.Incarnation, part.Spec.Source.Seq = "exact", v2part.PartID{1}, seq
		want, err := writeYoungInput(root, part)
		if err != nil {
			t.Fatal(err)
		}
		got, err := retainYoungPacked(part)
		if err != nil {
			t.Fatal(err)
		}
		disk, packed = append(disk, want), append(packed, got)
		plan.Commit()
		spill, err := got.packed.writeSeal(filepath.Join(root, fmt.Sprintf("spill-%d.sst", seq)))
		if err != nil || spill.SHA256 != want.SHA256 {
			t.Fatalf("seal %d spill checksum %x, want %x: %v", seq, spill.SHA256, want.SHA256, err)
		}
	}
	local, _ := single.DictID()
	rows, _, found, err := packed[0].packed.packedMetric(uint64(single.vshard)<<32 | uint64(local))
	if err != nil || !found || len(rows) != v2part.MaxDenseSlots+2 {
		t.Fatalf("packed single-archive rows %d, found %t: %v", len(rows), found, err)
	}
	for i, row := range rows {
		if want := uint64(2 + 2*(i/v2part.MaxDenseSlots)); row.Order != want {
			t.Fatalf("row %d order %d, native run maximum %d", i, row.Order, want)
		}
	}
	names := []*PolicyIdentity{single, history}
	wantRender, n := youngSSTRenderDigest(t, root, disk, catalog, names)
	if got, count := youngRAMRenderDigest(t, packed, names); n == 0 || got != wantRender || count != n {
		t.Fatalf("mixed render %x (%d rows), want %x (%d rows)", got, count, wantRender, n)
	}

	saved := mergePartID
	mergePartID = func(id *v2part.PartID) error { *id = v2part.PartID{0xff}; return nil }
	defer func() { mergePartID = saved }()
	want, err := mergeParts(t.Context(), root, filepath.Join(root, "classic.sst"), disk, 0, 0, false, nil, catalog.partDict(), catalog)
	if err != nil {
		t.Fatal(err)
	}
	got, err := mergeYoungParts(filepath.Join(root, "young.sst"), packed, 0, 0, false, catalog)
	if err != nil || got.SHA256 != want.SHA256 {
		t.Fatalf("mixed merge checksum %x, want %x: %v", got.SHA256, want.SHA256, err)
	}
}

// Expand all versions (including Ghost, None and Upto), not just live winners,
// in decoded key order. Preserve metadata bytes and float bit patterns.
func youngStoredRows(t *testing.T, path string, d v2part.Descriptor) []string {
	t.Helper()
	var rows []string
	err := v2part.Read(t.Context(), path, &d, func(key v2part.Key, value []byte) error {
		if key.Archive == v2part.MetadataArchive {
			rows = append(rows, fmt.Sprintf("%+v %x", key, value))
			return nil
		}
		records, err := v2part.DecodeRecordsInto(nil, key.Archive, key.BlockStart, value)
		for _, r := range records {
			rows = append(rows, fmt.Sprintf("%d/%d %+v", key.VShard, key.Local, r))
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func youngSSTRenderDigest(t *testing.T, dir string, ds []v2part.Descriptor, catalog *PolicyCatalog, names []*PolicyIdentity) ([32]byte, int) {
	t.Helper()
	db, err := pebble.Open("young-render", &pebble.Options{FS: vfs.NewMem()})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err := db.Set(rollupDirectoryKey, []byte(dir), pebble.NoSync); err != nil {
		t.Fatal(err)
	}
	for _, d := range ds {
		encoded, err := d.MarshalBinary()
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Set(partBinding(sealedPartPrefix, d.SHA256), encoded, pebble.NoSync); err != nil {
			t.Fatal(err)
		}
	}
	pin := db.NewSnapshot()
	defer pin.Close()
	index, err := NewRollupSnapshot(t.Context(), pin, nil, catalog, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	return youngRenderDigest(t, names, func(h *PolicyIdentity, archive int, end int64, yield func(sealrollup.Record) error) error {
		return index.ScanArchive(t.Context(), h.Name(), archive, 0, end, yield)
	})
}

func youngRAMRenderDigest(t *testing.T, parts []youngPart, names []*PolicyIdentity) ([32]byte, int) {
	t.Helper()
	return youngRenderDigest(t, names, func(h *PolicyIdentity, archive int, end int64, yield func(sealrollup.Record) error) error {
		return scanYoungArchive(parts, h, archive, end, yield)
	})
}

func youngRenderDigest(t *testing.T, names []*PolicyIdentity, scan func(*PolicyIdentity, int, int64, func(sealrollup.Record) error) error) ([32]byte, int) {
	t.Helper()
	var data bytes.Buffer
	var count int
	for _, h := range names {
		for a, archive := range h.schema().Archives {
			fmt.Fprintf(&data, "%s %d\n", h.Name(), a)
			if err := scan(h, a, archive.Count, func(r sealrollup.Record) error {
				fmt.Fprintf(&data, "%d %d %016x\n", r.Slot, r.Sample.Time, r.Sample.Bits)
				count++
				return nil
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	return sha256.Sum256(data.Bytes()), count
}

// A local-only read probe. One binary lookup per immutable part finds the
// queried name. Use the same slot precedence, reset fence and window kernel
// as the SST reader over the decoded tuples. The production read path has no
// RAM registration or lifetime integration.
func scanYoungArchive(parts []youngPart, h *PolicyIdentity, archive int, end int64, yield func(sealrollup.Record) error) error {
	local, _ := h.DictID()
	target := uint64(h.vshard)<<32 | uint64(local)
	type chunk struct {
		records []sealrollup.Record
		seq     uint64
	}
	var chunks []chunk
	var latest metricMetadata
	for i := range parts {
		p := &parts[i]
		rows, md, ok, err := p.renderMetric(target)
		if err != nil {
			return err
		}
		if !ok {
			continue
		}
		if m := compactMetadata(md); m.after(latest) {
			latest = m
		}
		chunks = append(chunks, chunk{rows, p.descriptor.Source.Seq})
	}
	if latest.Expired || len(chunks) == 0 {
		return nil
	}
	winners := map[int64]sealrollup.Record{}
	origin := partOrigin{Class: LivePart}
	for _, c := range chunks {
		start, _ := slices.BinarySearchFunc(c.records, archive, func(r sealrollup.Record, a int) int { return cmp.Compare(r.Archive, a) })
		stop, _ := slices.BinarySearchFunc(c.records, archive+1, func(r sealrollup.Record, a int) int { return cmp.Compare(r.Archive, a) })
		for _, r := range v2part.SlotWinners(nil, c.records[start:stop]) {
			if latest.beforeReset(c.seq, r.Order) || r.Slot >= end {
				continue
			}
			r.Sample.Sequence = c.seq
			if old, ok := winners[r.Slot]; ok {
				newer, err := newerOrigin(origin, r, origin, old)
				if err != nil {
					return err
				}
				if !newer {
					continue
				}
			}
			winners[r.Slot] = r
		}
	}
	var stored []sealrollup.Record
	for _, slot := range slices.Sorted(maps.Keys(winners)) {
		r := winners[slot]
		r.Sample.Sequence = r.Order
		stored = append(stored, r)
	}
	if archive == 0 {
		for _, r := range stored {
			if err := yield(r); err != nil {
				return err
			}
		}
		return nil
	}
	return windowRecords(h.schema(), latest, archive, 0, end, stored, func(l int, lo, hi int64, from uint64) ([]sealrollup.Version, error) {
		var versions []sealrollup.Version
		for _, c := range chunks {
			for _, r := range c.records {
				if r.Archive == l && r.Slot >= lo && r.Slot < hi && !latest.beforeReset(c.seq, r.Order) {
					v := r.Version()
					v.Seq, v.Class = c.seq, LivePart
					versions = append(versions, v)
				}
			}
		}
		return versions, nil
	}, yield)
}

func (p *youngPart) renderMetric(target uint64) ([]sealrollup.Record, RollupMetadata, bool, error) {
	if p.encoded != nil {
		return p.encodedMetric(uint16(target>>32), uint32(target))
	}
	if p.packed != nil {
		return p.packed.packedMetric(target)
	}
	n, ok := slices.BinarySearchFunc(p.metrics, target, func(m youngPartMetric, key uint64) int {
		return cmp.Compare(uint64(m.shard)<<32|uint64(m.local), key)
	})
	if !ok {
		return nil, RollupMetadata{}, false, nil
	}
	_, rows, envelope := p.metric(n)
	md, _, err := decodeRollupMetadataHeader(envelope)
	return rows, md, true, err
}
