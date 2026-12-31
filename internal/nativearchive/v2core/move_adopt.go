package v2core

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2dict"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// WriteMoveUnion writes a new packed Graphite generation. Its inputs stay
// pinned throughout the build. Adopted IDs are the exact stage reservations.
func WriteMoveUnion(ctx context.Context, receiver, donor *Snapshot, ids map[string]uint64, dest, moveID string) (err error) {
	active, incoming := receiver.view.packed, donor.view.packed
	if active == nil || incoming == nil || active.header.Group != incoming.header.Group ||
		receiver.view.l0Stats.Segments != 0 || donor.view.l0Stats.Segments != 0 {
		return errors.New("move adoption requires sealed packed catalogs in the same group")
	}
	bindings := make([]v2dict.PolicyBinding, 0, len(active.byName)+len(ids))
	add := func(id uint64, p ApplicationPolicy) {
		_, shard, local := UnpackID(id)
		bindings = append(bindings, v2dict.PolicyBinding{
			NameID: v2dict.NameID{VShard: shard, ID: local, Name: p.Name}, Definition: p.definition,
		})
	}
	for id, p := range active.byID {
		add(id, p)
	}
	if len(ids) != len(incoming.byName) {
		return errors.New("move dictionary differs from adopted Graphite names")
	}
	for name, id := range ids {
		sourceID, ok := incoming.byName[name]
		if !ok {
			return fmt.Errorf("unknown adopted name %q", name)
		}
		p := incoming.byID[sourceID]
		if old, exists := active.byName[name]; exists {
			if old != id || !bytes.Equal(active.byID[old].definition, p.definition) {
				return fmt.Errorf("existing ID or policy changed for %q", name)
			}
			continue
		}
		if !IsPackedID(id) {
			return fmt.Errorf("invalid adopted ID for %q", name)
		}
		index, shard, _ := UnpackID(id)
		if index != packedGroup || shard != partsformat.Route(partsformat.ID(name)) {
			return fmt.Errorf("foreign adopted ID for %q", name)
		}
		add(id, p)
	}
	group := active.header.Group
	digest, err := v2dict.BindingDigest(string(group), bindings)
	if err != nil {
		return err
	}
	packed, err := newPackedCatalog(group, digest, bindings)
	if err != nil {
		return err
	}
	scratch, err := os.MkdirTemp(filepath.Dir(dest), ".graphite-")
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, os.RemoveAll(scratch)) }()
	out, err := os.OpenRoot(scratch)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, out.Close()) }()
	var parts []part
	defer func() {
		for _, p := range parts {
			err = errors.Join(err, p.pin.Close())
		}
	}()
	for id, policy := range packed.byID {
		cells, err := moveMetric(ctx, receiver, donor, policy)
		if err != nil {
			return err
		}
		source := receiver
		sourceID, present := active.byName[policy.Name]
		if !present {
			source, sourceID = donor, incoming.byName[policy.Name]
		}
		envelope, month, err := moveEnvelope(ctx, source, sourceID)
		if err != nil {
			return err
		}
		if len(cells) == 0 {
			cells[month] = nil
		}
		for month, points := range cells {
			p, err := writeMovePart(ctx, out, packed, id, policy, month, points, envelope, moveID)
			if err != nil {
				return err
			}
			parts = append(parts, p)
		}
	}
	return publish(ctx, dest, parts, nil, packed, nil, out, nil)
}

type moveCell struct {
	archive uint32
	slot    int64
	ArchiveCell
}

func moveMetric(ctx context.Context, receiver, donor *Snapshot, policy ApplicationPolicy) (map[int64][]moveCell, error) {
	months := make(map[int64][]moveCell)
	old, hasOld := receiver.view.packed.byName[policy.Name]
	source, hasSource := donor.view.packed.byName[policy.Name]
	for archive := range policy.config.Archives {
		cells := make(map[int64]ArchiveCell)
		var err error
		if hasOld {
			cells, err = moveArchive(ctx, receiver, policy, old, uint32(archive))
			if err != nil {
				return nil, err
			}
		}
		if hasSource {
			copied, err := moveArchive(ctx, donor, policy, source, uint32(archive))
			if err != nil {
				return nil, err
			}
			unionMoveArchive(cells, copied)
		}
		for slot, c := range cells {
			month := v2part.MonthPartition(c.Time)
			months[month] = append(months[month], moveCell{uint32(archive), slot, c})
		}
	}
	return months, nil
}

func writeMovePart(ctx context.Context, root *os.Root, packed *packedCatalog, id uint64, p ApplicationPolicy, month int64, cells []moveCell, envelope []byte, moveID string) (part, error) {
	_, shard, local := UnpackID(id)
	generation := sha256.Sum256([]byte(moveID))
	identity := sha256.Sum256(fmt.Appendf(nil, "%s/%d/%d", moveID, month, id))
	d := v2part.Descriptor{
		Version: v2part.IDFileVersion, KeyVersion: v2part.IDKeyVersion, Encoding: v2part.DenseEncoding,
		Scope:            v2part.Scope{Group: p.Group, VShard: shard, Partition: month, Part: v2part.PartID(identity[:16])},
		Source:           v2part.Provenance{Incarnation: v2part.PartID(generation[:16]), Stream: "move-adopt", MinOrder: 1, MaxOrder: 1},
		DictionarySHA256: packed.header.DictionarySHA256, VShards: []uint16{shard},
	}
	if len(cells) > 0 {
		d.Coverage.MinTime, d.Coverage.MaxTime = cells[0].Time, cells[0].Time
	}
	for archive := range p.config.Archives {
		d.Coverage.Policies = append(d.Coverage.Policies, v2part.ArchivePolicy{Archive: uint32(archive), Digest: p.definitionDigest, Definition: p.definition})
	}
	slices.SortFunc(cells, func(a, b moveCell) int {
		if a.archive != b.archive {
			return int(a.archive) - int(b.archive)
		}
		return int(a.slot - b.slot)
	})
	out := fmt.Sprintf("%x.sst", identity[:16])
	for _, c := range cells {
		d.Coverage.MinTime = min(d.Coverage.MinTime, c.Time)
		d.Coverage.MaxTime = max(d.Coverage.MaxTime, c.Time)
		d.Source.MinOrder = min(d.Source.MinOrder, c.Order)
		d.Source.MaxOrder = max(d.Source.MaxOrder, c.Order)
	}
	d, err := v2part.StageDenseArchive(ctx, root, out, d, 805306368, func(emit func(v2part.ArchiveRow) error) error {
		key := v2part.Key{Group: p.Group, VShard: shard, Partition: month, Part: d.Scope.Part, ByID: true, Local: local}
		for _, c := range cells {
			key.Archive, key.BlockStart = c.archive, c.slot
			raw, err := partsformat.Encode(key)
			if err != nil {
				return err
			}
			var value [26]byte
			sealrollup.PutRecord(&value, c.Sample, c.Order, c.Correction)
			if err := emit(v2part.ArchiveRow{Row: v2part.Row{Key: raw, Value: value[:]}, Replayed: c.Replayed}); err != nil {
				return err
			}
		}
		key.Archive, key.BlockStart = v2part.MetadataArchive, 0
		raw, err := partsformat.Encode(key)
		if err != nil {
			return err
		}
		return emit(v2part.ArchiveRow{Row: v2part.Row{Key: raw, Value: envelope}})
	})
	if err != nil {
		return part{}, err
	}
	raw, err := d.MarshalBinary()
	if err != nil {
		return part{}, err
	}
	pin, err := v2part.Pin(ctx, root, out, d)
	if err != nil {
		return part{}, err
	}
	return part{raw: raw, pin: pin}, nil
}
