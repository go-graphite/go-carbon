package v2core

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"slices"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

var moveRetirementPrefix = []byte{255, 'V', '2', 'R', 0}

// MoveActivation acknowledges the installed coverage of a fenced export.
// Manifest identifies the checksummed file and descriptor inventory. Epoch is
// assigned by the caller and must be unique for this source incarnation.
type MoveActivation struct {
	Source   v2part.PartID
	Manifest v2part.Digest
	Epoch    uint64
	Group    v2part.Group
	VShards  []uint16
}

func (a MoveActivation) validate() error {
	if a.Source == (v2part.PartID{}) || a.Manifest == (v2part.Digest{}) || a.Epoch == 0 || a.Group == "" ||
		len(a.VShards) == 0 || len(a.VShards) > v2part.VirtualShards {
		return errors.New("incomplete move activation")
	}
	for i, shard := range a.VShards {
		if shard >= v2part.VirtualShards || (i > 0 && a.VShards[i-1] >= shard) {
			return errors.New("invalid activated vshard coverage")
		}
	}
	return nil
}

// Activation describes exactly the scopes in the prepared export. The
// receiver may acknowledge it only after committing adoption on every owner.
func (p *PreparedMove) Activation(epoch uint64, manifest v2part.Digest) (MoveActivation, error) {
	if p == nil || p.snapshot == nil || len(p.parts) == 0 {
		return MoveActivation{}, errors.New("move activation requires open preparation")
	}
	a, err := newMoveActivation(p.parts, epoch, manifest)
	if err != nil {
		return MoveActivation{}, err
	}
	for route := range p.index.routes {
		a.VShards = append(a.VShards, route.shard)
	}
	slices.Sort(a.VShards)
	return a, a.validate()
}

// MoveMountActivation takes the exact vshard inventory from verified coverage
// parts. The receiver acknowledges it after mounting succeeds on every owner.
func MoveMountActivation(parts []MovePart, epoch uint64, manifest v2part.Digest) (MoveActivation, error) {
	a, err := newMoveActivation(parts, epoch, manifest)
	if err != nil {
		return MoveActivation{}, err
	}
	var covered [v2part.VirtualShards]bool
	for _, part := range parts {
		if len(part.Descriptor.VShards) == 0 {
			return MoveActivation{}, errors.New("move activation requires exact mounted coverage")
		}
		for _, shard := range part.Descriptor.VShards {
			if shard >= v2part.VirtualShards {
				return MoveActivation{}, errors.New("invalid activated vshard coverage")
			}
			covered[shard] = true
		}
	}
	for shard, present := range covered {
		if present {
			a.VShards = append(a.VShards, uint16(shard))
		}
	}
	return a, a.validate()
}

func newMoveActivation(parts []MovePart, epoch uint64, manifest v2part.Digest) (MoveActivation, error) {
	if len(parts) == 0 {
		return MoveActivation{}, errors.New("move activation requires parts")
	}
	first := parts[0].Descriptor
	a := MoveActivation{Source: first.Source.Incarnation, Group: first.Scope.Group, Epoch: epoch, Manifest: manifest}
	for _, part := range parts {
		d := part.Descriptor
		if d.Scope.Group != a.Group || d.Source.Incarnation != a.Source || d.Source.Stream != first.Source.Stream {
			return MoveActivation{}, errors.New("scoped activation requires one group and source")
		}
	}
	return a, nil
}

type moveRetirements []MoveActivation

func (r moveRetirements) contains(group v2part.Group, shard uint16) bool {
	for _, a := range r {
		if a.Group == group {
			if _, found := slices.BinarySearch(a.VShards, shard); found {
				return true
			}
		}
	}
	return false
}

// A group-scoped legacy descriptor has unknown coverage. A caller that needs
// to detect an intersection must treat that coverage conservatively.
func (r moveRetirements) intersects(d *v2part.Descriptor) bool {
	for _, a := range r {
		if a.Group != d.Scope.Group {
			continue
		}
		if len(d.VShards) == 0 {
			if d.Scope.VShard == v2part.GroupVShard {
				return true
			}
			_, found := slices.BinarySearch(a.VShards, d.Scope.VShard)
			if found {
				return true
			}
		}
		for _, shard := range d.VShards {
			if _, found := slices.BinarySearch(a.VShards, shard); found {
				return true
			}
		}
	}
	return false
}

func (r moveRetirements) covers(d *v2part.Descriptor) bool {
	if len(r) == 0 {
		return false
	}
	if len(d.VShards) == 0 {
		return r.contains(d.Scope.Group, d.Scope.VShard)
	}
	for _, shard := range d.VShards {
		if !r.contains(d.Scope.Group, shard) {
			return false
		}
	}
	return true
}

func retirementKey(epoch uint64) []byte {
	return binary.BigEndian.AppendUint64(bytes.Clone(moveRetirementPrefix), epoch)
}

func loadMoveRetirements(reader pebble.Reader) (moveRetirements, error) {
	it, err := reader.NewIter(&pebble.IterOptions{LowerBound: moveRetirementPrefix, UpperBound: v2part.PrefixEnd(moveRetirementPrefix)})
	if err != nil {
		return nil, err
	}
	defer it.Close()
	var out moveRetirements
	for it.First(); it.Valid(); it.Next() {
		var a MoveActivation
		if err = json.Unmarshal(it.Value(), &a); err != nil {
			return nil, err
		}
		if err = a.validate(); err != nil {
			return nil, err
		}
		if !bytes.Equal(it.Key(), retirementKey(a.Epoch)) {
			return nil, errors.New("move retirement epoch mismatch")
		}
		out = append(out, a)
	}
	return out, it.Error()
}

func snapshotMoveRetirements(snapshot *pebble.Snapshot, inventory *RollupInventory) (moveRetirements, error) {
	if inventory != nil {
		return inventory.retired, nil
	}
	if snapshot == nil {
		return nil, nil
	}
	return loadMoveRetirements(snapshot)
}

func validateMoveRetirement(a MoveActivation, source v2part.PartID, cfg coreConfig, idKeys bool) error {
	if err := a.validate(); err != nil {
		return err
	}
	if !cfg.Rollups || cfg.KeepBaseRows || idKeys || a.Source != source {
		return errors.New("move retirement requires the source's name-keyed archive store")
	}
	return nil
}

// RetireMove records an authenticated receiver acknowledgement on the donor.
// The caller must flush the producers and fence writes to the covered vshards
// before pinning the export, and must serialize this call with producer zero.
// On restart pass the durable receiver receipt to
// Hooks.RecoverMove before serving the donor if this call may have been missed
// or interrupted. Already pinned readers retain their original publication.
func (e *coreEngine) RetireMove(a MoveActivation) error {
	e.retireMu.Lock()
	defer e.retireMu.Unlock()
	if err := e.submissionError(); err != nil {
		return err
	}
	if err := validateMoveRetirement(a, e.owners[0].partSource.Incarnation, e.cfg, e.dict != nil); err != nil {
		return err
	}
	for _, o := range e.owners {
		ack := make(chan error, 1)
		packet := &corePacket{ack: ack, operation: func(o *coreOwner) error { return o.gc.retireMove(a) }}
		if err := o.queues[0].push(packet, o.dead); err != nil {
			return err
		}
		select {
		case err := <-ack:
			if err != nil {
				return err
			}
		case <-o.dead:
			return errors.New("move retirement owner stopped")
		}
	}
	return nil
}

func (g *sealedPartGC) retireMove(a MoveActivation) error {
	value, err := json.Marshal(a)
	if err != nil {
		return err
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, old := range g.inventory.retired {
		if old.Epoch != a.Epoch {
			continue
		}
		if old.Source != a.Source || old.Manifest != a.Manifest || old.Group != a.Group || !slices.Equal(old.VShards, a.VShards) {
			return errors.New("move retirement epoch already bound to different coverage")
		}
		return nil
	}
	if err := g.db.Set(retirementKey(a.Epoch), value, pebble.Sync); err != nil {
		return err
	}
	a.VShards = slices.Clone(a.VShards)
	next := *g.inventory
	next.retired = slices.Concat(next.retired, moveRetirements{a})
	g.inventory = &next
	return nil
}
