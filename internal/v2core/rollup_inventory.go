package v2core

import (
	"context"
	"errors"
	"maps"
	"slices"
	"unsafe"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// The core's atomic descriptor bindings are the source of truth for its sealed
// part inventory. No live filesystem enumeration or previous snapshot is held.
// Bare GCP3 readers retain the scan fallback in NewRollupSnapshot.
// RollupInventory is an immutable set of the atomically committed descriptor
// bindings. It contains no snapshot or live writer objects. The core copies the
// small map on seal/retirement and shares the validated immutable descriptors.
type RollupInventory struct {
	// hydrate fences this owner's deferred writable inventory. Derived binding
	// sets share the same once-only fence; no name state lives in this handle.
	hydrate  func() error
	bindings map[string]*v2part.Descriptor
	young    []*youngSeal
	bytes    int64
	registry *partRegistry // opened parts, shared by every inventory derived from one load
	retired  moveRetirements
}

func loadRollupInventory(ctx context.Context, reader pebble.Reader) (*RollupInventory, error) {
	retired, err := loadMoveRetirements(reader)
	if err != nil {
		return nil, err
	}
	out := &RollupInventory{bindings: map[string]*v2part.Descriptor{}, registry: &partRegistry{}, retired: retired}
	it, err := reader.NewIter(&pebble.IterOptions{LowerBound: sealedPartPrefix, UpperBound: v2part.PrefixEnd(sealedPartPrefix)})
	if err != nil {
		return nil, err
	}
	defer it.Close()
	for valid := it.First(); valid; valid = it.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key := string(it.Key())
		d, err := parseSealedBinding(key, it.Value())
		if err != nil {
			return nil, err
		}
		out.bindings[key] = d
		out.bytes += bindingBytes(key, d)
	}
	return out, it.Error()
}

// descriptors returns file-open order matching a scan of the binding keys.
func (s *RollupInventory) descriptors() []v2part.Descriptor {
	if s == nil {
		return nil
	}
	out := make([]v2part.Descriptor, 0, len(s.bindings))
	for _, key := range slices.Sorted(maps.Keys(s.bindings)) {
		out = append(out, *s.bindings[key])
	}
	return out
}

func bindingBytes(key string, d *v2part.Descriptor) int64 {
	n := len(key) + 64 + int(unsafe.Sizeof(*d)) + len(d.Scope.Group) + len(d.Encoding) + len(d.Source.Stream)
	n += cap(d.FirstKey) + cap(d.LastKey) + 2*cap(d.VShards)
	n += cap(d.Coverage.Policies) * int(unsafe.Sizeof(v2part.ArchivePolicy{}))
	for _, p := range d.Coverage.Policies {
		n += cap(p.Definition)
	}
	return int64(n)
}

func (s *RollupInventory) with(added []sealedPartBinding, removed map[v2part.Digest]bool) *RollupInventory {
	if len(added) == 0 && len(removed) == 0 {
		return s
	}
	out := *s
	out.bindings = maps.Clone(s.bindings)
	for _, kv := range added {
		key := string(kv.Key)
		if old := out.bindings[key]; old != nil {
			out.bytes -= bindingBytes(key, old)
		}
		out.bindings[key] = kv.descriptor
		out.bytes += bindingBytes(key, kv.descriptor)
	}
	for id := range removed {
		key := string(partBinding(sealedPartPrefix, id))
		if old := out.bindings[key]; old != nil {
			out.bytes -= bindingBytes(key, old)
		}
		delete(out.bindings, key)
	}
	return &out
}

func (s *RollupInventory) youngParts(yield func(*packedYoungPart) bool) {
	for _, seal := range s.young {
		for _, p := range seal.parts {
			if !yield(p) {
				return
			}
		}
	}
}

// The publisher holds the inventory fence while transferring these pins.
func (s *RollupInventory) retainYoung() {
	if s != nil {
		for _, p := range s.young {
			p.retain()
		}
	}
}

func (s *RollupInventory) releaseYoung() {
	if s != nil {
		for _, p := range s.young {
			p.release()
		}
	}
}

func rollupInventory(ctx context.Context, snapshot *pebble.Snapshot, prior *RollupSnapshot, known *RollupInventory, retired moveRetirements, selected ...map[string]v2part.Descriptor) (map[string][]string, []string, error) {
	inventory := map[string][]string{}
	var scopes []string
	var legacy map[string][]string
	// Pending-only publications may share the complete immutable inventory.
	if known != nil && prior != nil && known == prior.bindingSet {
		for _, ids := range prior.inventory {
			scopes = append(scopes, ids...)
		}
		return prior.inventory, scopes, ctx.Err()
	}
	consume := func(id string, d *v2part.Descriptor, value []byte) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if prior != nil {
			if known, ok := prior.inventory[id]; ok {
				inventory[id] = known
				scopes = append(scopes, known...)
				return nil
			}
		}
		if d == nil {
			var err error
			d, err = parseSealedBinding(id, value)
			if err != nil {
				return err
			}
		}
		var added []string
		shards := d.VShards
		if len(shards) == 0 && d.Scope.VShard != v2part.GroupVShard {
			shards = []uint16{d.Scope.VShard}
		}
		for _, v := range shards {
			if retired.contains(d.Scope.Group, v) {
				continue
			}
			scope, err := scopePrefix(d.Scope.Group, v, d.Scope.Partition, descriptorByID(*d))
			if err != nil {
				return err
			}
			scope = append(scope, d.Scope.Part[:]...)
			added = append(added, string(scope))
		}
		if len(shards) == 0 {
			// Older group descriptors lack the seal-derived inventory. Walk
			// actual physical scopes once, never every absent vshard per part.
			if legacy == nil {
				var err error
				legacy, err = initialRollupInventory(ctx, snapshot, known, retired)
				if err != nil {
					return err
				}
			}
			added = legacy[id]
		}
		inventory[id] = added
		if len(selected) > 0 {
			for _, scope := range added {
				selected[0][scope] = *d
			}
		}
		scopes = append(scopes, added...)
		return nil
	}
	if known != nil {
		// Old parts share their immutable scopes. New seals carry exact shards
		// in their descriptor, so inventory loading performs no archive seeks.
		for id, d := range known.bindings {
			if err := consume(id, d, nil); err != nil {
				return nil, nil, err
			}
		}
		for p := range known.youngParts {
			d := &p.descriptor
			key, err := scopePrefix(d.Scope.Group, 0, d.Scope.Partition, true)
			if err != nil {
				return nil, nil, err
			}
			id := string(append(key, d.Scope.Part[:]...))
			if err := consume(id, d, nil); err != nil {
				return nil, nil, err
			}
		}
		return inventory, scopes, ctx.Err()
	}
	it, err := snapshot.NewIter(&pebble.IterOptions{LowerBound: sealedPartPrefix, UpperBound: v2part.PrefixEnd(sealedPartPrefix)})
	if err != nil {
		return nil, nil, err
	}
	defer it.Close()
	authoritative := prior != nil && prior.inventory != nil
	if !authoritative {
		_, closer, err := snapshot.Get(coreMetaKey)
		if err == nil {
			authoritative = true
			if err = closer.Close(); err != nil {
				return nil, nil, err
			}
		} else if !errors.Is(err, pebble.ErrNotFound) {
			return nil, nil, err
		}
	}
	for valid := it.First(); valid; valid = it.Next() {
		authoritative = true
		if err := consume(string(it.Key()), nil, it.Value()); err != nil {
			return nil, nil, err
		}
	}
	if !authoritative {
		inventory = nil
	}
	slices.Sort(scopes)
	return inventory, scopes, it.Error()
}

// Legacy descriptors walk physical scopes in key order once. Probing every virtual shard
// separately for every descriptor rereads SST blocks after the working set grows
// beyond the block cache. Atomic bindings still decide which scopes are live.
func initialRollupInventory(ctx context.Context, snapshot *pebble.Snapshot, known *RollupInventory, retired moveRetirements) (map[string][]string, error) {
	type identity struct {
		group     v2part.Group
		partition int64
		part      v2part.PartID
	}
	type binding struct {
		id    string
		scope v2part.Scope
	}
	pending := map[identity][]binding{}
	inventory := map[string][]string{}
	if known == nil {
		var err error
		known, err = loadRollupInventory(ctx, snapshot)
		if err != nil {
			return nil, err
		}
	}
	for id, d := range known.bindings {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if descriptorByID(*d) {
			continue // ID-keyed descriptors always carry their vshards
		}
		k := identity{d.Scope.Group, d.Scope.Partition, d.Scope.Part}
		pending[k] = append(pending[k], binding{id, d.Scope})
	}
	if len(pending) == 0 {
		_, closer, err := snapshot.Get(coreMetaKey)
		if err == nil {
			return inventory, closer.Close()
		}
		if errors.Is(err, pebble.ErrNotFound) {
			return nil, nil
		}
		return nil, err
	}
	prefix := []byte{'G', 'C', 'P', 3}
	data, err := newArchiveIterSelected(ctx, snapshot, &pebble.IterOptions{LowerBound: prefix, UpperBound: v2part.PrefixEnd(prefix)}, nil, known.descriptors()...)
	if err != nil {
		return nil, err
	}
	defer data.Close()
	for valid := data.First(); valid; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key, err := v2part.Decode(data.Key())
		if err != nil {
			return nil, err
		}
		scope, err := v2part.PartitionPrefixForGroup(key.Group, key.VShard, key.Partition)
		if err != nil {
			return nil, err
		}
		scope = append(scope, key.Part[:]...)
		for _, b := range pending[identity{key.Group, key.Partition, key.Part}] {
			if b.scope.VShard == v2part.GroupVShard || b.scope.VShard == key.VShard {
				scopes := inventory[b.id]
				if !retired.contains(key.Group, key.VShard) {
					scopes = append(scopes, string(scope))
				}
				inventory[b.id] = scopes
			}
		}
		valid = data.SeekGE(v2part.PrefixEnd(scope))
	}
	if err := data.Error(); err != nil {
		return nil, err
	}
	for _, bindings := range pending {
		for _, b := range bindings {
			if _, found := inventory[b.id]; !found {
				return nil, errors.New("sealed descriptor has no rollup scopes")
			}
		}
	}
	return inventory, nil
}

// AwaitHydration waits before a reader uses this owner's policies or names.
// A nil inventory belongs to a standalone/eager reader and needs no fence.
func (s *RollupInventory) AwaitHydration(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s != nil && s.hydrate != nil {
		if err := s.hydrate(); err != nil {
			return err
		}
	}
	return ctx.Err()
}
