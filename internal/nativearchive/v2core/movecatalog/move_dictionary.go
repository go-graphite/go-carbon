package movecatalog

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
)

// MoveKey is the routed logical name carried by a verified copy receipt.
type MoveKey struct {
	Name   string `json:"name"`
	Group  string `json:"group"`
	VShard uint32 `json:"vshard"`
	Epoch  uint64 `json:"write_epoch"`
}

// MoveSource binds the donor's packed ID to the verified application policy.
// Prometheus metric-name entries have no global source ID or Graphite policy.
// Its immutable part indexes continue to qualify local series IDs by part.
type MoveSource struct {
	ID           uint64 `json:"source_id,omitempty"`
	PolicySHA256 string `json:"policy_sha256,omitempty"`
}

// MoveName maps a copied name to an existing or reserved destination ID.
// Reserved bindings do not enter the active dictionary during staging.
type MoveName struct {
	MoveKey
	MoveSource
	DestinationID uint64 `json:"destination_id"`
}

// A packed offline owner uses group index one. Use the same on-disk ID
// layout as the committed native catalog.
const packedOwnerGroup = uint16(1)

func packedOwnerID(shard uint16, local uint32) uint64 {
	return 1<<63 | uint64(packedOwnerGroup)<<48 | uint64(shard)<<32 | uint64(local)
}

type moveDictionary struct {
	byName map[string]MoveSource
	byID   map[uint64]string
	next   map[uint16]uint64
}

func (d moveDictionary) reserve(name string, binding MoveSource) error {
	group, shard, local := v2core.UnpackID(binding.ID)
	if !v2core.IsPackedID(binding.ID) || group != packedOwnerGroup || shard != partsformat.Route(partsformat.ID(name)) {
		return fmt.Errorf("invalid destination ID for %q", name)
	}
	if old := d.byID[binding.ID]; old != "" && old != name {
		return fmt.Errorf("destination ID for %q already belongs to %q", name, old)
	}
	if old, exists := d.byName[name]; exists && old != binding {
		return fmt.Errorf("destination binding or policy changed for %q", name)
	}
	d.byName[name] = binding
	d.byID[binding.ID] = name
	d.next[shard] = max(d.next[shard], uint64(local)+1)
	return nil
}

// Remap builds a deterministic reservation overlay from the active catalog
// and previously committed move intents. A source ID never participates in
// allocation. Conflicting policies cannot share an existing destination ID.
func (m *MoveOwner) Remap(ctx context.Context, keys []MoveKey, source map[string]MoveSource, reserved []MoveName) ([]MoveName, error) {
	d := moveDictionary{maps.Clone(m.names), make(map[uint64]string), make(map[uint16]uint64)}
	for name, binding := range d.byName {
		if err := d.reserve(name, binding); err != nil {
			return nil, err
		}
	}
	for _, r := range reserved {
		if err := d.reserve(r.Name, MoveSource{r.DestinationID, r.PolicySHA256}); err != nil {
			return nil, err
		}
	}
	if len(keys) == 0 || len(keys) != len(source) {
		return nil, errors.New("copy placement and source dictionary have different key sets")
	}
	out := make([]MoveName, 0, len(keys))
	last := ""
	for _, key := range keys {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		from, ok := source[key.Name]
		if !ok || key.Name <= last || key.Group == "" || key.Epoch == 0 || uint32(partsformat.Route(partsformat.ID(key.Name))) != key.VShard {
			return nil, fmt.Errorf("invalid or unmatched move key %q", key.Name)
		}
		last = key.Name
		to, found := d.byName[key.Name]
		if !found {
			shard := partsformat.Route(partsformat.ID(key.Name))
			if d.next[shard] >= math.MaxUint32 {
				return nil, fmt.Errorf("destination dictionary exhausted for shard %d", shard)
			}
			to = MoveSource{packedOwnerID(shard, uint32(d.next[shard])), from.PolicySHA256}
			if err := d.reserve(key.Name, to); err != nil {
				return nil, err
			}
		}
		if to.PolicySHA256 != from.PolicySHA256 {
			return nil, fmt.Errorf("incompatible destination policy for %q", key.Name)
		}
		out = append(out, MoveName{MoveKey: key, MoveSource: from, DestinationID: to.ID})
	}
	return out, nil
}

// ReadMoveDictionary recovers donor IDs from a sealed, packed native copy.
func ReadMoveDictionary(ctx context.Context, path string) (_ map[string]MoveSource, _ int, err error) {
	e, err := v2core.OpenReadOnly(ctx, path)
	if err != nil {
		return nil, 0, err
	}
	defer func() { err = errors.Join(err, e.Close()) }()
	c, err := readCatalog(ctx, e)
	if err != nil {
		return nil, 0, err
	}
	if !c.sealed {
		return nil, 0, errors.New("move source requires a sealed packed dictionary")
	}
	return c.names, c.parts, nil
}
