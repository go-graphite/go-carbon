package v2placement

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"slices"
)

// BootstrapSpec describes the frozen legacy routing. Slots are ordered, and
// repeated incarnations and explicit blackholes preserve legacy positions.
type BootstrapSpec struct {
	Domain     string        `json:"domain"`
	Operation  string        `json:"operation"`
	Span       uint32        `json:"span"`
	Namespaces []Namespace   `json:"namespaces"`
	Replicas   []ReplicaSpec `json:"replicas"`
	Stores     []Store       `json:"stores"`
}

type ReplicaSpec struct {
	ID        string   `json:"id"`
	Slots     []string `json:"slots"`
	Producers []Lane   `json:"producers"`
}

// Derive reads a bootstrap spec and returns the canonical revision-one map.
// Order is significant only within a replica's legacy slot list.
func Derive(r io.Reader) (Document, error) {
	var spec BootstrapSpec
	if err := decodeJSON(r, &spec); err != nil {
		return Document{}, err
	}
	d := Document{
		Schema: Version, Domain: spec.Domain, Operation: spec.Operation, Revision: 1,
		Routing: Routing{NameVersion: NameVersion, Span: spec.Span, Namespaces: spec.Namespaces},
		Stores:  spec.Stores,
	}
	slices.SortFunc(d.Stores, func(a, b Store) int { return cmp.Compare(a.ID, b.ID) })
	slices.SortFunc(d.Routing.Namespaces, func(a, b Namespace) int { return cmp.Compare(a.ID, b.ID) })
	slices.SortFunc(spec.Replicas, func(a, b ReplicaSpec) int { return cmp.Compare(a.ID, b.ID) })

	stores := make(map[string]Store, len(d.Stores))
	for _, s := range d.Stores {
		stores[s.ID] = s
	}
	producers := make(map[string][]Lane, len(spec.Replicas))
	for _, b := range spec.Replicas {
		if _, seen := producers[b.ID]; seen {
			return Document{}, fmt.Errorf("duplicate bootstrap replica %q", b.ID)
		}
		if err := validateLanes(b.Producers); err != nil {
			return Document{}, fmt.Errorf("replica %q: %w", b.ID, err)
		}
		for _, id := range b.Slots {
			store, ok := stores[id]
			if !ok {
				return Document{}, fmt.Errorf("replica %q: unknown bootstrap store %q", b.ID, id)
			}
			if !store.Blackhole && len(b.Producers) == 0 {
				return Document{}, fmt.Errorf("replica %q: writer inventory required", b.ID)
			}
		}
		slices.SortFunc(b.Producers, func(a, b Lane) int {
			return cmp.Or(cmp.Compare(a.Producer, b.Producer), cmp.Compare(a.Stream, b.Stream))
		})
		producers[b.ID] = b.Producers
		size := uint32(len(b.Slots))
		d.Bootstrap = append(d.Bootstrap, BootstrapReplica{ID: b.ID, Slots: b.Slots, JumpSize: size})
		d.Routing.JumpSizes = append(d.Routing.JumpSizes, size)
	}
	slices.Sort(d.Routing.JumpSizes)
	d.Routing.JumpSizes = slices.Compact(d.Routing.JumpSizes)

	// Account for the document envelope before expanding the cell product.
	envelope, err := json.Marshal(d)
	if err != nil {
		return Document{}, err
	}
	d.Groups, err = bootstrap(d.Routing, d.Bootstrap, documentLimit-len(envelope), func(b BootstrapReplica, id string) Replica {
		replica := Replica{ID: b.ID, Epoch: 1, Writer: id}
		if !stores[id].Blackhole {
			replica.Read, replica.CopySources = []string{id}, []string{id}
			replica.Producers = producers[b.ID]
		}
		return replica
	})
	if err != nil {
		return Document{}, err
	}
	return d, d.Validate()
}
