package v2placement

import (
	"fmt"
	"slices"
)

// Resolver indexes one replica domain for repeated, read-only name selection.
// It retains the map's slices. Treat the document and returned selections as
// immutable for the lifetime of the resolver.
type Resolver struct {
	routing  Routing
	replicas map[string]Replica
	digest   string
	revision uint64
}

func NewResolver(d Document, replica string) (*Resolver, error) {
	if err := d.Validate(); err != nil {
		return nil, err
	}
	if !slices.ContainsFunc(d.Bootstrap, func(b BootstrapReplica) bool { return b.ID == replica }) {
		return nil, fmt.Errorf("unknown placement replica %q", replica)
	}
	r := &Resolver{routing: d.Routing, replicas: make(map[string]Replica, len(d.Groups)), digest: d.Digest(), revision: d.Revision}
	for _, g := range d.Groups {
		for _, entry := range g.Replicas {
			if entry.ID == replica {
				r.replicas[g.Selector.GroupID()] = entry
				break
			}
		}
	}
	return r, nil
}

func (r *Resolver) MapDigest() string   { return r.digest }
func (r *Resolver) MapRevision() uint64 { return r.revision }

func (r *Resolver) Select(name string) (Selection, error) {
	selector, shard, err := r.routing.selectName(name)
	if err != nil {
		return Selection{}, err
	}
	group := selector.GroupID()
	replica, found := r.replicas[group]
	if !found {
		return Selection{}, fmt.Errorf("unmapped placement group %q", group)
	}
	return Selection{
		Group: group, Namespace: selector.Namespace, VShard: shard,
		Replica: replica, MapDigest: r.digest, Revision: r.revision,
	}, nil
}
