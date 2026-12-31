package v2core

import (
	"errors"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

func (c *packedCatalog) keyPolicy(k v2part.Key) (ApplicationPolicy, error) {
	if c == nil || !k.ByID || k.Group != c.header.Group {
		return ApplicationPolicy{}, errors.New("part key has no matching packed catalog")
	}
	p, ok := c.byID[packID(k.VShard, k.Local)]
	if !ok {
		return ApplicationPolicy{}, errors.New("unknown packed dictionary ID")
	}
	return p, nil
}

func (c *packedCatalog) checkDescriptor(d v2part.Descriptor) error {
	if c == nil {
		if d.DictionarySHA256 != "" {
			return errors.New("ID-keyed part requires its packed catalog")
		}
		return nil
	}
	if d.Scope.Group != c.header.Group || d.DictionarySHA256 != c.header.DictionarySHA256 {
		return errors.New("part dictionary differs from its packed catalog")
	}
	return nil
}

type archiveDefinition struct {
	archive uint32
	digest  v2part.Digest
}

// packedRows verifies that every occupied name in a part has the policy
// envelope and archive coverage declared by its admitted catalog binding.
type packedRows struct {
	catalog     *packedCatalog
	names       map[string]bool
	definitions map[archiveDefinition]struct{}
}

func (r *packedRows) name(k v2part.Key, value []byte) (string, error) {
	policy, err := r.catalog.keyPolicy(k)
	if err != nil {
		return "", err
	}
	if err := policy.checkRow(k, value); err != nil {
		return "", err
	}
	if k.Archive == v2part.MetadataArchive {
		r.names[policy.Name] = true
		for i := range policy.config.Archives {
			r.definitions[archiveDefinition{uint32(i), policy.definitionDigest}] = struct{}{}
		}
	} else if _, exists := r.names[policy.Name]; !exists {
		r.names[policy.Name] = false
	}
	return policy.Name, nil
}

func (r *packedRows) checkCoverage(coverage v2part.Coverage) error {
	for _, found := range r.names {
		if !found {
			return errors.New("packed part lacks a policy envelope")
		}
	}
	for _, policy := range coverage.Policies {
		key := archiveDefinition{policy.Archive, policy.Digest}
		if _, ok := r.definitions[key]; !ok {
			return errors.New("packed archive coverage disagrees with catalog policy")
		}
		delete(r.definitions, key)
	}
	if len(r.definitions) != 0 {
		return errors.New("packed part lacks archive policy coverage")
	}
	return nil
}

// namedRows restores name keys at the snapshot boundary for consumers of the
// existing logical row format. Visit order is still the packed SST order.
func (c *packedCatalog) namedRows(visit func(v2part.Row) error) func(v2part.Row) error {
	return func(row v2part.Row) error {
		k, err := v2part.Decode(row.Key)
		if err != nil {
			return err
		}
		p, err := c.keyPolicy(k)
		if err != nil {
			return err
		}
		k.ByID, k.Local, k.Metric = false, 0, v2part.ID(p.Name)
		row.Key, err = partsformat.Encode(k)
		if err != nil {
			return err
		}
		return visit(row)
	}
}
