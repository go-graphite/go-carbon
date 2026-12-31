package v2core

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/cockroachdb/pebble"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2dict"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

var packedPrefix = []byte{255, 'V', '2', 'K', 0}
var packedLimit = []byte{255, 'V', '2', 'K', 1}

type packedHeader struct {
	Group            v2part.Group
	DictionarySHA256 string
	Names            int
}

type packedCatalog struct {
	header packedHeader
	byID   map[uint64]ApplicationPolicy
	byName map[string]uint64
}

func newPackedCatalog(group v2part.Group, digest string, bindings []v2dict.PolicyBinding) (*packedCatalog, error) {
	if len(bindings) > maxParts {
		return nil, errors.New("packed catalog exceeds name limit")
	}
	actual, err := v2dict.BindingDigest(string(group), bindings)
	if err != nil {
		return nil, err
	}
	if digest != actual {
		return nil, errors.New("packed dictionary digest differs from policy bindings")
	}
	c := &packedCatalog{
		header: packedHeader{Group: group, DictionarySHA256: digest, Names: len(bindings)},
		byID:   make(map[uint64]ApplicationPolicy, len(bindings)), byName: make(map[string]uint64, len(bindings)),
	}
	for _, b := range bindings {
		if _, exists := c.byName[b.Name]; exists {
			return nil, fmt.Errorf("duplicate packed catalog name %q", b.Name)
		}
		policy, err := parseApplicationPolicy(group, b.Name, b.Definition)
		if err != nil {
			return nil, fmt.Errorf("application policy for %q: %w", b.Name, err)
		}
		id := packID(b.VShard, b.ID)
		c.byID[id], c.byName[b.Name] = policy, id
	}
	return c, nil
}

func (c *packedCatalog) write(batch *pebble.Batch) error {
	for id, p := range c.byID {
		key := binary.BigEndian.AppendUint64(bytes.Clone(packedPrefix), id)
		value := binary.BigEndian.AppendUint32(nil, uint32(len(p.Name)))
		value = append(value, p.Name...)
		value = append(value, p.definition...)
		if err := batch.Set(key, value, nil); err != nil {
			return err
		}
	}
	return nil
}

func readPackedCatalog(ctx context.Context, db *pebble.DB, header packedHeader) (_ *packedCatalog, err error) {
	if header.Names <= 0 || header.Names > maxParts {
		return nil, errors.New("invalid packed catalog name count")
	}
	it, err := db.NewIter(&pebble.IterOptions{LowerBound: packedPrefix, UpperBound: packedLimit})
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, it.Close()) }()
	bindings := make([]v2dict.PolicyBinding, 0, min(header.Names, 1024))
	for valid := it.First(); valid; valid = it.Next() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		key := it.Key()
		if len(key) != len(packedPrefix)+8 || len(bindings) == header.Names {
			return nil, errors.New("invalid packed catalog key or name count")
		}
		id := binary.BigEndian.Uint64(key[len(packedPrefix):])
		group, shard, local := UnpackID(id)
		if !IsPackedID(id) || group != packedGroup {
			return nil, errors.New("invalid packed catalog group index")
		}
		value, err := it.ValueAndErr()
		if err != nil {
			return nil, err
		}
		if len(value) < 5 {
			return nil, errors.New("invalid packed catalog value length")
		}
		n := binary.BigEndian.Uint32(value)
		if n == 0 || n > v2part.MaxNameBytes || int(n) > len(value)-4 {
			return nil, errors.New("invalid packed catalog name length")
		}
		bindings = append(bindings, v2dict.PolicyBinding{
			NameID:     v2dict.NameID{VShard: shard, ID: local, Name: string(value[4 : 4+n])},
			Definition: bytes.Clone(value[4+n:]),
		})
	}
	if err := it.Error(); err != nil {
		return nil, err
	}
	if len(bindings) != header.Names {
		return nil, errors.New("missing packed catalog bindings")
	}
	return newPackedCatalog(header.Group, header.DictionarySHA256, bindings)
}
