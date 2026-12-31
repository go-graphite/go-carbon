package v2core

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"slices"
	"unicode/utf8"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// ApplicationPolicy is the immutable schema and aggregation policy of a
// packed catalog binding.
type ApplicationPolicy struct {
	Name             string
	Group            v2part.Group
	config           sealrollup.Config
	definition       []byte
	digest           v2part.Digest
	definitionDigest v2part.Digest
}

// Config returns an independent copy of the validated schema.
func (p ApplicationPolicy) Config() sealrollup.Config {
	c := p.config
	c.Archives = slices.Clone(c.Archives)
	return c
}

func parseApplicationPolicy(group v2part.Group, name string, definition []byte) (ApplicationPolicy, error) {
	var config sealrollup.Config
	if err := json.Unmarshal(definition, &config); err != nil {
		return ApplicationPolicy{}, err
	}
	if err := config.Validate(); err != nil {
		return ApplicationPolicy{}, err
	}
	canonical, err := json.Marshal(config)
	if err != nil {
		return ApplicationPolicy{}, err
	}
	if !bytes.Equal(definition, canonical) || len(config.Archives) > partsformat.IDArchiveLimit {
		return ApplicationPolicy{}, errors.New("invalid packed application policy")
	}

	return ApplicationPolicy{
		Name: name, Group: group, config: config, definition: canonical,
		digest: sealrollup.PolicyDigest(config), definitionDigest: sha256.Sum256(canonical),
	}, nil
}

func (p ApplicationPolicy) checkRow(k v2part.Key, value []byte) error {
	if k.Archive != v2part.MetadataArchive {
		if uint64(k.Archive) >= uint64(len(p.config.Archives)) || k.BlockStart >= p.config.Archives[k.Archive].Count {
			return errors.New("packed row falls outside its application policy")
		}
		return nil
	}
	// The converter's RUM3 envelope retains the source native ID and the
	// embedded policy. Verify it against the policy bound to the packed ID.
	if k.BlockStart != 0 || len(value) < 106 ||
		!bytes.Equal(value[:6], []byte{'R', 'U', 'M', 3, 3, 0}) ||
		binary.BigEndian.Uint64(value[6:]) == 0 ||
		!bytes.Equal(value[70:102], p.digest[:]) ||
		uint64(binary.BigEndian.Uint32(value[102:106])) != uint64(len(value)-106) || !utf8.Valid(value[106:]) {
		return errors.New("invalid packed policy envelope")
	}
	var embedded struct {
		Name      string
		Group     v2part.Group
		Config    json.RawMessage
		NameBytes []byte
	}
	if err := json.Unmarshal(value[106:], &embedded); err != nil {
		return err
	}
	if embedded.NameBytes != nil {
		if embedded.Name != "" || utf8.Valid(embedded.NameBytes) {
			return errors.New("invalid packed policy envelope byte name")
		}
		embedded.Name = string(embedded.NameBytes)
	}
	if embedded.Name != p.Name || embedded.Group != p.Group || !bytes.Equal(embedded.Config, p.definition) {
		return errors.New("packed envelope disagrees with catalog policy")
	}
	return nil
}
