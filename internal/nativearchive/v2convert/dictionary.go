package v2convert

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2dict"
)

// DictionaryEntry binds a name in the receipt's placement group to the local
// ID assigned in its virtual shard. Packed exports also carry its policy.
type DictionaryEntry struct {
	Name       string
	VShard     uint16
	ID         uint32
	Policy     string `json:",omitempty"`
	NameBase64 string `json:",omitempty"`
}

func dictionaryPath(path, source, destination string) (string, error) {
	path, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	parent, err := filepath.EvalSymlinks(filepath.Dir(path))
	if err != nil {
		return "", err
	}
	path = filepath.Join(parent, filepath.Base(path))
	if within(source, path) || within(path, source) || within(destination, path) || within(path, destination) {
		return "", errors.New("dictionary, checkpoint, and destination must be disjoint")
	}
	return path, nil
}

func (m *materializer) assignDictionary(ctx context.Context, path string) (_ []DictionaryEntry, err error) {
	for _, name := range m.plan.Names {
		// Charge the receipt's entry and name in the same budget as the rows.
		m.remaining -= 32 + int64(len(name))
		if m.remaining < 0 {
			return nil, errors.New("conversion exceeds the materialized row byte limit with dictionary entries")
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dict, err := v2dict.Open(path, v2dict.Options{})
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, dict.Close()) }()
	entries := make([]DictionaryEntry, 0, len(m.plan.Names))
	group := string(m.plan.Group)
	for _, name := range m.plan.Names {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		shard := partsformat.Route(partsformat.ID(name))
		id, err := dict.Assign(group, shard, name)
		if err != nil {
			return nil, err
		}
		entries = append(entries, DictionaryEntry{Name: name, VShard: shard, ID: id, Policy: string(m.policies[name])})
	}
	if err := dict.Sync(); err != nil {
		return nil, err
	}
	names := make([]v2dict.NameID, 0, len(entries))
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		names = append(names, v2dict.NameID{VShard: e.VShard, ID: e.ID, Name: e.Name})
	}
	if err := dict.CheckNames(group, names); err != nil {
		return nil, err
	}
	return entries, nil
}
