package v2convert

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2dict"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// PackedKeys opts in to dictionary-local GCI2 keys and a durable policy bound
// to the selected name/ID pairs. The empty policy writes portable GCP3 keys.
const PackedKeys = "packed"

// SelectedNames resolves the byte form used by packed exports that contain
// names JSON strings cannot represent.
func (r Receipt) SelectedNames() ([]string, error) {
	return exactNames(r.Names, r.NameBytes, r.KeyPolicy == PackedKeys)
}

func exactNames(names []string, raw [][]byte, packed bool) ([]string, error) {
	if len(raw) == 0 {
		return names, nil
	}
	if len(names) != 0 || !packed {
		return nil, errors.New("byte names require packed keys and replace Names")
	}
	names = make([]string, len(raw))
	for i, name := range raw {
		names[i] = string(name)
	}
	return names, nil
}

func (r *Receipt) encodeByteNames() {
	for _, name := range r.Names {
		if !utf8.ValidString(name) {
			r.NameBytes = make([][]byte, len(r.Names))
			for i, name := range r.Names {
				r.NameBytes[i] = []byte(name)
			}
			r.Names = nil
			break
		}
	}
	for i, entry := range r.Dictionary {
		if !utf8.ValidString(entry.Name) {
			r.Dictionary[i].NameBase64 = base64.StdEncoding.EncodeToString([]byte(entry.Name))
			r.Dictionary[i].Name = ""
		}
	}
}

// ExactName resolves the authoritative byte representation of a dictionary name.
func (e DictionaryEntry) ExactName() (string, error) {
	if e.NameBase64 == "" {
		return e.Name, nil
	}
	name, err := base64.StdEncoding.DecodeString(e.NameBase64)
	if err != nil || e.Name != "" || utf8.Valid(name) || base64.StdEncoding.EncodeToString(name) != e.NameBase64 {
		return "", errors.New("invalid or ambiguous dictionary byte name")
	}
	return string(name), nil
}

// PackedBindings returns the exact dictionary policy assertions of an export.
func (r Receipt) PackedBindings() ([]v2dict.PolicyBinding, error) {
	bindings := make([]v2dict.PolicyBinding, 0, len(r.Dictionary))
	for _, e := range r.Dictionary {
		name, err := e.ExactName()
		if err != nil {
			return nil, err
		}
		bindings = append(bindings, v2dict.PolicyBinding{
			NameID: v2dict.NameID{VShard: e.VShard, ID: e.ID, Name: name}, Definition: []byte(e.Policy),
		})
	}
	return bindings, nil
}

func (m *materializer) packKeys(ctx context.Context, entries []DictionaryEntry) error {
	ids := make(map[v2part.ID]uint32, len(entries))
	for _, entry := range entries {
		ids[v2part.ID(entry.Name)] = entry.ID
	}
	for _, part := range m.parts {
		for i := range part.rows {
			if err := ctx.Err(); err != nil {
				return err
			}
			row := &part.rows[i]
			key, err := partsformat.Decode(row.Key)
			if err != nil {
				return err
			}
			id, ok := ids[key.Metric]
			if !ok {
				return errors.New("missing admitted dictionary ID")
			}
			key.ByID, key.Local, key.Metric = true, id, ""
			row.Key, err = partsformat.Encode(key)
			if err != nil {
				return fmt.Errorf("pack native key: %w", err)
			}
		}
	}
	return nil
}
