package v2core

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2convert"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2dict"
)

func admitDictionary(ctx context.Context, r v2convert.Receipt, path string, selected []string) (_ []nameBinding, _ *packedCatalog, err error) {
	if len(r.Dictionary) == 0 && path == "" && r.KeyPolicy == "" {
		return nil, nil, nil
	}
	if path == "" || len(r.Dictionary) != len(selected) {
		return nil, nil, errors.New("the converter receipt and its dictionary must cover the same names")
	}
	d, err := v2dict.OpenReadOnly(path)
	if err != nil {
		return nil, nil, err
	}
	defer func() { err = errors.Join(err, d.Close()) }()
	wanted := make(map[string]bool, len(selected))
	for _, name := range selected {
		wanted[name] = true
	}
	checks := make([]v2dict.NameID, 0, len(r.Dictionary))
	names := make([]nameBinding, 0, len(r.Dictionary))
	for _, entry := range r.Dictionary {
		if err := ctx.Err(); err != nil {
			return nil, nil, err
		}
		name, err := entry.ExactName()
		if err != nil {
			return nil, nil, err
		}
		if !wanted[name] || partsformat.Route(partsformat.ID(name)) != entry.VShard ||
			(r.KeyPolicy == "") != (len(entry.Policy) == 0) || (r.KeyPolicy == "" && entry.NameBase64 != "") {
			return nil, nil, fmt.Errorf("invalid converter dictionary binding for %q", name)
		}
		delete(wanted, name)
		checks = append(checks, v2dict.NameID{VShard: entry.VShard, ID: entry.ID, Name: name})
		if r.KeyPolicy == "" {
			names = append(names, nameBinding{nameID: nameID{r.Group, entry.VShard, entry.ID}, Name: name})
		}
	}
	if err := d.CheckNames(string(r.Group), checks); err != nil {
		return nil, nil, err
	}
	if r.KeyPolicy == v2convert.PackedKeys {
		bindings, err := r.PackedBindings()
		if err != nil {
			return nil, nil, err
		}
		c, err := newPackedCatalog(r.Group, r.DictionarySHA256, bindings)
		return nil, c, err
	}
	return names, nil, nil
}
