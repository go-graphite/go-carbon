package v2dict

import (
	"cmp"
	"fmt"
	"slices"
)

type NameID struct {
	VShard uint16
	ID     uint32
	Name   string
}

// CheckNames validates exact bindings against a single committed dictionary
// view. Pending assignments cannot authorize a catalog that survives reopen.
func (d *Dict) CheckNames(group string, names []NameID) error {
	names = slices.Clone(names)
	slices.SortFunc(names, compareIDs)
	d.mu.RLock()
	defer d.mu.RUnlock()
	if err := d.check(); err != nil {
		return err
	}
	var it committedIDs
	for i, n := range names {
		if i == 0 || n.VShard != names[i-1].VShard {
			scope, err := scopeKey(group, n.VShard)
			if err != nil {
				return err
			}
			it = committedIDs{key: scope, levels: d.levels}
		}
		name, found, err := it.lookup(n.ID)
		if err != nil {
			return err
		}
		if !found || name != n.Name {
			return fmt.Errorf("v2dict: name/ID mismatch for %q in shard %d", n.Name, n.VShard)
		}
		// The reverse column is an index. Check the newest exact forward
		// entry as well, so disagreement cannot authorize reuse of an ID.
		key, err := makeKey(group, n.VShard, name)
		if err != nil {
			return err
		}
		id, found, err := d.lookupLevels(key)
		if err != nil {
			return err
		}
		if !found || id != n.ID {
			return fmt.Errorf("v2dict: inconsistent index for %q", n.Name)
		}
	}
	return nil
}

func compareIDs(a, b NameID) int {
	if c := cmp.Compare(a.VShard, b.VShard); c != 0 {
		return c
	}
	return cmp.Compare(a.ID, b.ID)
}
