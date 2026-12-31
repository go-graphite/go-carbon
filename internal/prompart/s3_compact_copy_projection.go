package prompart

import (
	"encoding/hex"
	"slices"
)

// finalCompactPrefix stops at the first unpublished merge. A later closed
// span cannot advance a mirror past an earlier unfinished generation.
func (o catalogOwner) finalCompactPrefix() int {
	final := make(map[string]catalogGeneration, len(o.Replacements))
	for _, r := range o.Replacements {
		final[r.Merged.Manifest] = r.Merged
	}
	for i, g := range o.Generations {
		if !sameCatalogGeneration(g, final[g.Manifest]) {
			return i
		}
	}
	return len(o.Generations)
}

func finalCompactCopyRoot(current committedCatalog) (committedCatalog, []byte, error) {
	if len(current.root.Owners) != 1 {
		return committedCatalog{}, nil, ErrS3CatalogCoverage
	}
	o := current.root.Owners[0]
	n := o.finalCompactPrefix()
	if n == len(o.Generations) {
		return current, nil, nil
	}
	o.LooseAfter = o.Generations[n].First - 1
	if o.LooseAfter == 0 {
		return committedCatalog{}, nil, nil
	}
	o.Generations = o.Generations[:n]
	o.Replacements = slices.DeleteFunc(slices.Clone(o.Replacements), func(r catalogReplacement) bool {
		return r.Merged.Last > o.LooseAfter
	})
	root := current.root
	root.Owners = []catalogOwner{o}
	raw, pin, err := catalogRootBytes(root)
	if err != nil {
		return committedCatalog{}, nil, err
	}
	return committedCatalog{root: root, pointer: catalogPointer{Root: hex.EncodeToString(pin[:]), Floors: root.floors()}}, raw, nil
}
