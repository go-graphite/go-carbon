package prompart

import (
	"cmp"
	"slices"
)

// An immutable root authenticates the replaced identities even after a
// reader or mirror skips that root. The containing owner supplies the scope.
type catalogReplacement struct {
	Previous string
	Children []catalogGeneration
	Merged   catalogGeneration
}

func sameCatalogGeneration(a, b catalogGeneration) bool {
	return a.First == b.First && a.Last == b.Last && a.Precedence == b.Precedence &&
		a.Revision == b.Revision && a.Manifest == b.Manifest && a.Seal == b.Seal &&
		a.Recovery == b.Recovery && a.SourceProof == b.SourceProof && slices.Equal(a.Tenants, b.Tenants)
}

func sameCatalogReplacement(a, b catalogReplacement) bool {
	return a.Previous == b.Previous && sameCatalogGeneration(a.Merged, b.Merged) &&
		slices.EqualFunc(a.Children, b.Children, sameCatalogGeneration)
}

func (r catalogReplacement) valid() bool {
	g := r.Merged
	_, previousOK := catalogDigest(r.Previous)
	_, mergedOK := catalogDigest(g.Manifest)
	if !previousOK || len(r.Children) < 2 || len(r.Children) > floatArchiveCompactFanIn ||
		g.First == 0 || !mergedOK || g.Revision != 1 || g.Precedence != g.Last ||
		g.Seal || g.Recovery != "" || g.SourceProof != "" {
		return false
	}
	bounds := make(map[string]catalogTenant)
	last := g.First - 1
	for _, child := range r.Children {
		_, childOK := catalogDigest(child.Manifest)
		if last >= g.Last || child.First != last+1 || child.Last < child.First || child.Last > g.Last ||
			child.Manifest == g.Manifest || !childOK || child.Revision != 1 ||
			child.Precedence != child.Last || child.Seal || child.Recovery != "" ||
			child.SourceProof != "" && !validRetentionDigest(child.SourceProof) {
			return false
		}
		last = child.Last
		var previous string
		for _, t := range child.Tenants {
			if t.Tenant <= previous || t.MinMS > t.MaxMS {
				return false
			}
			if old, ok := bounds[t.Tenant]; ok {
				t.MinMS, t.MaxMS = min(t.MinMS, old.MinMS), max(t.MaxMS, old.MaxMS)
			}
			previous, bounds[t.Tenant] = t.Tenant, t
		}
	}
	return last == g.Last && slices.Equal(g.Tenants, sortedCatalogTenants(bounds))
}

// Replay just the coverage an older reader knew. It can have missed one or
// more appended children, but each child intersecting its floor must match.
func (o catalogOwner) applyReplacement(r catalogReplacement) (catalogOwner, bool) {
	if r.Merged.First > o.LooseAfter {
		return o, true
	}
	i, ok := slices.BinarySearchFunc(o.Generations, r.Merged.First, func(g catalogGeneration, first uint64) int {
		return cmp.Compare(g.First, first)
	})
	if !ok {
		return o, false
	}
	n := 0
	for _, child := range r.Children {
		if child.First > o.LooseAfter {
			break
		}
		if i+n >= len(o.Generations) || !sameCatalogGeneration(o.Generations[i+n], child) {
			return o, false
		}
		n++
	}
	o.Generations = slices.Replace(slices.Clone(o.Generations), i, i+n, r.Merged)
	o.LooseAfter = max(o.LooseAfter, r.Merged.Last)
	return o, true
}

// Reconstruct the immediate predecessor, including the unchanged cutoff,
// floors and other ranges. The owner CAS accepts this exact transition only.
func (c queryCatalog) replacesRoot(prior string) bool {
	o := c.Owners[0]
	n := len(o.Replacements)
	if n == 0 || o.Replacements[n-1].Previous != prior {
		return false
	}
	r := o.Replacements[n-1]
	i, ok := compactGenerationIndex(o.Generations, r.Merged)
	if !ok {
		return false
	}
	o.Generations = slices.Replace(slices.Clone(o.Generations), i, i+1, r.Children...)
	o.Replacements = o.Replacements[:n-1]
	c.Owners = []catalogOwner{o}
	_, pin, err := catalogRootBytes(c)
	return err == nil && pin == mustCatalogPin(prior)
}
