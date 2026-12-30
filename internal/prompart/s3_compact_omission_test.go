package prompart

import (
	"strings"
	"testing"
)

func TestCompactCatalogOmissionWitness(t *testing.T) {
	generation := func(first, last uint64, digest, tenant string, maxMS int64) catalogGeneration {
		return catalogGeneration{First: first, Last: last, Precedence: last, Revision: 1,
			Manifest: strings.Repeat(digest, 64), Tenants: []catalogTenant{{Tenant: tenant, MinMS: 0, MaxMS: maxMS}}}
	}
	old, inside, live := generation(1, 2, "1", "old-only", 10), generation(3, 4, "2", "inner", 12), generation(5, 6, "3", "live", 20)
	root := func(generations ...catalogGeneration) queryCatalog {
		return queryCatalog{CompactOnly: true, Seals: "seals", Owners: []catalogOwner{{
			catalogFloor: catalogFloor{Owner: strings.Repeat("1", 32), LooseAfter: 6}, Generations: generations,
		}}}
	}
	prior := root(old, inside, live)
	omission := func(g catalogGeneration, maxMS int64) CatalogExpiryGeneration {
		return CatalogExpiryGeneration{catalogExpiryIdentity: catalogExpiryIdentity{First: g.First, Last: g.Last, Manifest: g.Manifest, MaxMS: maxMS}}
	}
	check := func(c queryCatalog, previous queryCatalog, accept bool) {
		t.Helper()
		if got := c.validate() == nil && c.follows(previous); got != accept {
			t.Fatalf("accepted = %v, want %v for %+v", got, accept, c.Owners[0])
		}
	}
	rootWithGap := root(old, inside, live)
	rootWithGap.Owners[0].omitCompactGenerations([]CatalogExpiryGeneration{omission(inside, 12)}, 20)
	check(rootWithGap, prior, true)
	check(prior, rootWithGap, false)
	rootWithoutWitness := root(old, live)
	rootWithoutWitness.Owners[0].RetainedBeforeMS = 20
	check(rootWithoutWitness, prior, false)
	forged := root(old, inside, live)
	forged.Owners[0].omitCompactGenerations([]CatalogExpiryGeneration{omission(inside, 11)}, 20)
	check(forged, prior, false)
	atCutoff := root(old, inside, live)
	atCutoff.Owners[0].omitCompactGenerations([]CatalogExpiryGeneration{omission(live, 20)}, 20)
	check(atCutoff, prior, false)
	allExpired := root(old, inside, live)
	allExpired.Owners[0].omitCompactGenerations([]CatalogExpiryGeneration{omission(old, 10), omission(inside, 12), omission(live, 20)}, 21)
	check(allExpired, rootWithGap, true)
	o := allExpired.Owners[0]
	if len(o.Omitted) != 1 || o.Omitted[0] != (compactOmission{First: 1, Last: 6, MaxMS: 20}) ||
		len(o.Generations) != 0 || o.SealedEnds["old-only"] != 11 {
		t.Fatalf("all-expired coverage lost ordinal or tenant state: %+v", o)
	}
	delete(o.SealedEnds, "inner")
	check(allExpired, rootWithGap, false)
}
