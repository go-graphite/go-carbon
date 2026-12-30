package prompart

import (
	"cmp"
	"maps"
	"slices"
)

type compactOmission struct {
	First, Last uint64
	MaxMS       int64
}

func (o catalogOwner) validCompactCoverage() bool {
	if (len(o.Omitted) == 0) != (o.RetainedBeforeMS == 0) ||
		(len(o.Omitted) == 0) != (len(o.SealedEnds) == 0) {
		return false
	}
	for tenant, end := range o.SealedEnds {
		if tenant == "" || end > o.RetainedBeforeMS {
			return false
		}
	}
	var last uint64
	var i int
	for _, gap := range o.Omitted {
		if gap.First <= last || gap.Last < gap.First || gap.Last > o.LooseAfter || gap.MaxMS >= o.RetainedBeforeMS {
			return false
		}
		before := last
		for i < len(o.Generations) && o.Generations[i].First < gap.First {
			g := o.Generations[i]
			if g.First != last+1 {
				return false
			}
			last = g.Last
			i++
		}
		if gap.First != last+1 || before != 0 && before == last {
			return false // Adjacent omissions are represented by a single interval.
		}
		last = gap.Last
	}
	for _, g := range o.Generations[i:] {
		if g.First != last+1 {
			return false
		}
		last = g.Last
	}
	return last == o.LooseAfter
}

func (o catalogOwner) omits(first, last uint64, maxMS int64) bool {
	i, _ := slices.BinarySearchFunc(o.Omitted, first, func(gap compactOmission, first uint64) int {
		if gap.Last < first {
			return -1
		}
		return 1
	})
	return i < len(o.Omitted) && o.Omitted[i].First <= first && o.Omitted[i].Last >= last && o.Omitted[i].MaxMS >= maxMS
}

func (o catalogOwner) preservesOmissions(old catalogOwner) bool {
	for _, span := range old.Omitted {
		if !o.omits(span.First, span.Last, span.MaxMS) {
			return false
		}
	}
	for tenant, end := range old.SealedEnds {
		if sealed, ok := o.SealedEnds[tenant]; !ok || sealed < end {
			return false
		}
	}
	return true
}

func (o catalogOwner) omitsGeneration(g catalogGeneration) bool {
	if len(g.Tenants) == 0 || !g.expiresBefore(o.RetainedBeforeMS) {
		return false
	}
	for _, tenant := range g.Tenants {
		end, ok := o.SealedEnds[tenant.Tenant]
		if !ok || end <= tenant.MaxMS || !o.omits(g.First, g.Last, tenant.MaxMS) {
			return false
		}
	}
	return true
}

func (o *catalogOwner) omitCompactGenerations(expired []CatalogExpiryGeneration, cutoff int64) {
	o.RetainedBeforeMS = cutoff
	o.SealedEnds = maps.Clone(o.SealedEnds)
	if o.SealedEnds == nil {
		o.SealedEnds = make(map[string]int64)
	}
	gaps := slices.Clone(o.Omitted)
	o.Generations = slices.DeleteFunc(slices.Clone(o.Generations), func(g catalogGeneration) bool {
		i, ok := slices.BinarySearchFunc(expired, g.Last, func(e CatalogExpiryGeneration, last uint64) int {
			return cmp.Compare(e.Last, last)
		})
		if !ok || expired[i].Manifest != g.Manifest {
			return false
		}
		gaps = append(gaps, compactOmission{First: g.First, Last: g.Last, MaxMS: expired[i].MaxMS})
		for _, t := range g.Tenants {
			if before, ok := o.SealedEnds[t.Tenant]; !ok || t.MaxMS+1 > before {
				o.SealedEnds[t.Tenant] = t.MaxMS + 1
			}
		}
		return true
	})
	slices.SortFunc(gaps, func(a, b compactOmission) int { return cmp.Compare(a.First, b.First) })
	o.Omitted = gaps[:0]
	for _, gap := range gaps {
		if n := len(o.Omitted); n != 0 && o.Omitted[n-1].Last+1 == gap.First {
			o.Omitted[n-1].Last = gap.Last
			o.Omitted[n-1].MaxMS = max(o.Omitted[n-1].MaxMS, gap.MaxMS)
		} else {
			o.Omitted = append(o.Omitted, gap)
		}
	}
}
