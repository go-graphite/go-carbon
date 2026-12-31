package v2read

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"

	"github.com/go-graphite/go-carbon/internal/v2core"
)

// Metadata pins exactly the same publication used by render. It does not need
// a renderable time range and works for stored policies with no current points.
func (r *Reader) Metadata(ctx context.Context, name string) (Metric, error) {
	metric, _, err := r.MetadataWithMask(ctx, name)
	return metric, err
}

// MetadataWithMask reads discovery policy and reset authority from the same pins.
func (r *Reader) MetadataWithMask(ctx context.Context, name string) (Metric, bool, error) {
	return r.metadataWithMask(ctx, name, false)
}

// BaselineMetadata also returns expired policy so readmission keeps the installed
// baseline authority while the reset barrier prevents historical resurrection.
func (r *Reader) BaselineMetadata(ctx context.Context, name string) (Metric, error) {
	m, _, err := r.metadataWithMask(ctx, name, true)
	if err == nil && m.BaselineOrder == 0 {
		return Metric{}, ErrNotFound
	}
	return m, err
}

func (r *Reader) metadataWithMask(ctx context.Context, name string, includeExpired bool) (Metric, bool, error) {
	masked := false
	var result Metric
	found := false
	pins, err := r.loadOwners(ctx)
	if err != nil {
		return Metric{}, masked, err
	}
	defer releaseOwners(pins)
	views, errs := r.viewsForNames(ctx, pins, []string{name})
	for i, g := range views {
		if pins[i] == nil {
			continue
		}
		if errs[i] != nil {
			return Metric{}, masked, errs[i]
		}
		if g == nil {
			continue
		}
		m := g.lookup(name)
		if m != nil {
			masked = masked || masksClassic(m.meta)
		}
		if m != nil && (includeExpired || !m.meta.Expired) {
			if found {
				return Metric{}, masked, ErrNotFound
			}
			found = true
			result = m.renderMetric()
			result.BaselineOrder = m.meta.BaselineOrder
		}
	}
	if !found {
		return Metric{}, masked, ErrNotFound
	}
	return result, masked, nil
}

func (m *metricState) renderMetric() Metric {
	cfg := m.policy.Config
	archives := make([]Archive, len(cfg.Archives))
	for i, a := range cfg.Archives {
		archives[i] = Archive{Step: a.Step, Points: a.Count}
	}
	return Metric{ID: m.meta.ID, Archives: archives, XFilesFactor: cfg.XFilesFactor, AggregationMethod: aggregationName(cfg.Method)}
}

func masksClassic(meta v2core.RollupMetadata) bool {
	return meta.BaselineOrder > 0 || meta.Expired || meta.ResetOrder > 0
}

// Names projects the pinned reader publications, including admitted pending
// applications; producer-local mutable catalogs are never inspected.
func (r *Reader) Names(ctx context.Context) ([]string, error) {
	names, _, err := r.NamesWithMasks(ctx)
	return names, err
}

// NamesWithMasks projects visible names and classic reset barriers together.
// Each owner is pinned once; masks never sample a later publication than names.
// Owners are independent, so up to GOMAXPROCS of them discover at once.
// Mounted parts are read in bounded blocks. Errors surface in owner order.
func (r *Reader) NamesWithMasks(ctx context.Context) ([]string, map[string]bool, error) {
	pins, err := r.loadOwners(ctx)
	if err != nil {
		return nil, nil, err
	}
	defer releaseOwners(pins)
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	type owned struct {
		names, masked []string
		err           error
	}
	out := make([]owned, len(pins))
	slots := make(chan struct{}, runtime.GOMAXPROCS(0))
	var wg sync.WaitGroup
	for i, g := range pins {
		if g == nil {
			continue
		}
		wg.Go(func() {
			select {
			case slots <- struct{}{}:
				defer func() { <-slots }()
			case <-ctx.Done():
				out[i].err = ctx.Err()
				return
			}
			o := &out[i]
			visit := func(n string, meta v2core.RollupMetadata) {
				if masksClassic(meta) {
					o.masked = append(o.masked, n)
				}
				if !meta.Expired {
					o.names = append(o.names, n)
				}
			}
			d, err := g.discover(ctx)
			var overlap map[string]bool
			mounted := err == nil && g.parts.HasMounts()
			if mounted {
				o.names = make([]string, 0, g.parts.MountedNameCountHint())
				overlap, err = g.discoverMounted(ctx, d, visit)
			}
			if err == nil {
				// Ordinary renders already have direct part lookups. Copied
				// renders reuse the directory prepared for this publication.
				defer func() {
					g.cache.mu.Lock()
					if g.cache.index == d.sealed && !d.sealed.MatchesCopiedSnapshot(g.snapshot) {
						g.cache.index = nil
					}
					g.cache.mu.Unlock()
				}()
				err = d.sealed.MetadataContext(ctx, func(n string, _ v2core.RollupPolicy, meta v2core.RollupMetadata) {
					if overlap[n] {
						return
					}
					if pending := d.metrics[n]; pending != nil {
						meta = pending.meta
					}
					visit(n, meta)
				})
			}
			if err != nil {
				o.err = err
				cancel()
				return
			}
			for n, m := range d.metrics {
				if !overlap[n] {
					visit(n, m.meta)
				}
			}
			if mounted {
				sortMountedNames(o.names, 0, mountedSortMaxPartitions)
			} else {
				slices.Sort(o.names)
			}
			o.names = slices.Compact(o.names)
		})
	}
	wg.Wait()
	// The first failing owner cancels the rest; report its error, not theirs.
	var failed error
	for _, o := range out {
		if o.err != nil && (failed == nil || errors.Is(failed, context.Canceled) && !errors.Is(o.err, context.Canceled)) {
			failed = o.err
		}
	}
	if failed != nil {
		return nil, nil, failed
	}
	masks := make(map[string]bool)
	lists := make([][]string, len(out))
	for i, o := range out {
		lists[i] = o.names
		for _, n := range o.masked {
			masks[n] = true
		}
	}
	return MergeNames(lists...), masks, nil
}

func (g *generation) discoverMounted(ctx context.Context, local *generation, visit func(string, v2core.RollupMetadata)) (map[string]bool, error) {
	// Most moved names are visible without any lifecycle work. A pending
	// write or a donor lifecycle flag sends just that name to exact lookup.
	lookup := make([]string, 0, 256)
	flush := func() error {
		if len(lookup) == 0 {
			return nil
		}
		exact, err := g.forNames(ctx, lookup, &g.reader.stages)
		if err != nil {
			return err
		}
		for _, name := range lookup {
			if m := exact.lookup(name); m != nil {
				visit(name, m.meta)
			}
		}
		lookup = lookup[:0]
		return nil
	}
	// The local projection must skip names already resolved with the mounts.
	var overlap map[string]bool
	err := g.parts.VisitMountedNames(ctx, g.snapshot, func(name string, lifecycle bool) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		pending := local.metrics[name] != nil
		_, meta, sealed := local.sealed.LookupMetadata(name)
		if pending || sealed {
			if overlap == nil {
				overlap = make(map[string]bool)
			}
			overlap[name] = true
		}
		if pending || lifecycle {
			lookup = append(lookup, name)
			if len(lookup) == cap(lookup) {
				return flush()
			}
		} else {
			visit(name, meta)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return overlap, flush()
}

// MergeNames merges sorted, duplicate-free lists into one sorted list, keeping
// a name present in several lists once. The name range is cut into one span
// per processor at quantiles of the longest list; each span merges its slice
// of every list in pairwise rounds, so all rounds run in parallel, including
// the last ones, which one tree merges serially.
func MergeNames(lists ...[]string) []string {
	if len(lists) < 2 {
		return mergeRounds(slices.Clone(lists))
	}
	longest, total := lists[0], 0
	for _, l := range lists {
		total += len(l)
		if len(l) > len(longest) {
			longest = l
		}
	}
	var bounds []string
	for k, parts := 1, min(runtime.GOMAXPROCS(0), total/mergeSpanMin+1); k < parts; k++ {
		if b := longest[k*len(longest)/parts]; len(bounds) == 0 || b > bounds[len(bounds)-1] {
			bounds = append(bounds, b)
		}
	}
	if len(bounds) == 0 {
		return mergeRounds(slices.Clone(lists))
	}
	spans := make([][]string, len(bounds)+1)
	var wg sync.WaitGroup
	for k := range spans {
		wg.Go(func() {
			sub := make([][]string, 0, len(lists))
			for _, l := range lists {
				lo, hi := 0, len(l)
				if k > 0 {
					lo, _ = slices.BinarySearch(l, bounds[k-1])
				}
				if k < len(bounds) {
					hi, _ = slices.BinarySearch(l, bounds[k])
				}
				if lo < hi {
					sub = append(sub, l[lo:hi])
				}
			}
			spans[k] = mergeRounds(sub)
		})
	}
	wg.Wait()
	return slices.Concat(spans...)
}

// mergeSpanMin is the fewest names worth a parallel span.
const mergeSpanMin = 1 << 16

// mergeRounds merges lists (which it reuses) in pairwise rounds.
func mergeRounds(lists [][]string) []string {
	for len(lists) > 1 {
		next := lists[:0]
		for i := 0; i < len(lists); i += 2 {
			if i+1 == len(lists) {
				next = append(next, lists[i])
			} else {
				next = append(next, mergeTwo(lists[i], lists[i+1]))
			}
		}
		lists = next
	}
	if len(lists) == 0 {
		return nil
	}
	return lists[0]
}

func mergeTwo(a, b []string) []string {
	out := make([]string, 0, len(a)+len(b))
	for len(a) > 0 && len(b) > 0 {
		switch c := strings.Compare(a[0], b[0]); {
		case c < 0:
			out, a = append(out, a[0]), a[1:]
		case c > 0:
			out, b = append(out, b[0]), b[1:]
		default:
			out, a, b = append(out, a[0]), a[1:], b[1:]
		}
	}
	return append(append(out, a...), b...)
}

// loadOwners pins publications without starting any directory work.
func (r *Reader) loadOwners(ctx context.Context) ([]*generation, error) {
	// Requests own these pins until their synchronous work or callback ends.
	pins := make([]*generation, len(r.owners))
	ok := false
	defer func() {
		if !ok {
			releaseOwners(pins)
		}
	}()
	for i := range r.owners {
		for {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			g := r.owners[i].Load()
			if g == nil {
				break
			}
			if g.retain() {
				pins[i] = g
				break
			}
		}
	}
	ok = true
	return pins, nil
}

func releaseOwners(pins []*generation) {
	for _, g := range pins {
		if g != nil {
			g.release()
		}
	}
}

// Masked reports durable whole-name reset authority from the same pinned
// publication as the data. A reset keeps masking classic history after resume.
func (r *Reader) Masked(ctx context.Context, name string) (bool, error) {
	_, masked, err := r.metadataWithMask(ctx, name, true)
	if errors.Is(err, ErrNotFound) {
		err = nil
	}
	return masked, err
}

// AwaitHydration fences find's projected names on their physical owners. With
// no names (directory or negative lookup) it fences every owner. Exact render
// and metadata requests validate only their requested immutable rows.
func (r *Reader) AwaitHydration(ctx context.Context, names ...string) error {
	pins, err := r.loadOwners(ctx)
	if err != nil {
		return err
	}
	defer releaseOwners(pins)
	errs := make([]error, len(pins))
	selected := make([]bool, len(pins))
	for _, name := range names {
		selected[OwnerFor(name, len(pins))] = true
	}
	var wg sync.WaitGroup
	for i, g := range pins {
		if g != nil && (len(names) == 0 || selected[i]) {
			wg.Go(func() { errs[i] = g.inventory.AwaitHydration(ctx) })
		}
	}
	wg.Wait()
	return errors.Join(errs...)
}
