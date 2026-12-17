package prompart

import (
	"context"
	"crypto/sha256"
	"errors"
	"maps"
	"slices"

	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/prometheus/prometheus/model/labels"
)

type activePostingsKey struct {
	tenant   string
	matchers [sha256.Size]byte
}

// An entry owns labels and row ordinals for one selector. Part IDs resolve
// against the query's pinned inventory.
type activePostings struct {
	retired uint64
	seals   int
	bytes   int64
	tooBig  bool
	keys    []labels.Labels
	parts   map[v2part.PartID][]activeSelectRow
}

var errActivePostingsFull = errors.New("active seal postings exceed cache budget")

// Extend cached selectors on demand from the immutable per-seal indexes.
// Neither the owner writer nor recovery enumerates rows for this cache.
func (r *Reader) selectActivePostings(ctx context.Context, plan selectPlan) (*activeSealSelection, error) {
	cache := &r.activePostings
	if cache.budget <= cacheEntryOverhead {
		return nil, nil
	}
	seals := r.blocks[r.floatArchived:r.floatSealed]
	key := activePostingsKey{plan.tenant, plan.postingsID}
	old, _ := cache.get(key)
	if old != nil && old.retired == r.activeRetireVersion {
		if old.tooBig {
			return nil, nil
		}
		if old.seals == len(seals) {
			return old.selection(ctx)
		}
	}
	entry := &activePostings{
		retired: r.activeRetireVersion,
		seals:   len(seals),
		parts:   make(map[v2part.PartID][]activeSelectRow),
		bytes:   cacheEntryOverhead + int64(len(plan.tenant)),
	}
	start := 0
	if old != nil && old.retired == entry.retired && old.seals <= entry.seals {
		start = old.seals
		entry.parts = maps.Clone(old.parts)
		entry.keys = slices.Clone(old.keys)
		entry.bytes = old.bytes
	}
	ids := make(map[string]uint32, len(entry.keys))
	var identity []byte
	for id, key := range entry.keys {
		identity = activeLabelKey(key, identity[:0])
		ids[string(identity)] = uint32(id)
	}
	builder := labels.NewScratchBuilder(16)
	for _, seal := range seals[start:] {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if seal.manifest.Tenant != plan.tenant {
			continue
		}
		if len(seal.parts) != 1 || seal.parts[0].desc.Source.Stream != floatIntakeStream {
			return nil, nil
		}
		source := &seal.parts[0]
		part := source
		// Respect lazy recovery. Ordinary selects open only the parts that
		// intersect their own read windows.
		if source.floatLazy != nil {
			part = source.floatLazy.openedView()
			if part == nil {
				return nil, nil
			}
		}
		if part.sparse != nil || part.mapped != nil {
			return nil, nil
		}
		var hits []activeSelectRow
		entry.bytes += 96 // The part reference, map slot and slice.
		err := part.visitMatchingRows(ctx, plan, nil, r.caches, func(row int, _ run) error {
			var key labels.Labels
			if compact, ok := part.index.(*floatQueryIndex); ok {
				identity = compact.appendLabelKey(row, identity[:0])
			} else {
				key = part.labelsAt(row, &builder)
				identity = activeLabelKey(key, identity[:0])
			}
			id, found := ids[string(identity)]
			if !found {
				if key.IsEmpty() {
					key = part.labelsAt(row, &builder)
				}
				id = uint32(len(entry.keys))
				entry.keys = append(entry.keys, key)
				ids[string(identity)] = id
				entry.bytes += 64 + int64(key.ByteSize()) + int64(len(identity))
			}
			// Charge for both the backing slice and its spare capacity.
			entry.bytes += 16
			if !cache.fits(entry.bytes) {
				return errActivePostingsFull
			}
			hits = append(hits, activeSelectRow{ordinal: uint32(row), group: id})
			return nil
		})
		if errors.Is(err, errActivePostingsFull) || err == nil && !cache.fits(entry.bytes) {
			r.storeActivePostings(key, old, &activePostings{
				retired: entry.retired, tooBig: true, bytes: int64(len(plan.tenant)),
			})
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		entry.parts[source.desc.Part] = hits
	}
	r.storeActivePostings(key, old, entry)
	return entry.selection(ctx)
}

func (r *Reader) storeActivePostings(key activePostingsKey, old, entry *activePostings) {
	if old != nil {
		r.activePostings.removeMatching(func(other activePostingsKey) bool { return key == other })
	}
	r.activePostings.put(key, entry, entry.bytes)
}

func activeLabelKey(key labels.Labels, dst []byte) []byte {
	key.Range(func(l labels.Label) { dst = appendText(appendText(dst, l.Name), l.Value) })
	return dst
}

func (p *activePostings) selection(ctx context.Context) (*activeSealSelection, error) {
	selection := &activeSealSelection{groups: make([]activeSelectGroup, len(p.keys)), parts: p.parts}
	for i, key := range p.keys {
		selection.groups[i].key = key
	}
	return selection, ctx.Err()
}
