package prompart

import (
	"maps"
	"slices"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

// PrepareFloatSealHead reads the pending prefix that was published before the
// seal started. Later commits append beyond count. The owner installs at most
// one seal at a time, and archive and expiry changes leave that prefix intact.
func (r *Reader) PrepareFloatSealHead(count int, batches map[string][]prom.WriteSeries, overlaps bool) (FloatHead, error) {
	blocks := r.snapshotFloatSealHead(count)
	byTenant := make(map[string][]*sealedPart, len(batches))
	for _, block := range blocks {
		byTenant[block.tenant] = append(byTenant[block.tenant], block.part)
	}

	head := FloatHead{blocks: make([]floatBlock, 0, len(byTenant))}
	for _, tenant := range slices.Sorted(maps.Keys(byTenant)) {
		part, ok := mergeFloatHeadRows(tenant, byTenant[tenant], batches[tenant], overlaps)
		if !ok {
			fallback, _, err := prepareFloatHead(map[string][]prom.WriteSeries{tenant: batches[tenant]}, overlaps)
			if err != nil {
				return FloatHead{}, err
			}
			head.blocks = append(head.blocks, fallback.blocks...)
			continue
		}
		head.blocks = append(head.blocks, floatBlock{tenant, part})
	}
	return head, nil
}

type floatSealHeadBlock struct {
	tenant string
	part   *sealedPart
}

func (r *Reader) snapshotFloatSealHead(count int) []floatSealHeadBlock {
	// Copy only the immutable part references. Archive installation and
	// expiry can shift the inventory backing array once we drop the lock.
	blocks := make([]floatSealHeadBlock, count)
	r.mu.RLock()
	for i := range blocks {
		block := &r.blocks[r.floatSealed+i]
		blocks[i] = floatSealHeadBlock{block.manifest.Tenant, &block.parts[0]}
	}
	r.mu.RUnlock()
	return blocks
}

func mergeFloatHeadRows(tenant string, parts []*sealedPart, batch []prom.WriteSeries, overlaps bool) (sealedPart, bool) {
	if len(parts) == 1 {
		return *parts[0], true
	}
	var rowCount int
	var labelCount uint64
	counted := true
	var hasTyped bool
	for _, part := range parts {
		rowCount += len(part.keys)
		labelCount += part.headLabelCount
		counted = counted && (part.headLabelCount != 0 || len(part.keys) == 0)
		hasTyped = hasTyped || part.liveTyped != nil
	}
	out := sealedPart{
		keys: make([]labels.Labels, 0, rowCount),
		runs: make([]run, 0, rowCount),
		live: make([][]points.Point, 0, rowCount),
	}
	if hasTyped {
		out.liveTyped = make([]sourceRun, 0, rowCount)
	}

	// The leaves are in commit order, so equal keys arrive in the same
	// order as the pending batches, including their late timestamp records.
	positions := make([]int, len(parts))
	base := 1
	for base < len(parts) {
		base *= 2
	}
	tree := make([]int, 2*base)
	for i := range base {
		tree[base+i] = -1
		if i < len(parts) {
			tree[base+i] = i
		}
	}
	pick := func(left, right int) int {
		if right == -1 || left != -1 &&
			labels.Compare(parts[left].keys[positions[left]], parts[right].keys[positions[right]]) <= 0 {
			return left
		}
		return right
	}
	for i := base - 1; i > 0; i-- {
		tree[i] = pick(tree[2*i], tree[2*i+1])
	}

	var joined map[string]int
	var encoded []byte
	var nameLabels []prom.Label
	lastPart := -1
	for tree[1] != -1 {
		source := tree[1]
		part := parts[source]
		row := positions[source]
		key, data, bounds := part.keys[row], part.live[row], part.runs[row]
		late := part.late[row]
		var typed sourceRun
		if part.liveTyped != nil {
			typed = part.liveTyped[row]
		}
		last := len(out.keys) - 1
		if last >= 0 && labels.Compare(out.keys[last], key) == 0 {
			// A repeated typed row needs to be chunked across all of its
			// samples. Archive overlaps need the original conflict inputs.
			// Equal keys within one head mean distinct encoded names.
			if overlaps || lastPart == source || data == nil || out.live[last] == nil {
				return sealedPart{}, false
			}
			prev := out.live[last]
			combined := append(prev[:len(prev):len(prev)], data...)
			if prev[len(prev)-1].Timestamp >= data[0].Timestamp {
				slices.SortFunc(combined, comparePointTime)
			}
			for i := 1; i < len(combined); i++ {
				if combined[i-1].Timestamp == combined[i].Timestamp {
					return sealedPart{}, false
				}
			}
			out.live[last] = combined
			out.runs[last] = run{MinMS: combined[0].Timestamp, MaxMS: combined[len(combined)-1].Timestamp}
			if !late.Empty() {
				var arrivals prom.LateSamples
				arrivals.Extend(out.late[last])
				arrivals.Extend(late)
				if out.late == nil {
					out.late = make(map[int]prom.LateSamples)
				}
				out.late[last] = arrivals
			}

			// Head keys compare decoded labels, but the original builder
			// groups by encoded name. Check aliases only for joined rows.
			nameLabels = nameLabels[:0]
			key.Range(func(l labels.Label) { nameLabels = append(nameLabels, prom.Label{Name: l.Name, Value: l.Value}) })
			if counted {
				labelCount -= uint64(len(nameLabels))
			}
			encoded = prom.AppendName(encoded[:0], tenant, nameLabels)
			if joined == nil {
				joined = make(map[string]int)
			}
			joined[string(encoded)] = len(combined)
		} else {
			out.keys = append(out.keys, key)
			out.live = append(out.live, data)
			out.runs = append(out.runs, bounds)
			if hasTyped {
				typed.ref = storage.SeriesRef(last + 2)
				out.liveTyped = append(out.liveTyped, typed)
			}
			if !late.Empty() {
				if out.late == nil {
					out.late = make(map[int]prom.LateSamples)
				}
				out.late[last+1] = late
			}
		}
		lastPart = source
		positions[source]++
		leaf := base + source
		if positions[source] == len(part.keys) {
			tree[leaf] = -1
		}
		for node := leaf / 2; node > 0; node /= 2 {
			tree[node] = pick(tree[2*node], tree[2*node+1])
		}
	}
	if len(joined) != 0 {
		for _, series := range batch {
			if count, ok := joined[series.Name]; ok {
				joined[series.Name] = count - len(series.Data) - len(series.Samples)
			}
		}
		for _, count := range joined {
			if count != 0 {
				return sealedPart{}, false
			}
		}
	}
	if counted {
		out.headLabelCount = labelCount
	}
	return out, true
}
