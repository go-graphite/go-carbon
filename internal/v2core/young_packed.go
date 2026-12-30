package v2core

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"slices"
	"sort"
	"sync/atomic"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// The slab streams one sorted metric at a time: ID delta, record count,
// envelope, records. The common policy is already in the part descriptor,
// and a packed metadata ID can be rebuilt from the group and sorted key.
const (
	youngExpired = 1 << iota
	youngReset
	youngBaseline
)

const (
	youngCorrection = 1 << 2 // the low two bits hold sealrollup.Kind
	youngHasUpto    = 1 << 3
)

var errYoungPacked = errors.New("invalid packed young part")

// packedYoungPart owns immutable packed records once published.
type packedYoungPart struct {
	descriptor  v2part.Descriptor
	slab        []byte
	group       uint16
	policy      *v2part.SealedPolicy
	checkpoints []youngCheckpoint
	hasExpiry   bool

	budget *youngPartBudget
	charge uint64
	refs   atomic.Int64
}

// A checkpoint restores the decoder's previous ID immediately before key.
type youngCheckpoint struct {
	key, prior uint64
	offset     int
}

const youngIndexStride = 64

func youngPlanDescriptor(plan plannedRollupPart) v2part.Descriptor {
	spec := plan.Spec
	return v2part.Descriptor{
		Scope: spec.Scope, Encoding: spec.Encoding, Source: spec.Source, DictGeneration: plan.Generation,
		Coverage: v2part.Coverage{
			MinClock: spec.MinClock, MinTime: spec.MinTime, MaxTime: spec.MaxTime,
			MinExpiry: spec.MinExpiry, MaxExpiry: spec.MaxExpiry,
			Policies: slices.Clone(spec.Policies),
		},
	}
}

func packYoungPart(plan plannedRollupPart) (*packedYoungPart, error) {
	if plan.Generation == 0 {
		return nil, errors.New("packed young part requires ID keys")
	}
	if len(plan.Spec.Policies) == 0 || plan.Spec.MaxTime < 0 || plan.Spec.MaxTime > math.MaxUint32 {
		return nil, errYoungPacked
	}
	v2part.RegisterPolicies(plan.Spec.Policies)
	d := youngPlanDescriptor(plan)
	var tuples int
	for _, segment := range plan.Segments {
		tuples += len(segment)
	}
	slab := make([]byte, 0, tuples*10)
	partTime := d.Coverage.MaxTime
	var prior uint64
	var checkpoints []youngCheckpoint
	var metrics int
	var hasExpiry bool
	var group uint16
	var policy *v2part.SealedPolicy
	for _, segment := range plan.Segments {
		start := 0
		for i, kv := range segment {
			if kv.record != nil {
				continue
			}
			// Reserve zero as the start of the delta stream. Dictionary ID
			// zero is valid, including on vshard zero.
			key := (uint64(kv.vshard)<<32 | uint64(kv.rank)) + 1
			if key <= prior {
				return nil, errYoungPacked
			}
			md, slim, err := decodeRollupMetadataHeader(kv.value)
			if err != nil || !slim {
				return nil, errors.New("packed young part requires slim metadata")
			}
			hasExpiry = hasExpiry || md.Expired
			if policy == nil {
				var ok bool
				policy, ok = v2part.ResolvePolicy(md.Frontier.Policy)
				if !ok {
					return nil, errYoungPacked
				}
				group, _, _ = UnpackID(md.ID)
			}
			if metrics%youngIndexStride == 0 {
				checkpoints = append(checkpoints, youngCheckpoint{key: key, prior: prior, offset: len(slab)})
			}
			metrics++
			if len(d.VShards) == 0 || d.VShards[len(d.VShards)-1] != kv.vshard {
				d.VShards = append(d.VShards, kv.vshard)
			}
			slab = binary.AppendUvarint(slab, key-prior)
			slab = binary.AppendUvarint(slab, uint64(i-start))
			prior = key
			config := &policy.Config
			if md.Frontier.Policy == policy.Digest && md.ID == PackID(group, kv.vshard, kv.rank) {
				slab = appendYoungPackedMetadata(slab, md, partTime, d.Source.MinOrder)
			} else {
				slab = append(slab, 0) // uncommon envelope, retained verbatim
				slab = binary.AppendUvarint(slab, uint64(len(kv.value)))
				slab = append(slab, kv.value...)
				if md.Frontier.Policy != policy.Digest {
					resolved, ok := v2part.ResolvePolicy(md.Frontier.Policy)
					if !ok {
						return nil, errYoungPacked
					}
					config = &resolved.Config
				}
			}
			rows := segment[start:i]
			summary := youngSummaryOrders(d.Source.Seq, config, &md, len(rows), func(j int) *sealrollup.Record {
				return rows[j].record
			})
			var runOrder uint64
			for j, row := range rows {
				if row.record.Sample.Time < math.MinInt64/4 || row.record.Sample.Time > math.MaxInt64/4 {
					return nil, errYoungPacked
				}
				order := row.record.Order
				if summary {
					// Certified slots use fixed-size runs in the native first seal.
					// Match its decoded orders for both readers and merge inputs.
					if j%v2part.MaxDenseSlots == 0 {
						runOrder = 0
						for _, item := range rows[j:min(j+v2part.MaxDenseSlots, len(rows))] {
							runOrder = max(runOrder, item.record.Order)
						}
					}
					order = runOrder
				}
				slab = appendYoungPackedRecord(slab, row.record, order, md.Frontier.Order, partTime, config.Archives[0])
			}
			start = i + 1
		}
		if start != len(segment) {
			return nil, errors.New("packed young metric lacks an envelope")
		}
	}
	// Release geometric append growth when the reservation missed the shape.
	if cap(slab)-len(slab) > max(4096, len(slab)/16) {
		slab = append(make([]byte, 0, len(slab)), slab...)
	}
	if policy == nil {
		return nil, errYoungPacked
	}
	d.Bytes = uint64(len(slab))
	return &packedYoungPart{descriptor: d, slab: slab, group: group, policy: policy, checkpoints: checkpoints, hasExpiry: hasExpiry}, nil
}

func youngSummaryOrders(seq uint64, config *sealrollup.Config, md *RollupMetadata, n int, at func(int) *sealrollup.Record) bool {
	if n < 2 || seq == 0 || !summaryPolicy(*config, md) {
		return false // singletons have the same exact and summary encoding
	}
	var prior *sealrollup.Record
	for i := range n {
		r := at(i)
		if !summarySealRecord(prior, r) {
			return false
		}
		prior = r
	}
	return true
}

func appendYoungPackedMetadata(out []byte, md RollupMetadata, partTime int64, minOrder uint64) []byte {
	var flags uint64
	if md.Expired {
		flags |= youngExpired
	}
	if md.ResetOrder != 0 {
		flags |= youngReset
	}
	if md.BaselineOrder != 0 {
		flags |= youngBaseline
	}
	out = binary.AppendUvarint(out, (uint64(md.Version)<<3|flags)+1)
	out = binary.AppendUvarint(out, md.Frontier.Order-minOrder)
	out = binary.AppendVarint(out, md.Frontier.MaxTime-partTime)
	out = binary.AppendVarint(out, md.LastUpdate-md.Frontier.MaxTime*1e9)
	out = binary.AppendUvarint(out, md.Revision)
	if md.ResetOrder != 0 {
		out = binary.AppendUvarint(out, md.ResetOrder)
	}
	if md.BaselineOrder != 0 {
		out = binary.AppendUvarint(out, md.BaselineOrder)
	}
	return out
}

func appendYoungPackedRecord(out []byte, r *sealrollup.Record, order, frontierOrder uint64, partTime int64, raw sealrollup.Archive) []byte {
	delta := r.Sample.Time - partTime
	// SSTs omit Sample.Sequence and assign the source seal sequence on read.
	// An ordinary raw record carries the metric's frontier order and occupies
	// the policy slot derived from its time. Escape any other record verbatim.
	tag := (uint64(delta<<1) ^ uint64(delta>>63)) << 1
	if r.Archive == 0 && r.Kind == sealrollup.KindRaw && !r.Correction && r.Upto == 0 &&
		order == frontierOrder && youngPackedSlot(r.Sample.Time, raw) == r.Slot {
		out = binary.AppendUvarint(out, tag)
	} else {
		out = binary.AppendUvarint(out, tag|1)
		flags := uint64(r.Archive)<<4 | uint64(r.Kind)
		if r.Correction {
			flags |= youngCorrection
		}
		if r.Upto != 0 {
			flags |= youngHasUpto
		}
		out = binary.AppendUvarint(out, flags)
		out = binary.AppendUvarint(out, uint64(r.Slot))
		out = binary.AppendVarint(out, int64(order-frontierOrder))
		if r.Upto != 0 {
			out = binary.AppendUvarint(out, r.Upto)
		}
	}
	return binary.LittleEndian.AppendUint64(out, r.Sample.Bits)
}

func youngPackedSlot(time int64, a sealrollup.Archive) int64 { return time / a.Step % a.Count }

type youngPackedDecoder struct {
	rest     []byte
	key      uint64
	partTime int64
	minOrder uint64
	group    uint16
	policy   *v2part.SealedPolicy
	config   *sealrollup.Config
	md       RollupMetadata
	rows     []sealrollup.Record
	bad      bool
}

func (p *packedYoungPart) packedDecoder() youngPackedDecoder {
	return youngPackedDecoder{
		rest: p.slab, partTime: p.descriptor.Coverage.MaxTime,
		minOrder: p.descriptor.Source.MinOrder, group: p.group, policy: p.policy,
	}
}

func (d *youngPackedDecoder) uvarint() uint64 {
	v, n := binary.Uvarint(d.rest)
	if n <= 0 {
		d.bad = true
		return 0
	}
	d.rest = d.rest[n:]
	return v
}

func (d *youngPackedDecoder) varint() int64 { return youngUnzigzag(d.uvarint()) }

func youngUnzigzag(v uint64) int64 { return int64(v>>1) ^ -int64(v&1) }

func (d *youngPackedDecoder) take(n uint64) []byte {
	if n > uint64(len(d.rest)) {
		d.bad = true
		return nil
	}
	b := d.rest[:n]
	d.rest = d.rest[n:]
	return b
}

func (d *youngPackedDecoder) readMetric() (bool, error) {
	if len(d.rest) == 0 {
		return false, nil
	}
	delta := d.uvarint()
	if delta == 0 || delta > (1<<48)-d.key {
		return false, errYoungPacked
	}
	d.key += delta
	n := d.uvarint()
	tag := d.uvarint()
	d.config = &d.policy.Config
	if tag == 0 {
		raw := d.take(d.uvarint())
		md, slim, err := decodeRollupMetadataHeader(raw)
		if err != nil || !slim {
			return false, errYoungPacked
		}
		d.md = md
		if md.Frontier.Policy != d.policy.Digest {
			policy, ok := v2part.ResolvePolicy(md.Frontier.Policy)
			if !ok {
				return false, errYoungPacked
			}
			d.config = &policy.Config
		}
	} else {
		flags := tag - 1
		key := d.key - 1
		d.md = RollupMetadata{
			ID: PackID(d.group, uint16(key>>32), uint32(key)), Version: uint8(flags >> 3),
			Expired: flags&youngExpired != 0,
			Frontier: sealrollup.Frontier{
				Order: d.minOrder + d.uvarint(), MaxTime: d.partTime + d.varint(), Policy: d.policy.Digest,
			},
		}
		d.md.LastUpdate = d.md.Frontier.MaxTime*1e9 + d.varint()
		d.md.Revision = d.uvarint()
		if flags&youngReset != 0 {
			d.md.ResetOrder = d.uvarint()
		}
		if flags&youngBaseline != 0 {
			d.md.BaselineOrder = d.uvarint()
		}
	}
	if d.bad || n > uint64(len(d.rest))/9 {
		return false, errYoungPacked
	}
	raw := d.config.Archives[0]
	d.rows = d.rows[:0]
	for range n {
		stamp := d.uvarint()
		time := d.partTime + youngUnzigzag(stamp>>1)
		var r sealrollup.Record
		r.Sample.Time = time
		r.Order = d.md.Frontier.Order
		if stamp&1 == 0 {
			r.Slot = youngPackedSlot(time, raw)
		} else {
			flags := d.uvarint()
			r.Archive = int(flags >> 4)
			r.Kind = sealrollup.Kind(flags & 3)
			r.Correction = flags&youngCorrection != 0
			r.Slot = int64(d.uvarint())
			r.Order += uint64(d.varint())
			if flags&youngHasUpto != 0 {
				r.Upto = d.uvarint()
			}
		}
		if bits := d.take(8); bits != nil {
			r.Sample.Bits = binary.LittleEndian.Uint64(bits)
		}
		if d.bad {
			return false, errYoungPacked
		}
		d.rows = append(d.rows, r)
	}
	return true, nil
}

func (p *packedYoungPart) openPacked(output v2part.PartID) (*mergeCursor, error) {
	c, err := newYoungMemoryCursor(p.descriptor, output)
	if err != nil {
		return nil, err
	}
	d := p.packedDecoder()
	c.readMemoryMetric = func(c *mergeCursor) (bool, error) {
		ok, err := d.readMetric()
		if !ok || err != nil {
			return ok, err
		}
		c.metadata, c.config = d.md, d.config
		key := d.key - 1
		return true, setYoungCursorRows(c, uint16(key>>32), uint32(key), d.rows)
	}
	return c, nil
}

func (p *packedYoungPart) decoderAt(target uint64) youngPackedDecoder {
	d := p.packedDecoder()
	i := sort.Search(len(p.checkpoints), func(i int) bool { return p.checkpoints[i].key > target })
	if i != 0 {
		at := p.checkpoints[i-1]
		d.key, d.rest = at.prior, d.rest[at.offset:]
	}
	return d
}

func (p *packedYoungPart) packedMetric(target uint64) ([]sealrollup.Record, RollupMetadata, bool, error) {
	target++ // The delta stream reserves zero.
	d := p.decoderAt(target)
	for d.key < target {
		ok, err := d.readMetric()
		if !ok || err != nil {
			return nil, RollupMetadata{}, false, err
		}
	}
	return d.rows, d.md, d.key == target, nil
}

func newYoungMemoryCursor(d v2part.Descriptor, output v2part.PartID) (*mergeCursor, error) {
	scope := d.Scope
	ident, err := scopePrefix(scope.Group, 0, scope.Partition, true)
	if err != nil {
		return nil, err
	}
	ident = append(append(ident, scope.Part[:]...), 0, 0, 0, 0)
	return &mergeCursor{
		part: output, seq: d.Source.Seq, ident: ident,
		name: len(ident) - 4, tail: partKeyTail(true),
		key: v2part.Key{Group: scope.Group, Part: output, Partition: scope.Partition, ByID: true},
	}, nil
}

func setYoungCursorRows(c *mergeCursor, shard uint16, local uint32, records []sealrollup.Record) error {
	c.key.VShard, c.key.Local = shard, local
	binary.BigEndian.PutUint16(c.ident[c.name-len(c.key.Part)-10:], shard)
	binary.BigEndian.PutUint32(c.ident[c.name:], local)
	c.memoryRecords = records
	// Match the native seal writer's run boundaries, including versions
	// sharing a slot at the end of a full run.
	for lo := 0; lo < len(records); {
		r := records[lo]
		hi := lo + 1
		for hi < len(records) && hi-lo < v2part.MaxDenseSlots && records[hi].Archive == r.Archive {
			hi++
		}
		if hi < len(records) && records[hi].Archive == r.Archive && records[hi].Slot == records[hi-1].Slot {
			for hi > lo && records[hi-1].Slot == records[hi].Slot {
				hi--
			}
			if hi == lo {
				return errors.New("young-part slot versions exceed a dense run")
			}
		}
		plain := r.Kind == sealrollup.KindRaw
		for j := lo + 1; plain && j < hi; j++ {
			plain = records[j].Kind == sealrollup.KindRaw && records[j].Slot > records[j-1].Slot
		}
		c.blocks = append(c.blocks, mergeBlock{archive: uint32(r.Archive), slot: r.Slot, start: lo, end: hi, memoryPlain: plain})
		lo = hi
	}
	return nil
}

// Spill uses the ordinary seal writer and its order encoding.
func (p *packedYoungPart) writeSeal(path string) (v2part.Descriptor, error) {
	d := p.descriptor
	spec := v2part.Spec{
		Scope: d.Scope, Encoding: d.Encoding, Source: d.Source,
		MinClock: d.Coverage.MinClock, MinTime: d.Coverage.MinTime, MaxTime: d.Coverage.MaxTime,
		MinExpiry: d.Coverage.MinExpiry, MaxExpiry: d.Coverage.MaxExpiry, Policies: d.Coverage.Policies,
	}
	w, err := newPlannedRollupWriter(path, spec, d.DictGeneration)
	if err != nil {
		return v2part.Descriptor{}, err
	}
	defer w.Abort()
	decoder := p.packedDecoder()
	var envelope []byte
	for {
		ok, err := decoder.readMetric()
		if err != nil {
			return v2part.Descriptor{}, err
		}
		if !ok {
			break
		}
		key := decoder.key - 1
		shard, local := uint16(key>>32), uint32(key)
		orders := v2part.ExactOrders
		if youngSummaryOrders(d.Source.Seq, decoder.config, &decoder.md, len(decoder.rows), func(i int) *sealrollup.Record {
			return &decoder.rows[i]
		}) {
			orders = v2part.SummaryOrders
		}
		if err := w.SetOrderEncoding(orders); err != nil {
			return v2part.Descriptor{}, err
		}
		for i := range decoder.rows {
			if err := w.SetPlannedIDRecord(shard, local, &decoder.rows[i]); err != nil {
				return v2part.Descriptor{}, err
			}
		}
		envelope = appendRollupMetadataSlim(envelope[:0], decoder.md)
		if err := w.SetPlannedIDMetadata(shard, local, envelope); err != nil {
			return v2part.Descriptor{}, err
		}
	}
	out, err := w.Close()
	if err != nil {
		return out, err
	}
	out.VShards = slices.Clone(d.VShards)
	return out, out.Validate()
}

// readYoungRollupPart is the discovery walk for one routed scope. Request
// renders use packedMetric and never enumerate the slab's names.
func readYoungRollupPart(ctx context.Context, id string, young *packedYoungPart, identities *PolicyCatalog) (*readPart, error) {
	var tail [9]byte // local ID and archive/slot tail of the ID key
	route, err := v2part.DecodeKey(append([]byte(id), tail[:]...))
	if err != nil {
		return nil, err
	}
	shard := route.VShard
	scope := young.descriptor.Scope
	part := &readPart{
		id: id, young: young, descriptor: &young.descriptor,
		key:     v2part.Key{Group: scope.Group, VShard: shard, Partition: scope.Partition, Part: scope.Part, ByID: true},
		origin:  partOrigin{Class: LivePart},
		metrics: make(map[string]*readPartMetric),
	}
	decoder := young.decoderAt(uint64(shard)<<32 | 1)
	var definition []byte
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		ok, err := decoder.readMetric()
		if err != nil {
			return nil, err
		}
		if !ok {
			break
		}
		packed := decoder.key - 1
		if uint16(packed>>32) < shard {
			continue
		}
		if uint16(packed>>32) > shard {
			break
		}
		key := part.key
		key.Local = uint32(packed)
		key.Metric, err = keyName(key, identities.partDict(), nil)
		if err != nil {
			return nil, err
		}
		h, err := identities.readIdentity(decoder.md, true, key, &definition)
		if err != nil {
			return nil, err
		}
		name := string(key.Metric)
		if len(part.metrics) == 0 {
			part.first, part.last = name, name
		} else {
			part.first, part.last = min(part.first, name), max(part.last, name)
		}
		part.metrics[name] = &readPartMetric{part: part, readMetricState: readMetricState{PolicyIdentity: h, meta: compactMetadata(decoder.md)}}
	}
	part.bytes = int64(256 + len(id))
	return part, nil
}
