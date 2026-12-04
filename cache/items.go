package cache

import (
	"time"
	"weak"

	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/points"
	"github.com/zeebo/xxh3"
)

// item holds a metric's queued points. While in Shard.items they are
// compact. A Points header is allocated only at pop, or when pending recovery
// needs a stable identity before pop. Quota state stays inline on the ingest
// path; ordinary queued items have no raw slice header or separate identity.
type item struct {
	hash               uint64                     // exact map hash, including forced collisions in tests
	logFirst           uint64                     // first unpersisted generation while queued; see logTracked
	streamSeries       weak.Pointer[StreamSeries] // cleared before removal/replacement
	streamGeneration   uint64                     // assigned lazily under the owning shard lock
	inputlog.StreamRef                            // owns the canonical name and atomic input-log hint
	compact            compactPoints
	// spread is the metric's share of the writeout spread (see
	// SetWriteoutSpread), fixed at creation so batching checks need no hash.
	spread uint16
	// flags holds sparse-spread, startup-window and queued log ownership bits.
	// Sparse means this metric last wrote at least writeout-max-delay before
	// this item; startup holds its first batching window to the chosen phase.
	flags uint8
	// slot locates the metric in its shard's sparseLast table.
	slot            uint32
	firstArrival    time.Time
	throttle        any            // hot for every configured quota check
	pending         *points.Points // allocated only when recovery needs a queued identity
	indexGeneration uint64
	// source is a hint only: recoverySources owns all confirmation references.
	source *RecoverySource
}

const (
	itemSparse uint8 = 1 << iota
	itemStartup
	itemLogTracked
)

func (it *item) has(flag uint8) bool { return it.flags&flag != 0 }
func (it *item) setFlag(flag uint8, value bool) {
	if value {
		it.flags |= flag
	} else {
		it.flags &^= flag
	}
}

func newItem(metric string, capacity int) *item {
	h := writeoutHash(metric)
	it := &item{StreamRef: inputlog.StreamRef{Metric: metric}, compact: compactPoints{buf: make([]byte, 0, capacity)}, spread: uint16(h >> 48), slot: sparseSlot(h)}
	return it
}

func (it *item) count() int { return it.compact.n }

// decode moves the queued points into Data, which callers may then own.
// Called with the item unreachable from the shard, or with its shard locked.
func (it *item) decode() *points.Points {
	p := it.pending
	if p == nil {
		p = &points.Points{Metric: it.Metric}
	}
	p.FirstArrival = arrivalNanos(it.firstArrival)
	p.Data = it.compact.appendDecoded(nil)
	it.compact = compactPoints{}
	return p
}

// Recovery alone needs a queued Points identity. The raw header is the
// on-demand side structure; a normal item creates its header only at pop.
// Quota state remains inline: moving that hot slot behind a side pointer
// exceeded the ingest CPU budget in the stateful workload.
func (it *item) identity() *points.Points {
	if it.pending == nil {
		it.pending = &points.Points{Metric: it.Metric}
	}
	return it.pending
}

func (it *item) throttleState() any { return it.throttle }

// Called only for items already in this shard's map. New replacements call
// identity directly and setHashed charges their complete state on insertion.
func (sh *Shard) itemIdentity(it *item) *points.Points {
	before := it.extraMemory()
	p := it.identity()
	sh.items.bytes += it.extraMemory() - before
	return p
}

func (sh *Shard) setItemThrottle(it *item, state any) bool {
	it.throttle = state
	return false
}

// A modest increase over half-full avoids a capacity doubling around normal
// occupancy peaks while keeping linear probes short. See the capacity-plan
// and resident-lookup benchmarks before changing this policy.
const itemMapLoadNumerator, itemMapLoadDenominator = 5, 8

type itemSlot struct {
	item *item
}

// itemMap keeps pointers and one control byte per slot. Controls are zero for
// empty, one for deleted, or a seven-bit fingerprint with its high bit set.
// Items retain the exact hash; full names disambiguate even exact collisions.
type itemMap struct {
	slots      []itemSlot
	control    []byte
	n, used    int
	bytes      int64
	pointBytes int64 // sum of queued compact buffer capacities, under the shard lock
	deadlines  *queueDeadlines
	// The current table remains authoritative until the replacement is complete.
	// Mutations are mirrored; each insertion copies a bounded prefix.
	rebuilding   *itemMap
	rehashCursor int
}

func (m *itemMap) get(name string) *item {
	return m.getHashed(xxh3.HashString(name), name)
}

func (m *itemMap) getHashed(hash uint64, name string) *item {
	it, _ := m.getHashedSlot(hash, name)
	return it
}

func (m *itemMap) getHashedSlot(hash uint64, name string) (*item, int) {
	if len(m.slots) == 0 {
		return nil, -1
	}
	tag := itemTag(hash)
	mask := len(m.slots) - 1
	for i := int(hash>>shardBits) & mask; ; i = (i + 1) & mask {
		slot := &m.slots[i]
		if slot.item == nil {
			if m.control[i] == 0 {
				return nil, -1
			}
		} else if m.control[i] == tag && slot.item.hash == hash && slot.item.Metric == name {
			return slot.item, i
		}
	}
}

func (m *itemMap) getBytesHashed(hash uint64, name []byte) *item {
	if len(m.slots) == 0 {
		return nil
	}
	tag := itemTag(hash)
	mask := len(m.slots) - 1
	for i := int(hash>>shardBits) & mask; ; i = (i + 1) & mask {
		slot := &m.slots[i]
		if slot.item == nil {
			if m.control[i] == 0 {
				return nil
			}
		} else if m.control[i] == tag && slot.item.hash == hash && slot.item.Metric == string(name) {
			return slot.item
		}
	}
}

func (m *itemMap) set(name string, it *item) { m.setHashed(xxh3.HashString(name), it) }

func (m *itemMap) setHashed(hash uint64, it *item) int {
	if len(m.slots) == 0 {
		m.slots = make([]itemSlot, 8)
		m.control = make([]byte, 8)
		m.deadlines = nil
	}
	m.rehashStep()
	tag := itemTag(hash)
	mask := len(m.slots) - 1
	free := -1
	for i := int(hash>>shardBits) & mask; ; i = (i + 1) & mask {
		slot := &m.slots[i]
		if slot.item == nil {
			if free < 0 {
				free = i
			}
			if m.control[i] == 0 {
				if m.control[free] == 0 {
					m.used++
				}
				it.hash = hash
				m.slots[free] = itemSlot{item: it}
				m.control[free] = tag
				m.invalidateDeadline(free)
				m.n++
				m.bytes += it.memoryBytes()
				m.pointBytes += int64(cap(it.compact.buf))
				if m.rebuilding != nil {
					m.rebuilding.setHashed(hash, it)
				}
				return free
			}
		} else if m.control[i] == tag && slot.item.hash == hash && slot.item.Metric == it.Metric {
			m.bytes += it.memoryBytes() - slot.item.memoryBytes()
			m.pointBytes += int64(cap(it.compact.buf) - cap(slot.item.compact.buf))
			it.hash = hash
			if slot.item != it {
				slot.item.unbindStreamItem()
			}
			slot.item = it
			m.invalidateDeadline(i)
			if m.rebuilding != nil {
				m.rebuilding.setHashed(hash, it)
			}
			return i
		}
	}
}

// rehashSlots bounds the catalog work charged to any one admission. Keeping
// the old table authoritative also keeps readers and queue snapshots on one
// table: no two-table lookup or duplicate queue entries are needed.
const rehashSlots = 64

func newItemTable(n int) *itemMap {
	return &itemMap{slots: make([]itemSlot, n), control: make([]byte, n)}
}

func (m *itemMap) rehashSize() int {
	if m.rebuilding != nil || len(m.slots) == 0 || (m.used+1)*itemMapLoadDenominator <= len(m.slots)*itemMapLoadNumerator {
		return 0
	}
	n := len(m.slots)
	// Reserve one new name per step, including same-size compaction.
	if (m.n+len(m.slots)/rehashSlots+2)*itemMapLoadDenominator > n*itemMapLoadNumerator {
		n *= 2
	}
	return n
}

// lockForInsert prepares table storage outside the ingestion lock. Another
// admission may win the race; only install a spare while it still fits the
// current table's rebuild request. Returns with mu held and reports whether
// the caller must publish newly owned table memory before checking admission.
func (sh *Shard) lockForInsert(hash uint64, name string) bool {
	sh.mu.Lock()
	for {
		n := sh.items.rehashSize()
		if n == 0 || sh.items.getHashed(hash, name) != nil {
			return false
		}
		sh.mu.Unlock()
		spare := newItemTable(n)
		sh.mu.Lock()
		want := sh.items.rehashSize()
		if want == 0 || sh.items.getHashed(hash, name) != nil {
			return false
		}
		if want <= n {
			sh.items.rebuilding = spare
			return true
		}
	}
}

func (m *itemMap) rehashStep() {
	if m.rebuilding == nil {
		n := m.rehashSize()
		if n == 0 {
			return
		}
		m.rebuilding = newItemTable(n)
	}
	b := m.rebuilding
	end := min(m.rehashCursor+rehashSlots, len(m.slots))
	for _, slot := range m.slots[m.rehashCursor:end] {
		if slot.item != nil {
			b.setHashed(slot.item.hash, slot.item)
		}
	}
	m.rehashCursor = end
	if end == len(m.slots) {
		// Warm appends mutate compact buffers in place; the authoritative totals
		// include those changes even when their slots were copied earlier.
		b.n, b.bytes, b.pointBytes = m.n, m.bytes, m.pointBytes
		*m = *b
	}
}

func (m *itemMap) remove(name string) { m.removeHashed(xxh3.HashString(name), name) }

func (m *itemMap) removeHashed(hash uint64, name string) {
	if m.rebuilding != nil {
		m.rehashStep()
	}
	if m.rebuilding != nil {
		m.rebuilding.removeHashed(hash, name)
	}
	if len(m.slots) == 0 {
		return
	}
	tag := itemTag(hash)
	mask := len(m.slots) - 1
	for i := int(hash>>shardBits) & mask; ; i = (i + 1) & mask {
		slot := &m.slots[i]
		if slot.item == nil {
			if m.control[i] == 0 {
				return
			}
		} else if m.control[i] == tag && slot.item.hash == hash && slot.item.Metric == name {
			m.bytes -= slot.item.memoryBytes()
			m.pointBytes -= int64(cap(slot.item.compact.buf))
			slot.item.unbindStreamItem()
			*slot = itemSlot{}
			m.control[i] = 1
			m.invalidateDeadline(i)
			m.n--
			return
		}
	}
}

func (m *itemMap) len() int { return m.n }
func (m *itemMap) all(yield func(string, *item) bool) {
	for _, slot := range m.slots {
		if slot.item != nil && !yield(slot.item.Metric, slot.item) {
			return
		}
	}
}

func itemTag(hash uint64) byte { return byte(hash>>57) | 0x80 }

func arrivalNanos(at time.Time) int64 {
	if at.IsZero() {
		return 0
	}
	return at.UnixNano()
}
