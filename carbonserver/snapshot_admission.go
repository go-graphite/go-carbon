package carbonserver

import (
	"encoding/binary"
	"math/bits"
	"sync"
	"sync/atomic"

	"github.com/go-graphite/go-carbon/helper"
)

const (
	snapshotAdmissionMaxSlots   = 1 << 28
	snapshotAdmissionPageShift  = 14
	snapshotAdmissionProbeLimit = 16
	snapshotAdmissionRows       = 32 // adjacent FST rows can share a name prefix
	snapshotAdmissionChunkSize  = 64 << 10
	snapshotAdmissionMaxArena   = 5 << 29 // 2.5 GiB
	snapshotAdmissionMaxName    = 4096
	snapshotAdmissionHeader     = 8 // anchor offset, name length, shared prefix and suffix lengths
)

// A generation owns a bounded, positive-only hash table and a packed name
// arena. The FST exposes an ordinal on lookup but cannot fetch its bytes by
// ordinal cheaply. The first cached name in each group of adjacent FST rows
// supplies shared prefix and suffix bytes. Later entries retain only the
// unmatched middle of the name.
type snapshotAdmissionMemo struct {
	metrics      atomic.Pointer[metricStruct]
	full         atomic.Bool
	pages        []atomic.Pointer[snapshotAdmissionPage]
	slotsPerPage int
	chunks       []*[snapshotAdmissionChunkSize]byte

	// Only positive fills take the lock. Slot publication makes the chunk
	// pointer and record bytes visible to readers. They are never overwritten.
	mu         sync.Mutex
	anchorRows int
	anchors    []uint32
	next       uint32
}

type snapshotAdmissionPage struct {
	slots []atomic.Uint64
}

func newSnapshotAdmissionMemo(records uint64) *snapshotAdmissionMemo {
	if records == 0 {
		return nil
	}
	records = min(records, snapshotAdmissionMaxSlots)
	target := min(records+records/3, snapshotAdmissionMaxSlots)
	slots := 1 << bits.Len64(max(target, snapshotAdmissionProbeLimit)-1)
	slotsPerPage := min(slots, 1<<snapshotAdmissionPageShift)
	arenaBytes := min(records*64, snapshotAdmissionMaxArena)
	return &snapshotAdmissionMemo{
		pages:        make([]atomic.Pointer[snapshotAdmissionPage], slots/slotsPerPage),
		slotsPerPage: slotsPerPage,
		chunks:       make([]*[snapshotAdmissionChunkSize]byte, (arenaBytes+snapshotAdmissionChunkSize-1)/snapshotAdmissionChunkSize),
		anchorRows:   int((records + snapshotAdmissionRows - 1) / snapshotAdmissionRows),
	}
}

// Only the existence check populates the memo. Bulk catalogue walks and the
// prefix walk for creation quotas still use the FST directly.
func (s *indexSnapshot) containsMetricForAdmission(metric, fileExt string) (bool, error) {
	found, _, err := s.lookupAdmission(metric, fileExt, nil, 0)
	return found, err
}

func (s *indexSnapshot) lookupAdmission(metric, fileExt string, rejected *rejectedMetricPaths, hash uint64) (bool, *rejectedMetricPath, error) {
	memo := s.admissionMemo
	var memoHash uint64
	cacheable := memo != nil && fileExt == ".wsp" && len(metric) > 0 && len(metric) <= snapshotAdmissionMaxName
	if memo != nil && fileExt == ".wsp" {
		metrics := memo.metrics.Load()
		if cacheable {
			memoHash = helper.HashString(metric)
			if page := memo.page(memoHash).Load(); page != nil {
				if _, hit := memo.probe(page, metric, memoHash); hit {
					if metrics != nil {
						atomic.AddUint64(&metrics.SnapshotAdmissionMemoHit, 1)
					}
					return true, nil, nil
				}
			}
		}
		if metrics != nil {
			atomic.AddUint64(&metrics.SnapshotAdmissionMemoMiss, 1)
		}
	}

	if path := rejected.lookup(metric, hash); path != nil {
		return false, path, nil
	}
	found, row, err := s.metricRow(metric, fileExt)
	if found && err == nil && cacheable && !memo.full.Load() {
		memo.remember(metric, memoHash, row)
	}
	return found, nil, err
}

func (m *snapshotAdmissionMemo) page(hash uint64) *atomic.Pointer[snapshotAdmissionPage] {
	return &m.pages[(uint32(hash)>>snapshotAdmissionPageShift)&uint32(len(m.pages)-1)]
}

// probe returns either the matching slot or the first available slot within the
// probe limit. A fingerprint only filters candidates for exact comparison.
func (m *snapshotAdmissionMemo) probe(page *snapshotAdmissionPage, metric string, hash uint64) (*atomic.Uint64, bool) {
	mask := len(page.slots) - 1
	start := int(uint32(hash)) & mask
	for i := 0; i < snapshotAdmissionProbeLimit; i++ {
		slot := &page.slots[(start+i)&mask]
		entry := slot.Load()
		if entry == 0 {
			return slot, false
		}
		if uint32(entry>>32) == uint32(hash>>32) && m.matches(uint32(entry), metric) {
			return slot, true
		}
	}
	return nil, false
}

func (m *snapshotAdmissionMemo) record(ref uint32) []byte {
	offset := ref - 1
	return m.chunks[offset/snapshotAdmissionChunkSize][offset%snapshotAdmissionChunkSize:]
}

func (m *snapshotAdmissionMemo) matches(ref uint32, metric string) bool {
	record := m.record(ref)
	if len(metric) != int(binary.LittleEndian.Uint16(record[4:6])) {
		return false
	}
	prefix, suffix := int(record[6]), int(record[7])
	end := len(metric) - suffix
	if metric[prefix:end] != string(record[snapshotAdmissionHeader:snapshotAdmissionHeader+end-prefix]) {
		return false
	}
	if prefix+suffix == 0 {
		return true
	}

	anchor := m.record(binary.LittleEndian.Uint32(record[:4]))
	size := int(binary.LittleEndian.Uint16(anchor[4:6]))
	name := anchor[snapshotAdmissionHeader : snapshotAdmissionHeader+size]
	return metric[:prefix] == string(name[:prefix]) && metric[end:] == string(name[size-suffix:])
}

func (m *snapshotAdmissionMemo) remember(metric string, hash, row uint64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.full.Load() {
		return
	}

	pageRef := m.page(hash)
	page := pageRef.Load()
	if page == nil {
		page = &snapshotAdmissionPage{slots: make([]atomic.Uint64, m.slotsPerPage)}
		pageRef.Store(page)
	}
	slot, hit := m.probe(page, metric, hash)
	if hit || slot == nil {
		return
	}

	if m.anchors == nil {
		m.anchors = make([]uint32, m.anchorRows)
	}
	// Very large catalogues can share anchor groups. Exact comparison still
	// holds if two unrelated rows end up using the same anchor.
	group := (row / snapshotAdmissionRows) % uint64(len(m.anchors))
	anchorRef := m.anchors[group]
	prefix, suffix := 0, 0
	if anchorRef != 0 {
		anchor := m.record(anchorRef)
		size := int(binary.LittleEndian.Uint16(anchor[4:6]))
		name := anchor[snapshotAdmissionHeader : snapshotAdmissionHeader+size]
		shared := min(len(name), len(metric))
		for prefix < min(shared, 255) && name[prefix] == metric[prefix] {
			prefix++
		}
		for suffix < min(shared-prefix, 255) && name[len(name)-1-suffix] == metric[len(metric)-1-suffix] {
			suffix++
		}
	}
	middle := metric[prefix : len(metric)-suffix]
	size := uint32(snapshotAdmissionHeader + len(middle))
	offset := m.next
	if offset%snapshotAdmissionChunkSize+size > snapshotAdmissionChunkSize {
		offset += snapshotAdmissionChunkSize - offset%snapshotAdmissionChunkSize
	}
	chunk := offset / snapshotAdmissionChunkSize
	if int(chunk) >= len(m.chunks) {
		m.full.Store(true)
		return
	}
	if m.chunks[chunk] == nil {
		m.chunks[chunk] = new([snapshotAdmissionChunkSize]byte)
	}
	ref := offset + 1
	record := m.record(ref)
	binary.LittleEndian.PutUint32(record[:4], anchorRef)
	binary.LittleEndian.PutUint16(record[4:6], uint16(len(metric)))
	record[6], record[7] = byte(prefix), byte(suffix)
	copy(record[snapshotAdmissionHeader:], middle)
	if anchorRef == 0 {
		m.anchors[group] = ref
	}
	m.next = offset + size
	slot.Store(hash&0xffffffff00000000 | uint64(ref))
}
