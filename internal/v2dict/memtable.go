package v2dict

import (
	"bytes"
	"slices"

	"github.com/go-graphite/go-carbon/internal/namefp"
)

type reference struct {
	start, end uint32
	id, next   uint32 // next is the previous index plus one, or zero
}

// The table keeps one copy of each full key. Fingerprint collisions form
// chains, and every hit is checked against the original key bytes.
type memtable struct {
	heads map[namefp.Fingerprint]uint32
	arena []byte
	refs  []reference
	used  int
}

// Charge room for the reference and the hash index as well as key bytes.
func entryCost(key []byte) int { return len(key) + 96 }

func (t *memtable) lookup(key []byte, fp namefp.Fingerprint) (uint32, bool) {
	for n := t.heads[fp]; n != 0; {
		r := t.refs[n-1]
		if bytes.Equal(t.arena[r.start:r.end], key) {
			return r.id, true
		}
		n = r.next
	}
	return 0, false
}

func (t *memtable) append(key []byte, fp namefp.Fingerprint, id uint32) {
	if t.heads == nil {
		t.heads = make(map[namefp.Fingerprint]uint32)
	}
	start := uint32(len(t.arena))
	t.arena = append(t.arena, key...)
	t.refs = append(t.refs, reference{start: start, end: uint32(len(t.arena)), id: id, next: t.heads[fp]})
	t.heads[fp] = uint32(len(t.refs))
	t.used += entryCost(key)
}

func (t *memtable) sort() {
	slices.SortFunc(t.refs, func(a, b reference) int {
		return bytes.Compare(t.arena[a.start:a.end], t.arena[b.start:b.end])
	})
}
