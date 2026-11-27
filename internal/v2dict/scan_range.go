package v2dict

import (
	"bytes"
	"encoding/binary"
	"slices"
)

type dictScope struct {
	group  string
	vshard uint16
}

func (d *Dict) scopes() []dictScope {
	var scopes []dictScope
	for i := range d.shards {
		sh := &d.shards[i]
		sh.mu.RLock()
		for sk := range sh.scopeIx {
			sl := len(sk) - 2
			scopes = append(scopes, dictScope{sk[:sl-1], binary.BigEndian.Uint16([]byte(sk[sl:]))})
		}
		sh.mu.RUnlock()
	}
	return scopes
}

// Bounds returns up to n-1 ascending names that split the names with prefix
// into about equal ranges for ScanRange, from every 64th name of up to 8
// scopes (names are spread over scopes, so a few scopes sample all of them).
func (d *Dict) Bounds(n int, prefix []byte) [][]byte {
	scopes := d.scopes()
	var sample [][]byte
	for i := 0; i < len(scopes); i += max(1, len(scopes)/8) {
		j := 0
		d.Scan(scopes[i].group, scopes[i].vshard, prefix, func(name []byte, _ Entry) bool {
			if j%64 == 0 {
				sample = append(sample, slices.Clone(name))
			}
			j++
			return true
		})
	}
	slices.SortFunc(sample, bytes.Compare)
	sample = slices.CompactFunc(sample, bytes.Equal)
	var bounds [][]byte
	for k := 1; k < n && len(sample) > 0; k++ {
		if b := sample[k*len(sample)/n]; len(bounds) == 0 || bytes.Compare(b, bounds[len(bounds)-1]) > 0 {
			bounds = append(bounds, b)
		}
	}
	return bounds
}

// ScanRange returns a listing of every name with prefix in [lo, hi) (nil:
// unbounded) over all scopes, in sorted order with its newest entry's
// liveness: a k-way merge of the scopes' iterators that allocates no name.
// The iterators, and so the view, are taken once here: every call of the
// listing yields the same names. Names are valid during fn only. A listing
// is not safe for concurrent use; split a large one with Bounds.
func (d *Dict) ScanRange(prefix, lo, hi []byte) func(fn func(name []byte, deleted bool)) {
	scopes := d.scopes()
	its := make([]*Iter, len(scopes))
	for i, s := range scopes {
		its[i] = d.NewIter(s.group, s.vshard)
	}
	start := prefix
	if bytes.Compare(lo, start) > 0 {
		start = lo
	}
	in := func(it *Iter) bool {
		return bytes.HasPrefix(it.Name(), prefix) && (hi == nil || bytes.Compare(it.Name(), hi) < 0)
	}
	var h []*Iter
	var cur []byte
	return func(fn func(name []byte, deleted bool)) {
		h = h[:0]
		for _, it := range its {
			if it.SeekGE(start) && in(it) {
				h = append(h, it)
			}
		}
		for i := len(h)/2 - 1; i >= 0; i-- {
			siftDown(h, i)
		}
		for len(h) > 0 {
			cur = append(cur[:0], h[0].Name()...)
			deleted := true
			// A name is in one scope; should two hold it, it is live if any is.
			for len(h) > 0 && bytes.Equal(h[0].Name(), cur) {
				deleted = deleted && h[0].Entry().Deleted()
				if h[0].Next() && in(h[0]) {
					siftDown(h, 0)
				} else {
					h[0] = h[len(h)-1]
					h = h[:len(h)-1]
					siftDown(h, 0)
				}
			}
			fn(cur, deleted)
		}
	}
}

// siftDown restores the min-heap of iterators ordered by name below i.
func siftDown(h []*Iter, i int) {
	for {
		m, l, r := i, 2*i+1, 2*i+2
		if l < len(h) && bytes.Compare(h[l].Name(), h[m].Name()) < 0 {
			m = l
		}
		if r < len(h) && bytes.Compare(h[r].Name(), h[m].Name()) < 0 {
			m = r
		}
		if m == i {
			return
		}
		h[i], h[m] = h[m], h[i]
		i = m
	}
}
