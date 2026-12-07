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
		scopes = slices.Grow(scopes, len(sh.scopeIx))
		for sk := range sh.scopeIx {
			sl := len(sk) - 2
			scopes = append(scopes, dictScope{sk[:sl-1], binary.BigEndian.Uint16([]byte(sk[sl:]))})
		}
		sh.mu.RUnlock()
	}
	return scopes
}

// ScanSorted lists names and liveness in global name order. Each pass
// reuses the same scope views and iterator buffers. Names are valid during
// fn only. The returned scan is for serial use.
func (d *Dict) ScanSorted() func(fn func(name []byte, deleted bool)) {
	scopes := d.scopes()
	its := make([]Iter, len(scopes))
	for i, s := range scopes {
		its[i].reset(d, s.group, s.vshard, nil, nil)
	}
	h := make([]*Iter, 0, len(its))
	var cur []byte
	return func(fn func(name []byte, deleted bool)) {
		h = h[:0]
		for i := range its {
			if it := &its[i]; it.SeekGE(nil) {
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
				if h[0].Next() {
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
