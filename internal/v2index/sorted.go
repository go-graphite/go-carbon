package v2index

import (
	"bytes"
	"encoding/binary"
	"errors"
	"slices"
	"sync"
)

// PublishSorted replaces all names, like Publish, from a sorted listing that
// is never materialized: span i adds its names through scan(i, add), in
// strictly increasing order and all below span i+1's. scan runs twice per
// span, in parallel across spans, and must add the same names both times:
// the first pass counts them and sizes the span for every block alignment,
// the second front-codes them at their final place in one exactly sized run.
// The run is byte for byte newRun's, and no span is copied.
func (c *Catalog) PublishSorted(revision uint64, spans int, scan func(span int, add func(name []byte))) error {
	defer c.own()()
	if revision <= c.Snapshot().revision {
		return errors.New("v2 index: stale catalog revision")
	}
	type sizing struct {
		n           int
		first, last []byte
		rest        int             // bytes of names 1.. as block continuations
		start       [blockNames]int // extra bytes when names j ≡ r (mod blockNames), j ≥ 1, start blocks
		bad         bool
	}
	sz := make([]sizing, spans)
	parallel(spans, func(i int) {
		s := &sz[i]
		scan(i, func(name []byte) {
			s.bad = s.bad || invalidName(name) || (s.n > 0 && bytes.Compare(s.last, name) >= 0)
			if s.n == 0 {
				s.first = slices.Clone(name)
			} else {
				cont := entrySize(sharedPrefix(s.last, name), len(name))
				s.rest += cont
				s.start[s.n%blockNames] += entrySize(0, len(name)) - cont
			}
			s.last = append(s.last[:0], name...)
			s.n++
		})
	})
	pos, off, prev := make([]int, spans), make([]int, spans+1), make([][]byte, spans)
	n := 0
	var last []byte
	for i := range sz {
		s := &sz[i]
		pos[i], off[i+1], prev[i] = n, off[i], last
		if s.n == 0 {
			continue
		}
		if s.bad || (last != nil && bytes.Compare(last, s.first) >= 0) {
			return errors.New("v2 index: name has no classic metric path or spans are not sorted")
		}
		r := (blockNames - n%blockNames) % blockNames // local index of the span's first block start
		shared := 0
		if r != 0 {
			shared = sharedPrefix(last, s.first)
		}
		off[i+1] += entrySize(shared, len(s.first)) + s.rest + s.start[r]
		n, last = n+s.n, s.last
	}
	data := make([]byte, off[spans])
	blocks := make([]int, (n+blockNames-1)/blockNames)
	changed := make([]bool, spans)
	parallel(spans, func(i int) {
		w := levelWriter{r: run{data: data[off[i]:off[i]:off[i+1]], n: pos[i]}, prev: slices.Clone(prev[i])}
		scan(i, w.add)
		b := (pos[i] + blockNames - 1) / blockNames
		changed[i] = w.r.n != pos[i]+sz[i].n || len(w.r.data) != off[i+1]-off[i] || b+len(w.r.blocks) > len(blocks)
		if !changed[i] {
			for j, o := range w.r.blocks {
				blocks[b+j] = off[i] + o
			}
		}
	})
	if slices.Contains(changed, true) {
		return errors.New("v2 index: listing changed between passes")
	}
	snapshot := &Snapshot{revision: revision, n: n}
	if n > 0 {
		snapshot.levels = []*level{{run: &run{data: data, blocks: blocks, n: n}}}
	}
	c.current.Store(snapshot)
	return nil
}

// entrySize is the front-coded size of a name sharing shared bytes with the
// previous one.
func entrySize(shared, size int) int {
	var b [binary.MaxVarintLen64]byte
	return len(binary.AppendUvarint(b[:0], uint64(shared))) + len(binary.AppendUvarint(b[:0], uint64(size-shared))) + size - shared
}

// invalidName reports a name without an unambiguous classic path: empty,
// with slash/NUL, or with an empty component.
func invalidName[T string | []byte](name T) bool {
	n := len(name)
	if n == 0 || name[0] == '.' || name[n-1] == '.' {
		return true
	}
	for i := 0; i < n; i++ {
		switch name[i] {
		case '/', 0:
			return true
		case '.':
			if name[i-1] == '.' {
				return true
			}
		}
	}
	return false
}

func parallel(n int, fn func(i int)) {
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() { fn(i) })
	}
	wg.Wait()
}
