package v2index

import (
	"bytes"
	"encoding/binary"
	"errors"
	"sync"
)

// PublishSorted replaces all names, like Publish, from a sorted listing that
// is never materialized. scan yields strictly increasing names and must
// repeat the same listing twice: once to size the run and once to write it.
func (c *Catalog) PublishSorted(revision uint64, scan func(add func(name []byte))) error {
	defer c.own()()
	if revision <= c.Snapshot().revision {
		return errors.New("v2 index: stale catalog revision")
	}
	var n, size int
	var prev []byte
	var bad bool
	scan(func(name []byte) {
		bad = bad || invalidName(name) || (n > 0 && bytes.Compare(prev, name) >= 0)
		shared := 0
		if n%blockNames != 0 {
			shared = sharedPrefix(prev, name)
		}
		size += entrySize(shared, len(name))
		prev = append(prev[:0], name...)
		n++
	})
	if bad {
		return errors.New("v2 index: name has no classic metric path or listing is not sorted")
	}
	w := levelWriter{r: run{data: make([]byte, 0, size), blocks: make([]int, 0, (n+blockNames-1)/blockNames)}, prev: prev[:0]}
	scan(w.add)
	if w.r.n != n || len(w.r.data) != size {
		return errors.New("v2 index: listing changed between passes")
	}
	snapshot := &Snapshot{revision: revision, n: n}
	if n > 0 {
		snapshot.levels = []*level{{run: &w.r}}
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
