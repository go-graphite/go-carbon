package v2index

import (
	"bytes"
	"errors"
)

// PublishSorted replaces all names from one sorted listing without
// materializing the names. The listing must yield strictly increasing names.
func (c *Catalog) PublishSorted(revision uint64, scan func(add func(name []byte))) error {
	defer c.own()()
	if revision <= c.Snapshot().revision {
		return errors.New("v2 index: stale catalog revision")
	}
	var w levelWriter
	var bad bool
	scan(func(name []byte) {
		bad = bad || invalidName(name) || (w.r.n > 0 && bytes.Compare(w.prev, name) >= 0)
		if !bad {
			w.add(name)
		}
	})
	if bad {
		return errors.New("v2 index: name has no classic metric path or listing is not sorted")
	}
	snapshot := &Snapshot{revision: revision, n: w.r.n}
	if w.r.n > 0 {
		snapshot.levels = []*level{{run: w.finish()}}
	}
	c.current.Store(snapshot)
	return nil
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
