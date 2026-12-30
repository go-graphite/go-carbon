package v2dict

import (
	"bytes"
	"encoding/binary"
	"sync"

	"github.com/zeebo/xxh3"
)

const scopePrefixMaxBytes = 256

// ScopePrefixFilter is a temporary Bloom filter of dotted name prefixes per
// scope in the oldest compact level. It holds no names.
type ScopePrefixFilter struct {
	level   *level
	offsets []int
	data    []byte
}

// PrepareScopePrefixFilter scans the base level once so narrow finds can skip
// scopes during startup discovery. The caller can release the filter as soon
// as it publishes discovery. Appended and merged levels use ordinary seeks.
func (d *Dict) PrepareScopePrefixFilter(procs int) *ScopePrefixFilter {
	levels := d.snap.Load().levels
	if len(levels) == 0 || !levels[0].compact || len(levels[0].scopes) == 0 {
		return nil
	}
	l := levels[0]
	f := &ScopePrefixFilter{level: l, offsets: make([]int, len(l.scopes)+1)}
	for i, sc := range l.scopes {
		// 16 bits per entry, rounded up to a whole Bloom cache line.
		f.offsets[i+1] = f.offsets[i] + (int(sc.count)+31)/32*64
	}
	f.data = make([]byte, f.offsets[len(l.scopes)])
	procs = max(1, min(procs, len(l.scopes)))
	var wg sync.WaitGroup
	for p := range procs {
		wg.Go(func() {
			var key, scratch []byte
			for i := p * len(l.scopes) / procs; i < (p+1)*len(l.scopes)/procs; i++ {
				sc := l.scopes[i]
				start, end := int(sc.first), int(sc.first+sc.count)
				filter := f.bits(i)
				for b := start / l.blockN; b*l.blockN < end; b++ {
					scratch = l.readBlock(b, scratch)
					for pos, off := b*l.blockN, 0; pos < end && off < len(scratch); pos++ {
						shared, _ := binary.Uvarint(scratch[off:])
						key, _, off = l.entryData(scratch, off, key)
						if pos < start {
							continue
						}
						// A block may begin in the preceding scope.
						// At this scope's first entry, insert every prefix.
						if pos == start {
							shared = 0
						}
						addScopePrefixes(filter, key, len(sc.key), int(shared))
					}
				}
			}
		})
	}
	wg.Wait()
	// The completed filter owns its bits. Release the mapping pages read
	// by its full scan so early queries fault only the blocks they need.
	_ = releaseLevelPages(l.m)
	return f
}

// Inherited complete prefixes were inserted for the preceding name. Limit
// hashing work on very long names. The seek uses the same prefix limit.
func addScopePrefixes(filter, key []byte, scopeLen, shared int) {
	end := min(len(key), scopeLen+scopePrefixMaxBytes)
	for at := max(scopeLen, shared); at < end; {
		dot := bytes.IndexByte(key[at:end], '.')
		if dot < 0 {
			break
		}
		at += dot + 1
		bloomAdd(filter, xxh3.Hash(key[scopeLen:at]))
	}
}

func (f *ScopePrefixFilter) bits(i int) []byte {
	return f.data[f.offsets[i]:f.offsets[i+1]]
}
