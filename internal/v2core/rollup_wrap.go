package v2core

import (
	"sync"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// Only the high interval's predecessor can also be visited by the low
// interval. Retain its decoded rows per part for the rest of this request.
type archiveWrapRead struct {
	lowUntil int64
	scratch  *archiveWrapScratch
}

type archiveWrapBlock struct {
	part    *readPart
	start   int64
	records []sealrollup.Record
}

type archiveWrapScratch struct {
	rows   []sealrollup.Record
	blocks [16]archiveWrapBlock
	n      int
}

// Bound scratch by both block count and allocated rows. A larger wrap
// continues to use the ordinary per-scan decoder for its remaining parts.
var archiveWrapPool = sync.Pool{
	New: func() any {
		return &archiveWrapScratch{rows: make([]sealrollup.Record, 0, 4*v2part.MaxDenseSlots)}
	},
}

func (w *archiveWrapRead) release() {
	if s := w.scratch; s != nil {
		clear(s.blocks[:s.n])
		s.rows, s.n = s.rows[:0], 0
		archiveWrapPool.Put(s)
	}
}

func (w *archiveWrapRead) block(part *readPart) *archiveWrapBlock {
	if s := w.scratch; s != nil {
		for i := range s.blocks[:s.n] {
			if s.blocks[i].part == part {
				return &s.blocks[i]
			}
		}
	}
	return nil
}

func (w *archiveWrapRead) decode(dst []sealrollup.Record, part *readPart, key v2part.Key, value []byte) (records, scratch []sealrollup.Record, err error) {
	if w.scratch == nil {
		w.scratch = archiveWrapPool.Get().(*archiveWrapScratch)
	}
	s := w.scratch
	var available []sealrollup.Record
	if s.n < len(s.blocks) && cap(s.rows)-len(s.rows) >= v2part.MaxDenseSlots {
		available = s.rows[len(s.rows):]
	} else {
		records, err = v2part.DecodeSlotsInto(dst, key.Archive, key.BlockStart, value)
		return records, records, err
	}
	records, err = v2part.DecodeSlotsInto(available, key.Archive, key.BlockStart, value)
	if err == nil && len(records) != 0 {
		s.blocks[s.n] = archiveWrapBlock{part, key.BlockStart, records}
		s.rows = s.rows[:len(s.rows)+len(records)]
		s.n++
	}
	return records, dst, err
}
