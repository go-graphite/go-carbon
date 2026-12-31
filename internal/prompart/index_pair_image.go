package prompart

import (
	"cmp"
	"context"
	"math"
	"slices"

	"github.com/cespare/xxhash/v2"
	"github.com/go-graphite/go-carbon/internal/prom"
)

const (
	imagePairNameBytes = 8
	imagePairBytes     = 12
)

type imageLabelPair struct{ name, value uint32 }

type imagePairEntry struct {
	imageLabelPair
	hash  uint32
	first rowRange
	more  []rowRange
}

type imagePairDirectory struct {
	entries      []imagePairEntry
	names        uint64
	postingBytes uint64
}

// The sorted hash avoids following a value's symbol offset at each probe.
// Full symbol equality resolves collisions, so the hash cannot exclude a row.
func imagePairHash(value string) uint32 { return uint32(xxhash.Sum64String(value)) }

func buildImagePairs(ctx context.Context, q *queryIndex) (imagePairDirectory, error) {
	var dir imagePairDirectory
	ordinals := make(map[imageLabelPair]int)
	for row := range len(q.offsets) - 1 {
		if row%4096 == 0 {
			if err := ctx.Err(); err != nil {
				return imagePairDirectory{}, err
			}
		}
		for ids := q.labelPairs(row); len(ids) != 0; ids = ids[2:] {
			pair := imageLabelPair{ids[0], ids[1]}
			value := q.symbols[pair.value]
			if q.symbols[pair.name] == prom.NameLabel || value == "" {
				continue
			}
			span := rowRange{uint32(row), uint32(row) + 1}
			i, ok := ordinals[pair]
			if !ok {
				ordinals[pair] = len(dir.entries)
				dir.entries = append(dir.entries, imagePairEntry{imageLabelPair: pair, hash: imagePairHash(value), first: span})
				continue
			}
			entry := &dir.entries[i]
			last := &entry.first
			if n := len(entry.more); n != 0 {
				last = &entry.more[n-1]
			}
			if last.end == span.start {
				last.end = span.end
			} else {
				entry.more = append(entry.more, span)
			}
		}
	}
	slices.SortFunc(dir.entries, func(a, b imagePairEntry) int {
		return cmp.Or(cmp.Compare(q.symbols[a.name], q.symbols[b.name]), cmp.Compare(a.hash, b.hash), cmp.Compare(a.value, b.value))
	})
	for i, entry := range dir.entries {
		if i == 0 || entry.name != dir.entries[i-1].name {
			dir.names++
		}
		dir.postingBytes += entry.postingBytes()
	}
	// The derivative is optional even for a part whose postings cannot fit.
	if dir.names*imagePairNameBytes > math.MaxUint32 || uint64(len(dir.entries))*imagePairBytes > math.MaxUint32 ||
		dir.postingBytes > math.MaxUint32 {
		return imagePairDirectory{}, ctx.Err()
	}
	return dir, ctx.Err()
}

func (e imagePairEntry) postingBytes() uint64 {
	if len(e.more) == 0 && e.first.end-e.first.start == 1 {
		return 4
	}
	return (1 + uint64(len(e.more))) * rowRangeBytes
}

// The three appended sections are name IDs with end entry ordinals, value
// hashes/IDs with end byte offsets, and sorted disjoint row ranges. A
// four-byte posting contains a single row ordinal.
func (d imagePairDirectory) write(w *indexImageWriter) {
	w.u64(d.names * imagePairNameBytes)
	w.u64(uint64(len(d.entries)) * imagePairBytes)
	w.u64(d.postingBytes)
	for i, e := range d.entries {
		if i+1 == len(d.entries) || e.name != d.entries[i+1].name {
			w.u32(e.name)
			w.u32(uint32(i + 1))
		}
	}
	var end uint32
	for _, e := range d.entries {
		end += uint32(e.postingBytes())
		w.u32(e.hash)
		w.u32(e.value)
		w.u32(end)
	}
	for _, e := range d.entries {
		w.u32(e.first.start)
		if e.postingBytes() == 4 {
			continue
		}
		w.u32(e.first.end)
		for _, span := range e.more {
			w.u32(span.start)
			w.u32(span.end)
		}
	}
}

// Keep the hash directory used by exact lookups. The trailing directory
// maps each label's values in byte order to their existing pair ordinals.
func (d imagePairDirectory) writeValueOrder(w *indexImageWriter, symbols []string) {
	var ordinals []uint32
	for first := 0; first < len(d.entries); {
		end := first + 1
		for end < len(d.entries) && d.entries[end].name == d.entries[first].name {
			end++
		}
		ordinals = ordinals[:0]
		for i := first; i < end; i++ {
			ordinals = append(ordinals, uint32(i))
		}
		slices.SortFunc(ordinals, func(a, b uint32) int {
			return cmp.Compare(symbols[d.entries[a].value], symbols[d.entries[b].value])
		})
		for _, i := range ordinals {
			w.u32(i)
		}
		first = end
	}
}
