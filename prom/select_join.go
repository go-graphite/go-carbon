package prom

import (
	"encoding/binary"
	"slices"
)

const (
	MaxJoinLabels   = 8
	MaxJoinKeys     = 4096
	MaxJoinKeyBytes = 64 << 10
)

// ValidJoinKeys checks the optional hint independently of the original Select.
// Each tuple has exactly one length-prefixed value per sorted label name.
func (r SelectRequest) ValidJoinKeys() bool {
	if r.JoinSeriesLimit == 0 || len(r.JoinLabels) == 0 || len(r.JoinLabels) > MaxJoinLabels ||
		len(r.JoinKeys) == 0 || len(r.JoinKeys) > MaxJoinKeys || !slices.IsSorted(r.JoinLabels) {
		return false
	}
	bytes := 0
	for i, name := range r.JoinLabels {
		if name == "" || i > 0 && name == r.JoinLabels[i-1] {
			return false
		}
		bytes += len(name)
	}
	for _, key := range r.JoinKeys {
		bytes += len(key)
		if bytes > MaxJoinKeyBytes {
			return false
		}
		tuple := []byte(key)
		for range r.JoinLabels {
			n, size := binary.Uvarint(tuple)
			if size <= 0 || n > uint64(len(tuple)-size) || (size > 1 && tuple[size-1] == 0) {
				return false
			}
			tuple = tuple[size+int(n):]
		}
		if len(tuple) != 0 {
			return false
		}
	}
	return true
}

// SelectJoinStats describes an accepted join hint. Rows skipped by a key
// selection keep their labels so the caller still sees the join metadata.
type SelectJoinStats struct {
	Peer          bool
	MatchedTuples int
	SkippedSeries int
	SourceSamples int64 // Original samples on an accepted key-filtered Select.
}
