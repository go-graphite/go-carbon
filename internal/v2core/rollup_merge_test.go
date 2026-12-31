package v2core

import (
	"cmp"
	"slices"
	"testing"
)

func TestMergeArchiveRunPair(t *testing.T) {
	tests := []struct {
		name        string
		left, right []uint32
	}{
		{"forward left streak", []uint32{1, 2, 3, 4, 5, 50}, []uint32{9, 20, 30, 40, 45, 55}},
		{"forward right streak", []uint32{8, 50}, []uint32{1, 2, 3, 4, 5, 7, 9, 55}},
		{"backward left streak", []uint32{1, 30, 31, 32, 33, 34, 35, 50}, []uint32{5, 20, 40}},
		{"backward right streak", []uint32{1, 2, 3, 6, 9, 14, 18, 24, 29, 60}, []uint32{8, 30, 31, 32, 33, 34, 80}},
		{"forward alternating", []uint32{0, 2, 4, 6, 8}, []uint32{1, 3, 5, 7, 9}},
		{"backward alternating", []uint32{0, 2, 4, 6, 8, 10}, []uint32{1, 3, 5, 7, 9}},
		{"forward equal keys", []uint32{5, 5, 10, 11, 15}, []uint32{1, 2, 3, 4, 5, 5, 10, 16}},
		{"backward equal keys", []uint32{0, 1, 2, 3, 4, 5, 5, 5, 6, 7, 8, 9}, []uint32{5, 5}},
		{"empty left", nil, []uint32{0, 1}},
		{"empty right", []uint32{0, 1}, nil},
		{"both empty", nil, nil},
		{"forward left end", []uint32{1, 2, 3, 4, 5}, []uint32{0, 10, 11, 12, 13, 14}},
		{"forward right end", []uint32{1, 6}, []uint32{2, 3, 4, 5}},
		{"backward left end", []uint32{4, 5, 6, 7, 8, 9}, []uint32{1, 10}},
		{"backward right end", []uint32{0, 1, 2, 3, 4, 10}, []uint32{5, 6, 7, 8}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rows := make([]slotCandidate, 0, len(tt.left)+len(tt.right))
			for source, slots := range [2][]uint32{tt.left, tt.right} {
				for i, slot := range slots {
					rows = append(rows, slotCandidate{
						slotFlags: slot | uint32(i%2)*slotCorrection,
						source:    source,
						order:     uint64(i),
					})
				}
			}
			want := slices.Clone(rows)
			slices.SortStableFunc(want, func(a, b slotCandidate) int {
				return cmp.Compare(a.slot(), b.slot())
			})

			mid := len(tt.left)
			scratch := make([]slotCandidate, min(mid, len(tt.right)))
			mergeArchiveRunPair(rows[:mid], rows[mid:], rows, scratch)
			if !slices.Equal(rows, want) {
				t.Fatalf("merged rows differ from stable sort:\n got %+v\nwant %+v", rows, want)
			}
		})
	}
}
