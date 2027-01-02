package prompart

import (
	"slices"
	"testing"

	"github.com/prometheus/prometheus/model/labels"
)

// spec: Exact label-pair postings narrow a 5-row Prometheus mapped-index fixture to 3 candidates.
func TestPerfMappedPairCandidates(t *testing.T) {
	// A second value with the same hash is placed ahead of the true hit.
	// The production lookup verifies text after the hash lookup.
	hash := imagePairHash("hit")
	m := mappedIndex{
		runs:         make([]byte, 5*imageRunSize),
		symbolEnds:   pairTestWords(1, 7, 10),
		symbols:      []byte("xmissedhit"),
		pairNames:    pairTestWords(0, 2),
		pairs:        pairTestWords(hash, 1, 4, hash, 2, 20),
		pairPostings: pairTestWords(1, 0, 1, 2, 4),
	}
	cases := []struct {
		kind  labels.MatchType
		value string
		want  []rowRange
	}{
		{labels.MatchEqual, "hit", []rowRange{{0, 1}, {2, 4}}},
		{labels.MatchRegexp, "hit|absent", []rowRange{{0, 1}, {2, 4}}},
		{labels.MatchEqual, "absent", nil},
		{labels.MatchEqual, "", []rowRange{{0, 5}}},
		{labels.MatchRegexp, "hit|", []rowRange{{0, 5}}},
		{labels.MatchNotEqual, "hit", []rowRange{{0, 5}}},
	}
	for _, tc := range cases {
		matcher := labels.MustNewMatcher(tc.kind, "x", tc.value)
		got, err := m.candidates(t.Context(), []*labels.Matcher{matcher})
		if err != nil || !slices.Equal(got, tc.want) {
			t.Errorf("%s candidates = %v, %v; want %v", matcher, got, err, tc.want)
		}
	}
}

func pairTestWords(words ...uint32) []byte {
	var out []byte
	for _, v := range words {
		out = imageOrder.AppendUint32(out, v)
	}
	return out
}
