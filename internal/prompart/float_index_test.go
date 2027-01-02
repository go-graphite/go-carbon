package prompart

import (
	"maps"
	"slices"
	"testing"

	"github.com/prometheus/prometheus/model/labels"
)

// spec: A writable index of 4 series with two label layouts stores 2 shared layouts and one value ID per label.
func TestPerfCompactFloatIndex(t *testing.T) {
	dense := newQueryIndexBuilder()
	for _, key := range []labels.Labels{
		labels.FromStrings("__name__", "a", "instance", "first", "zone", "east"),
		labels.FromStrings("__name__", "a", "instance", "second", "zone", "west"),
		labels.FromStrings("__name__", "b", "zone", "east"),
		labels.FromStrings("__name__", "b", "zone", ""),
	} {
		if err := dense.add(key); err != nil {
			t.Fatal(err)
		}
	}
	compact, ok := compactFloatIndex(&dense.index).(*floatQueryIndex)
	if !ok || len(compact.layouts) != 2 || len(compact.values) != len(dense.index.pairs) {
		t.Fatal("expected two shared layouts holding only value IDs per row")
	}
	cases := []*labels.Matcher{
		labels.MustNewMatcher(labels.MatchEqual, "__name__", "b"),
		labels.MustNewMatcher(labels.MatchEqual, "instance", ""),
		labels.MustNewMatcher(labels.MatchNotEqual, "zone", ""),
		labels.MustNewMatcher(labels.MatchRegexp, "zone", "east|west"),
	}
	builder := labels.NewScratchBuilder(4)
	for row := range len(dense.index.offsets) - 1 {
		got, want := compact.labelsAt(row, &builder), dense.index.labelsAt(row, &builder)
		if !labels.Equal(got, want) {
			t.Fatalf("row %d: %s != %s", row, got, want)
		}
		for _, matcher := range cases {
			m := []*labels.Matcher{matcher}
			if compact.matches(row, m) != dense.index.matches(row, m) {
				t.Fatalf("row %d differs for %s", row, matcher)
			}
			got, err := compact.candidates(t.Context(), m)
			want, denseErr := dense.index.candidates(t.Context(), m)
			if err != nil || denseErr != nil || !slices.Equal(got, want) {
				t.Fatalf("candidates for %s: %v %v != %v %v", matcher, got, err, want, denseErr)
			}
		}
		for _, name := range []string{"", "instance", "zone", "absent"} {
			got, want := map[string]struct{}{}, map[string]struct{}{}
			compact.collectLabels(row, name, got)
			dense.index.collectLabels(row, name, want)
			if !maps.Equal(got, want) {
				t.Fatalf("row %d %q: %v != %v", row, name, got, want)
			}
		}
	}
}

func TestCompactFloatIndexWideSymbols(t *testing.T) {
	const nameID, valueID = 1 << 16, 1<<16 + 1
	symbols := make([]string, valueID+1)
	symbols[nameID], symbols[valueID] = "instance", "server"
	dense := &queryIndex{offsets: []uint32{0, 2}, pairs: []uint32{nameID, valueID}, symbols: symbols}
	compact, ok := compactFloatIndex(dense).(*floatQueryIndex)
	if !ok || compact.width != 3 || len(compact.values) != 3 {
		t.Fatal("wide IDs should fit in a three-byte row")
	}
	builder := labels.NewScratchBuilder(1)
	if got := compact.labelsAt(0, &builder); !labels.Equal(got, labels.FromStrings("instance", "server")) {
		t.Fatalf("wide labels decoded as %v", got)
	}
	if value, found := compact.labelValue(0, "instance"); !found || value != "server" {
		t.Fatalf("wide label lookup returned %q, %t", value, found)
	}
}
