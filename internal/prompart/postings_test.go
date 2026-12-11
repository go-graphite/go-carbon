package prompart

import (
	"slices"
	"testing"

	"github.com/prometheus/prometheus/model/labels"
)

func TestSelectPostingsFollowSourceOrder(t *testing.T) {
	keys := []labels.Labels{
		labels.FromStrings("Area", "a", "__name__", "temperature", "room", ""),
		labels.FromStrings("Area", "b", "__name__", "humidity"),
		labels.FromStrings("Area", "c", "__name__", "temperature", "room", "west"),
		labels.FromStrings("Area", "d", "__name__", "pressure", "room", "east"),
		labels.FromStrings("Area", "e", "room", "west"),
	}
	builder := newQueryIndexBuilder()
	for _, key := range keys {
		if err := builder.add(key); err != nil {
			t.Fatal(err)
		}
	}
	q := builder.index
	for _, test := range []struct {
		name     string
		matchers []*labels.Matcher
		want     []int
	}{
		{"interleaved equality", []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "temperature")}, []int{0, 2}},
		{"metric regexp", []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "__name__", "humidity|temperature")}, []int{0, 1, 2}},
		{"missing metric", []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "__name__", "")}, []int{4}},
		{"empty or absent label", []*labels.Matcher{labels.MustNewMatcher(labels.MatchNotRegexp, "room", ".+")}, []int{0, 1}},
		{"broad regexp", []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, "__name__", ".*")}, []int{0, 1, 2, 3, 4}},
	} {
		t.Run(test.name, func(t *testing.T) {
			candidates, err := q.candidates(t.Context(), test.matchers)
			if err != nil {
				t.Fatal(err)
			}
			var got []int
			err = visitPostings(t.Context(), candidates, func(row int) error {
				if q.matches(row, test.matchers) {
					got = append(got, row)
				}
				return nil
			})
			if err != nil || !slices.Equal(got, test.want) {
				t.Fatalf("matched ordinals = %v, %v, want %v", got, err, test.want)
			}
		})
	}
}
