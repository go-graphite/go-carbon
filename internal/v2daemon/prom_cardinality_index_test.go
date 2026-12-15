package v2daemon

import (
	"fmt"
	"slices"
	"strconv"
	"testing"
	"time"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

func TestPromCardinalityPostingsSelectRefs(t *testing.T) {
	const tenant = "postings"
	now := time.Now().UnixMilli()
	p := &PrometheusStore{
		latest: promLatest{
			tokens: make(map[string]uint64), points: make(map[string]promLatestPoint),
			cardinality: newPromCardinalityIndex(),
		},
		heads:           map[string]*promHeadCensus{tenant: {floor: now - 1}},
		activityTimeout: time.Hour,
	}
	write := func(org, metric, group string, id int) {
		name := promwire.Name(org, []promwire.Label{
			{Name: labels.MetricName, Value: metric}, {Name: "group", Value: group},
			{Name: "id", Value: strconv.Itoa(id)},
		})
		p.latest.setPoint(p.latest.encode(name), promLatestPoint{Point: points.Point{Timestamp: now, Value: 1}, receivedMS: now})
	}
	for i := range 12_000 {
		write(tenant, "unrelated", "bulk", i)
	}
	write(tenant, "target", "hot", 1)
	write(tenant, "target", "", 2)
	write(tenant, "target", "cold", 3)
	write("another", "target", "hot", 4)
	p.recountPromHead(tenant, p.heads[tenant])
	c := p.latest.cardinality
	postings := c.tenants[tenant]

	metric := labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "target")
	for _, tc := range []struct {
		name     string
		matchers []*labels.Matcher
		want     []storage.SeriesRef
	}{
		{"equality", []*labels.Matcher{metric}, []storage.SeriesRef{12001, 12002, 12003}},
		{"negative", []*labels.Matcher{labels.MustNewMatcher(labels.MatchNotEqual, labels.MetricName, "unrelated")}, []storage.SeriesRef{12001, 12002, 12003}},
		{"regex", []*labels.Matcher{labels.MustNewMatcher(labels.MatchRegexp, labels.MetricName, "tar.*")}, []storage.SeriesRef{12001, 12002, 12003}},
		{"negative-regex", []*labels.Matcher{labels.MustNewMatcher(labels.MatchNotRegexp, "group", "bulk|hot")}, []storage.SeriesRef{12002, 12003}},
		{"missing", []*labels.Matcher{metric, labels.MustNewMatcher(labels.MatchEqual, "group", "")}, []storage.SeriesRef{12002}},
		{"missing-regex", []*labels.Matcher{metric, labels.MustNewMatcher(labels.MatchRegexp, "group", "|hot")}, []storage.SeriesRef{12001, 12002}},
		{"intersection", []*labels.Matcher{metric, labels.MustNewMatcher(labels.MatchEqual, "group", "cold")}, []storage.SeriesRef{12003}},
		{"empty-intersection", []*labels.Matcher{metric, labels.MustNewMatcher(labels.MatchEqual, "group", "bulk")}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			matched, err := postings.candidates(t.Context(), tc.matchers, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			var got []storage.SeriesRef
			for matched.Next() {
				got = append(got, matched.At())
			}
			if !slices.Equal(got, tc.want) || matched.Err() != nil {
				t.Fatalf("refs = %v, want %v (err %v)", got, tc.want, matched.Err())
			}
		})
	}
	for _, count := range []uint64{3, 32, 128, 257} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			var want []string
			for i, group := range []string{"hot", "", "cold"} {
				ls := labels.FromStrings(labels.MetricName, "target", "id", strconv.Itoa(i+1))
				if group != "" {
					ls = labels.FromStrings(labels.MetricName, "target", "group", group, "id", strconv.Itoa(i+1))
				}
				if labels.StableHash(ls)%count == 1 {
					want = append(want, ls.Get("id"))
				}
			}
			var got []string
			total, err := p.ReadPromCardinalityMatching(t.Context(), tenant, prom.CardinalityActive,
				prom.CardinalitySelection{Matchers: []*labels.Matcher{metric}, ShardIndex: 1, ShardCount: count, Total: true},
				func(row prom.CardinalitySeries) error {
					got = append(got, row.Labels.Get("id"))
					return nil
				})
			if err != nil || total != 12003 || !slices.Equal(got, want) {
				t.Fatalf("shard got %v / %d, want %v / 12003: %v", got, total, want, err)
			}
		})
	}
}
