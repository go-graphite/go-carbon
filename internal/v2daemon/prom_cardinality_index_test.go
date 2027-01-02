package v2daemon

import (
	"context"
	"errors"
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

type cardinalityWorkContext struct {
	context.Context
	checks int
}

func (work *cardinalityWorkContext) Err() error {
	work.checks++
	return work.Context.Err()
}

// spec: A warm live cardinality lookup for 3 of 12,003 series makes at most 32 cancellation checks instead of visiting the whole head.
func TestPerfPromCardinalityPostingsSelectRefs(t *testing.T) {
	const tenant = "postings"
	now := time.Now().UnixMilli()
	p := &PrometheusStore{
		latest: promLatest{
			tokens: make(map[string]uint64), points: make(map[string]promLatestPoint),
		},
		heads:           map[string]*promHeadCensus{tenant: {floor: now - 1}},
		activityTimeout: time.Hour,
	}
	write := func(org, metric, group string, id int) {
		name := promwire.Name(org, []promwire.Label{
			{Name: labels.MetricName, Value: metric}, {Name: "group", Value: group},
			{Name: "id", Value: strconv.Itoa(id)},
		})
		receipt := p.latest.receiptBatch(org, now)
		p.latest.setPoint(p.latest.encode(name), promLatestPoint{}.advance(points.Point{Timestamp: now, Value: 1}, receipt))
		receipt.publish()
	}
	for i := range 12_000 {
		write(tenant, "unrelated", "bulk", i)
	}
	write(tenant, "target", "hot", 1)
	write(tenant, "target", "", 2)
	write(tenant, "target", "cold", 3)
	write("another", "target", "hot", 4)
	if len(p.cardinality.hashes) != 0 {
		t.Fatal("ingestion built the selector index")
	}
	c := &p.cardinality
	metric := labels.MustNewMatcher(labels.MatchEqual, labels.MetricName, "target")
	selection := prom.CardinalitySelection{Matchers: []*labels.Matcher{metric}, Total: true}
	count := 0
	visit := func(prom.CardinalitySeries) error { count++; return nil }
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := p.ReadPromCardinalityMatching(canceled, tenant, prom.CardinalityActive, selection, visit); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled first read: %v", err)
	}
	if len(c.hashes) != 0 || count != 0 {
		t.Fatal("canceled lookup published refs or served rows")
	}
	if total, err := p.ReadPromCardinalityMatching(t.Context(), tenant, prom.CardinalityActive, selection, visit); err != nil || total != 12003 || count != 3 {
		t.Fatalf("lazy read: matched %d, total %d, err %v", count, total, err)
	}
	work := &cardinalityWorkContext{Context: t.Context()}
	count = 0
	selection.Total = false
	if _, err := p.ReadPromCardinalityMatching(work, tenant, prom.CardinalityActive, selection, visit); err != nil || count != 3 || work.checks > 32 {
		t.Fatalf("warm selection: visits=%d checks=%d err=%v", count, work.checks, err)
	}
	postings := c.tenants[tenant]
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

func TestPromCardinalityReadKeepsCommittedSnapshotDuringWrites(t *testing.T) {
	const tenant = "postings"
	p, err := OpenPrometheusStore(t.Context(), PrometheusConfig{
		Path: t.TempDir(), ActivityTimeout: time.Hour, SealInterval: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := p.Close(); err != nil {
			t.Error(err)
		}
	})
	now := time.Now()
	write := func(at time.Time, ids ...string) {
		t.Helper()
		var batch []promwire.WriteSeries
		for _, id := range ids {
			batch = append(batch, promwire.WriteSeries{
				Name: promwire.Name(tenant, []promwire.Label{
					{Name: labels.MetricName, Value: "target"},
					{Name: "group", Value: "hot"},
					{Name: "id", Value: id},
				}),
				Data: []points.Point{{Timestamp: now.UnixMilli(), Value: 1}},
			})
		}
		if reject, err := p.AppendPrometheusTyped(t.Context(), tenant, batch, prom.AuxiliaryBatch{}, at); err != nil || reject != nil {
			t.Fatalf("write: reject=%v, err=%v", reject, err)
		}
	}
	write(now, "a", "b")
	selection := prom.CardinalitySelection{
		Matchers: []*labels.Matcher{labels.MustNewMatcher(labels.MatchEqual, "group", "hot")},
		Total:    true,
	}
	started := make(chan struct{})
	resume := make(chan struct{})
	type readResult struct {
		ids   []string
		total int
		err   error
	}
	finished := make(chan readResult, 1)
	go func() {
		var result readResult
		result.total, result.err = p.ReadPromCardinalityMatching(t.Context(), tenant, prom.CardinalityActive, selection, func(row prom.CardinalitySeries) error {
			result.ids = append(result.ids, row.Labels.Get("id"))
			if len(result.ids) == 1 {
				close(started)
				<-resume
			}
			return nil
		})
		finished <- result
	}()
	defer func() {
		select {
		case <-resume:
		default:
			close(resume)
		}
	}()
	select {
	case <-started:
	case result := <-finished:
		t.Fatalf("first read completed before its visitor: %+v", result)
	}

	// Update one old receipt, add a ref, and try to overwrite the new
	// receipt with an older timestamp. The first read retains its labels.
	write(now.Add(time.Millisecond), "a", "c")
	write(now, "a", "c")
	var got []string
	total, err := p.ReadPromCardinalityMatching(t.Context(), tenant, prom.CardinalityActive, selection, func(row prom.CardinalitySeries) error {
		got = append(got, row.Labels.Get("id"))
		return nil
	})
	if err != nil || total != 3 || !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("second read: ids %v, total %d, err %v", got, total, err)
	}
	p.accountingMu.RLock()
	newer, err := activePromTotal(t.Context(), p.latest.receipts[tenant], now.UnixMilli()+1)
	p.accountingMu.RUnlock()
	if err != nil || newer != 2 {
		t.Fatalf("new receipt bucket: %d / %v", newer, err)
	}

	close(resume)
	first := <-finished
	if first.err != nil || first.total != 2 || !slices.Equal(first.ids, []string{"a", "b"}) {
		t.Fatalf("first read: ids %v, total %d, err %v", first.ids, first.total, first.err)
	}
}
