package prompart

import (
	"context"
	"errors"
	"maps"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
)

type discoverySource struct {
	bounds blockBounds
	index  *index.Reader
}

func discoveryFixture(t *testing.T) (*Reader, []discoverySource) {
	t.Helper()
	root, sources := importDiscoveryFixture(t)
	return openTestReader(t, root, ReaderOptions{}), sources
}

func importDiscoveryFixture(t *testing.T) (string, []discoverySource) {
	t.Helper()
	root := t.TempDir()
	makeSeries := func(metric, name, value string, times ...int64) testSeries {
		ls := []prom.Label{{Name: prom.NameLabel, Value: metric}}
		if name != "" {
			ls = append(ls, prom.Label{Name: name, Value: value})
		}
		return testSeries{labels: ls, times: [][]int64{times}}
	}
	var sources []discoverySource
	for i, rows := range [][]testSeries{
		{makeSeries("temperature", "", "", 0, 2, 4), makeSeries("temperature", "room", "east", 1, 4), makeSeries("up", "room", "west", 4, 6)},
		{makeSeries("temperature", "", "", 10, 14), makeSeries("temperature", "room", "west", 12, 13), makeSeries("up", "zone", "north", 11, 14)},
		{makeSeries("temperature", "secret", "private", 0, 14)},
	} {
		bounds := []blockBounds{{0, 7}, {10, 15}, {0, 15}}[i]
		src := writeSourceBlockID(t, ulid.ULID{15: byte(i + 1)}, bounds, rows, nil)
		tenant := testTenant
		if i == 2 {
			tenant = "other-tenant"
		}
		if _, err := ImportBatch(t.Context(), BatchImportOptions{
			Source: src, Root: root, Tenant: tenant, BatchSeries: 1, PartBytes: DefaultPartBytes,
		}); err != nil {
			t.Fatal(err)
		}
		if tenant != testTenant {
			continue
		}
		ir, err := index.NewFileReader(src+"/index", index.DecodePostingsRaw)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = ir.Close() })
		sources = append(sources, discoverySource{bounds, ir})
	}
	return root, sources
}

// Resolve selectors using Prometheus's index postings. Absent matches are
// the complement of the existing values that fail the matcher.
func discoveryPostings(ctx context.Context, ir *index.Reader, matchers []*labels.Matcher) (index.Postings, error) {
	name, value := index.AllPostingsKey()
	all := func() (index.Postings, error) { return ir.Postings(ctx, name, value) }
	if len(matchers) == 0 {
		return all()
	}
	p := make([]index.Postings, 0, len(matchers))
	for _, m := range matchers {
		if m.Matches("") {
			allRows, err := all()
			if err != nil {
				return nil, err
			}
			rejected := ir.PostingsForLabelMatching(ctx, m.Name, func(v string) bool { return !m.Matches(v) })
			p = append(p, index.Without(allRows, rejected))
		} else {
			p = append(p, ir.PostingsForLabelMatching(ctx, m.Name, m.Matches))
		}
	}
	return index.Intersect(p...), nil
}

func discoverSourceIndex(t *testing.T, sources []discoverySource, req prom.SelectRequest) ([]string, []string, []labels.Labels) {
	t.Helper()
	names, values, series := map[string]bool{}, map[string]bool{}, map[string]labels.Labels{}
	ctx := t.Context()
	matchers, err := req.CompileMatchers()
	if err != nil {
		t.Fatal(err)
	}
	for _, source := range sources {
		if source.bounds.min > req.End || source.bounds.max <= req.Start {
			continue
		}
		ir := source.index
		postings, err := discoveryPostings(ctx, ir, matchers)
		if err != nil {
			t.Fatal(err)
		}
		blockNames, err := ir.LabelNamesFor(ctx, postings)
		if err != nil {
			t.Fatal(err)
		}
		for _, name := range blockNames {
			names[name] = true
		}
		allValues, err := ir.SortedLabelValues(ctx, "room", nil)
		if err != nil {
			t.Fatal(err)
		}
		postings, err = discoveryPostings(ctx, ir, matchers)
		if err != nil {
			t.Fatal(err)
		}
		valuePostings := make([]index.Postings, 0, len(allValues))
		for _, value := range allValues {
			p, err := ir.Postings(ctx, "room", value)
			if err != nil {
				t.Fatal(err)
			}
			valuePostings = append(valuePostings, p)
		}
		intersects, err := index.FindIntersectingPostings(postings, valuePostings)
		if err != nil {
			t.Fatal(err)
		}
		for _, i := range intersects {
			values[allValues[i]] = true
		}
		postings, err = discoveryPostings(ctx, ir, matchers)
		if err != nil {
			t.Fatal(err)
		}
		builder := labels.NewScratchBuilder(8)
		var metas []chunks.Meta
		for postings.Next() {
			if err := ir.Series(postings.At(), &builder, &metas); err != nil {
				t.Fatal(err)
			}
			for _, m := range metas {
				if m.OverlapsClosedInterval(req.Start, req.End) {
					ls := builder.Labels().Copy()
					series[string(ls.Bytes(nil))] = ls
					break
				}
			}
		}
		if err := postings.Err(); err != nil {
			t.Fatal(err)
		}
	}
	ordered := slices.Collect(maps.Values(series))
	slices.SortFunc(ordered, labels.Compare)
	return slices.Sorted(maps.Keys(names)), slices.Sorted(maps.Keys(values)), ordered
}

func TestSelectDiscoveryMatchesTSDBIndex(t *testing.T) {
	reader, sources := discoveryFixture(t)
	for _, tc := range []struct {
		name       string
		start, end int64
		matchers   []prom.Matcher
	}{
		{name: "both blocks", start: 0, end: 14},
		{name: "negative and absent label", start: 0, end: 14, matchers: []prom.Matcher{
			{Name: prom.NameLabel, Value: "up", Type: "!="}, {Name: "room", Value: "", Type: "="},
		}},
		{name: "negative regexp", start: 0, end: 14, matchers: []prom.Matcher{
			{Name: "room", Value: "w.*", Type: "!~"},
		}},
		{name: "regexp within second block", start: 10, end: 14, matchers: []prom.Matcher{
			{Name: "room", Value: "[ew].*", Type: "=~"},
		}},
		{name: "at chunk gap", start: 3, end: 3},
		{name: "between blocks", start: 7, end: 9},
		{name: "at block end", start: 15, end: 15},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := prom.SelectRequest{Tenant: testTenant, Start: tc.start, End: tc.end, Matchers: tc.matchers}
			wantNames, wantValues, wantSeries := discoverSourceIndex(t, sources, req)
			names, err := reader.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
			if err != nil || !slices.Equal(names, wantNames) {
				t.Fatalf("names = %v, %v; want %v", names, err, wantNames)
			}
			req.Label = "room"
			values, err := reader.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
			if err != nil || !slices.Equal(values, wantValues) {
				t.Fatalf("values = %v, %v; want %v", values, err, wantValues)
			}
			req.Label, req.LabelsOnly = "", true
			rows, err := reader.Select(t.Context(), req)
			if err != nil || len(rows) != len(wantSeries) {
				t.Fatalf("series = %v, %v; want %v", rows, err, wantSeries)
			}
			for i, row := range rows {
				if !labels.Equal(row.Labels, wantSeries[i]) || len(row.Samples) != 0 {
					t.Fatalf("series %d = %v; want %v and no samples", i, row, wantSeries[i])
				}
			}
		})
	}
	req := prom.SelectRequest{Tenant: "missing", Start: 0, End: 14}
	if got, err := reader.DiscoverLabels(t.Context(), req, prom.QueryLimits{}); err != nil || len(got) != 0 {
		t.Fatalf("missing tenant discovered names %v, %v", got, err)
	}
	req.Tenant = "other-tenant"
	req.Label = "secret"
	if got, err := reader.DiscoverLabels(t.Context(), req, prom.QueryLimits{}); err != nil || !slices.Equal(got, []string{"private"}) {
		t.Fatalf("other tenant discovered values %v, %v", got, err)
	}
	req.Label = ""
	if got, err := reader.Select(t.Context(), req); err != nil || len(got) != 1 || got[0].Labels.Get("secret") != "private" || len(got[0].Samples) != 2 {
		t.Fatalf("other tenant selected samples %v, %v", got, err)
	}
}

func TestSelectDiscoveryCancellation(t *testing.T) {
	reader, _ := discoveryFixture(t)
	base, cancel := context.WithCancel(t.Context())
	ctx := &pausedSelectContext{Context: base, entered: make(chan struct{}), resume: make(chan struct{})}
	defer cancel()
	req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 14}
	done := make(chan error, 1)
	go func() {
		_, err := reader.DiscoverLabels(ctx, req, prom.QueryLimits{})
		done <- err
	}()
	select {
	case <-ctx.entered:
	case err := <-done:
		t.Fatalf("discovery returned before scanning: %v", err)
	}
	cancel()
	close(ctx.resume)
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("discovery error = %v, want cancellation", err)
	}
	if !reader.mu.TryLock() {
		t.Fatal("canceled discovery kept the pinned reader locked")
	}
	reader.mu.Unlock()
}
