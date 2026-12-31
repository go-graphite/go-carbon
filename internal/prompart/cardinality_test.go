package prompart

import (
	"context"
	"errors"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/prometheus/prometheus/model/labels"
)

func TestCardinalityCountsSourceRowsBeforeDedup(t *testing.T) {
	reader, sources := discoveryFixture(t)
	req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 14, Matchers: []prom.Matcher{
		{Name: prom.NameLabel, Value: "temperature", Type: "="},
	}}
	_, _, want := discoverSourceIndex(t, sources, req)
	if len(want) != 3 {
		t.Fatalf("fixture has %d unique label sets, want 3", len(want))
	}
	got, err := reader.CardinalityLabels(t.Context(), req, 4)
	if err != nil || !slices.EqualFunc(got, want, labels.Equal) {
		t.Fatalf("cardinality = %v, %v, TSDB = %v", got, err, want)
	}
	got, err = reader.CardinalityLabels(t.Context(), req, 3)
	var limit *prom.QueryLimitError
	if got != nil || !errors.As(err, &limit) || limit.Limit != 3 || limit.Reason != prom.FetchedSeriesLimit {
		t.Errorf("duplicate source row did not count toward limit: %v, %v", got, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := reader.CardinalityLabels(ctx, req, 4); got != nil || !errors.Is(err, context.Canceled) {
		t.Errorf("canceled read = %v, %v", got, err)
	}
}
