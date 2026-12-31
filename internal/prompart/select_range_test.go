package prompart

import (
	"reflect"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/prom"
)

func TestGroupedRangeInProcessMatchesBatch(t *testing.T) {
	local := t.TempDir()
	src := writeSourceBlock(t, blockBounds{0, 110}, []testSeries{
		{labels: []promwire.Label{{Name: promwire.NameLabel, Value: "demo_a"}, {Name: "room", Value: "east"}}, times: [][]int64{{6, 48, 97}}},
		{labels: []promwire.Label{{Name: promwire.NameLabel, Value: "demo_a"}, {Name: "room", Value: "west"}}, times: [][]int64{{21, 100}}},
		{labels: []promwire.Label{{Name: promwire.NameLabel, Value: "demo_b"}, {Name: "room", Value: "west"}}, times: [][]int64{{50, 90}}},
	}, nil)
	if _, err := ImportBatch(t.Context(), BatchImportOptions{
		Source: src, Root: local, Tenant: testTenant, BatchSeries: 1, PartBytes: DefaultPartBytes,
	}); err != nil {
		t.Fatal(err)
	}
	reader := openTestReader(t, local, ReaderOptions{BlocksCacheBytes: 1 << 20})
	grouped := prom.SelectRequest{Tenant: testTenant, Start: 0, End: 100,
		Mode: prom.SelectWindow, EvalStart: 50, EvalEnd: 100, Step: 50, Range: 25, Func: "max_over_time",
		Aggregate: prom.AggregateRequest{Op: prom.AggregateSum, Start: 50, End: 100, Step: 50}}
	for _, tc := range []struct {
		name        string
		matchers    []prom.Matcher
		wantDecline bool
	}{
		{name: "matching parts", matchers: []prom.Matcher{{Name: promwire.NameLabel, Value: "demo_a", Type: "="}}},
		{name: "duplicate output labels", wantDecline: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := grouped
			req.Matchers = tc.matchers
			rawReq := req
			rawReq.Mode = 0
			raw, err := reader.Select(t.Context(), rawReq)
			if err != nil {
				t.Fatal(err)
			}
			want, wantResult, err := prom.EvaluateSelectRangeInProcess(t.Context(), req, raw)
			if err != nil || (wantResult == nil) != tc.wantDecline {
				t.Fatalf("batch result = %+v, %v, decline want %t", wantResult, err, tc.wantDecline)
			}
			if wantResult == nil {
				want = raw
			}
			rows, result, handled, err := reader.SelectGroupedRangeInProcess(t.Context(), req)
			if err != nil || !handled {
				t.Fatalf("streamed result handled = %t, %v", handled, err)
			}
			if !reflect.DeepEqual(rows, want) || !reflect.DeepEqual(result, wantResult) {
				t.Fatalf("streamed rows %+v (%+v), want %+v (%+v)", rows, result, want, wantResult)
			}
		})
	}
	// Publications with disk caching disabled also need the ordinary path.
	reader.blocks[0].manifestPin = v2part.Digest{1}
	if _, _, handled, err := reader.SelectGroupedRangeInProcess(t.Context(), grouped); handled || err != nil {
		t.Errorf("remote inventory was handled by the local path: handled=%t, err=%v", handled, err)
	}
}
