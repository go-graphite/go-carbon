package prompart

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
)

func TestFloatSealLabelStartAfterExpiry(t *testing.T) {
	dir := t.TempDir()
	first, second := filepath.Join(dir, "first"), filepath.Join(dir, "second")
	id := v2part.PartID{1}
	r := NewFloatReader(ReaderOptions{PostingsCacheBytes: 1 << 20})
	write := func(path, metric string, stamp int64, seq uint64) {
		t.Helper()
		head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{
			"tenant": {{
				Name: string(prom.AppendValidatedName(nil, "tenant", metric, nil)),
				Data: []points.Point{{Timestamp: stamp, Value: 1}},
			}},
		})
		if err != nil {
			t.Fatal(err)
		}
		seal, err := PublishFloatSeal(t.Context(), path, id, seq, seq, r.WithFloatSealLabelBounds(head), true)
		if err != nil {
			t.Fatal(err)
		}
		r.InstallFloatSeal(seal, 0)
	}
	write(first, "old", 100, 1)
	write(second, "survivor", 2000, 2)

	check := func() {
		t.Helper()
		req := prom.SelectRequest{Tenant: "tenant", Start: 99}
		for _, end := range []int64{100, 101, 102} {
			req.End = end
			for _, name := range []string{"", "__name__"} {
				req.Label = name
				got, err := r.DiscoverLabels(t.Context(), req, prom.QueryLimits{})
				var want []string
				if end >= 101 {
					want = []string{"__name__"}
					if name != "" {
						want = []string{"survivor"}
					}
				}
				if err != nil || !reflect.DeepEqual(got, want) {
					t.Fatalf("discovery end %d label %q = %v, %v, want %v", end, name, got, err, want)
				}
			}
			req.Label = ""
			for _, labelsOnly := range []bool{false, true} {
				req.LabelsOnly = labelsOnly
				if rows, err := r.Select(t.Context(), req); err != nil || len(rows) != 0 {
					t.Fatalf("select end %d labels only %t = %v, %v", end, labelsOnly, rows, err)
				}
			}
		}
	}
	period := func(string) time.Duration { return time.Second }
	plans, err := r.PlanFloatExpiry(time.UnixMilli(1500), period)
	gen := FloatGeneration{First: 1, Last: 1}
	if err != nil || len(plans[gen]) != 1 {
		t.Fatalf("expiry plans %v, %v", plans, err)
	}
	expired, _, err := CommitFloatExpiry(first, id, gen, plans[gen], nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.ExpireFloatParts(map[v2part.PartID]struct{}{plans[gen][0].ID: {}}); err != nil {
		t.Fatal(err)
	}
	if err := expired.Reclaim(first, ""); err != nil {
		t.Fatal(err)
	}
	if entries, err := os.ReadDir(first); err != nil || len(entries) != 2 {
		t.Fatalf("expired seal artifacts %v, %v", entries, err)
	}
	check()
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	r = NewFloatReader(ReaderOptions{})
	t.Cleanup(func() { _ = r.Close() })
	for i, path := range []string{first, second} {
		seq := uint64(i + 1)
		seal, err := OpenFloatSeal(t.Context(), path, id, seq, seq, false)
		if err != nil {
			t.Fatal(err)
		}
		r.InstallFloatSeal(seal, 0)
	}
	check()
}
