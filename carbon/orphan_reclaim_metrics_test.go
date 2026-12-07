package carbon

import (
	"context"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/prometheus/client_golang/prometheus"
)

func TestOnlineReclaimMetrics(t *testing.T) {
	t.Parallel()
	db, err := store.Open(t.TempDir(), store.Options{ExactBlocks: true, CacheSize: 1 << 20, SyncInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, name := range []string{"a", "b"} {
		if _, err = db.Create(context.Background(), store.MetricConfig{Name: name, Retentions: []store.Retention{{Step: 60, Count: 60}}, AggregationMethod: store.Average}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err = db.StartOnlineReclaim(context.Background(), store.OnlineReclaimOptions{UnreferencedOptions: store.UnreferencedOptions{Below: 2}}); err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(&migrationCollector{app: &App{MetricStore: db}})
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{"store_orphan_reclaim_ids_swept": true, "store_orphan_reclaim_ranges_deleted": true, "store_orphan_reclaim_estimated_bytes": true, "store_orphan_reclaim_reclaimed_bytes": true, "store_orphan_reclaim_paused": true, "store_orphan_reclaim_state": true}
	for _, family := range families {
		if _, ok := want[family.GetName()]; ok {
			if family.GetName() == "store_orphan_reclaim_state" && family.Metric[0].GetGauge().GetValue() != 1 {
				t.Fatal("wrong running state")
			}
			delete(want, family.GetName())
		}
	}
	if len(want) != 0 {
		t.Fatal("missing metrics", want)
	}
}
