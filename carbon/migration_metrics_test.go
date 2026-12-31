package carbon

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/cache"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/stagetime"
	"github.com/go-graphite/go-carbon/internal/whisperio"
	"github.com/go-graphite/go-carbon/persister"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
)

func TestMigrationCollectorExportsFetchStages(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	now := time.Unix(100000, 0)
	db := expirationTestDB(t, &now)
	m := createExpirationMetric(t, db, "timed.fetch")
	if _, err := db.Fetch(context.Background(), m.Name, int(now.Unix())-60, int(now.Unix())); err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(&migrationCollector{app: &App{MetricStore: db}})
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	timings := db.FetchTimings()
	want := map[string]store.FetchTiming{"body": timings.Body, "read_view_close": timings.ReadViewClose, "iterator_close": timings.IteratorClose}
	found := 0
	for _, family := range families {
		name := family.GetName()
		if name != "pebble_fetch_stage_seconds_total" && name != "pebble_fetch_stage_calls_total" {
			continue
		}
		found++
		if len(family.Metric) != len(want) {
			t.Fatalf("%s: wrong number of stages", name)
		}
		for _, metric := range family.Metric {
			stage := metric.GetLabel()[0].GetValue()
			timing, ok := want[stage]
			if !ok {
				t.Fatalf("unexpected stage %q", stage)
			}
			value := float64(timing.Calls)
			if name == "pebble_fetch_stage_seconds_total" {
				value = float64(timing.Nanoseconds) / 1e9
			}
			if metric.GetCounter().GetValue() != value {
				t.Fatalf("%s{%s}: got %v, want %v", name, stage, metric.GetCounter().GetValue(), value)
			}
		}
	}
	if found != 2 || timings.Body.Calls != 1 || timings.ReadViewClose.Calls != 1 || timings.IteratorClose.Calls != 0 {
		t.Fatalf("missing fetch counters: families=%d timings=%+v", found, timings)
	}
}

func TestMigrationCollectorExportsMutationHistoryLookups(t *testing.T) {
	now := time.Unix(100000, 0)
	db := expirationTestDB(t, &now)
	m := createExpirationMetric(t, db, "proof.counter")
	for i := range 2 {
		if err := db.UpdateMany(t.Context(), m.Name, []store.Point{{Timestamp: now.Unix() - 2 + int64(i), Value: 1}}); err != nil {
			t.Fatal(err)
		}
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(&migrationCollector{app: &App{MetricStore: db}})
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]bool{
		"pebble_mutation_proof_history_cache_hits_total":   true,
		"pebble_mutation_proof_history_pebble_reads_total": true,
	}
	for _, family := range families {
		name := family.GetName()
		if want[name] {
			if got := family.GetMetric()[0].GetCounter().GetValue(); got != 1 {
				t.Fatalf("%s = %v, want 1", name, got)
			}
			delete(want, name)
		}
	}
	if len(want) > 0 {
		t.Fatalf("missing proof lookup counters: %v", want)
	}
}

func TestMigrationCollectorReportsStoreAndMigration(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	gather := func(app *App) map[string]float64 {
		t.Helper()
		reg := prometheus.NewRegistry()
		reg.MustRegister(&migrationCollector{app: app})
		families, err := reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		values := make(map[string]float64)
		for _, f := range families {
			m := f.GetMetric()[0]
			if c := m.GetCounter(); c != nil {
				values[f.GetName()] = c.GetValue()
			} else {
				values[f.GetName()] = m.GetGauge().GetValue()
			}
		}
		return values
	}
	app := &App{}
	values := gather(app)
	if _, ok := values["pebble_disk_bytes"]; ok {
		t.Fatal("store metrics reported without a store")
	}
	if _, ok := values["cache_point_bytes"]; ok {
		t.Fatal("point buffer bytes reported without a cache")
	}
	if v, ok := values["store_migration_running"]; !ok || v != 0 {
		t.Fatalf("migration gauge missing or set: %v %v", v, ok)
	}
	db, err := store.Open(t.TempDir(), store.Options{ExactBlocks: true, CompactionRate: 123456})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	app.MetricStore = db
	m := &incrementalStoreMigration{maximum: 8}
	m.metrics.Store(5)
	m.unlinked.Store(100)
	m.archived.Store(20)
	app.incrementalMigration.Store(m)
	values = gather(app)
	for name, want := range map[string]float64{"store_migration_running": 1, "store_migration_converted_total": 5, "store_migration_reclaimed_bytes_total": 120, "store_migration_workers_max": 8, "store_ooo_inventory_ready": 1, "store_ooo_sidecars": 0, "store_ooo_sidecar_points": 0, "store_ooo_sidecar_oldest_timestamp_seconds": 0,
		"store_cold_pack_active_workers": 0, "store_cold_pack_resumed_total": 0, "store_cold_pack_checkpoints_total": 0,
		"store_cold_pack_metrics_visited": 0, "store_cold_pack_persisted_metrics_visited": 0} {
		if value, ok := values[name]; !ok || value != want {
			t.Fatalf("%s = %v, want %v", name, values[name], want)
		}
	}
	for name, want := range map[string]uint64{"store_classic_reanchored_archives_total": whisperio.ClassicReanchors().ReanchoredArchives, "store_classic_alias_drops_total": whisperio.ClassicReanchors().AliasDrops} {
		if got, ok := values[name]; !ok || got != float64(want) {
			t.Fatalf("%s=%v, want %d", name, got, want)
		}
	}
	m.phase = "shared"
	values = gather(app)
	if values["store_migration_running"] != 0 || values["store_migration_converted_total"] != 5 {
		t.Fatalf("finished run: running = %v, converted = %v; want 0 and 5", values["store_migration_running"], values["store_migration_converted_total"])
	}
	m.phase = "files"
	if values["pebble_compaction_rate_bytes"] != 123456 {
		t.Fatal("compaction rate metric differs from configured budget")
	}
	if _, ok := values["pebble_disk_bytes"]; !ok {
		t.Fatal("store metrics missing with an open store")
	}
	for _, name := range []string{"store_read_capacity", "store_reads_in_progress", "store_reads_queued", "pebble_block_load_capacity", "pebble_block_loads_in_progress", "pebble_block_load_waits_total", "pebble_compaction_rate_bytes", "pebble_compaction_pacer_target_rate_bytes", "pebble_compaction_pacer_auto", "pebble_compaction_pacer_bypass", "pebble_compaction_pacer_bytes_total", "pebble_compaction_pacer_wait_seconds_total", "pebble_flush_rate_bytes", "pebble_flush_pacer_target_rate_bytes", "pebble_flush_pacer_auto", "pebble_flush_pacer_bypass", "pebble_flush_pacer_bytes_total", "pebble_flush_pacer_wait_seconds_total", "pebble_compactions_total", "pebble_fs_ops_total", "pebble_fs_bytes_total", "pebble_block_cache_bytes", "pebble_table_cache_entries", "pebble_level_compaction_write_bytes_total", "pebble_level_compaction_read_bytes_total", "pebble_level_bytes", "store_metadata_cache_prewarmed_total", "store_metadata_cache_prewarm_bytes_total", "store_metadata_cache_prewarm_read_bytes_total", "store_metadata_cache_prewarm_duration_seconds_total", "store_relayout_reclaim_bytes", "store_relayout_unreclaimed_bytes", "store_relayout_reclaims_total", "store_relayout_reclaimed_bytes_total", "store_relayout_paused", "store_relayout_pauses_total", "store_relayout_pause_reason", "store_relayout_bytes_total", "store_relayout_progress_ratio", "store_relayout_rate_bytes", "store_migration_sidecar_folds_total"} {
		if _, ok := values[name]; !ok {
			t.Fatalf("%s missing with an open store", name)
		}
	}
	if err := db.SetCompactionRate(-1); err != nil {
		t.Fatal(err)
	}
	m.active.Store(1)
	db.SetCompactionPacingConversionSource(func() (int64, uint64) { return m.active.Load(), m.metrics.Load() })
	values = gather(app)
	for name, want := range map[string]float64{"pebble_compaction_pacer_auto": 1, "pebble_compaction_pacer_bypass": 1, "pebble_compaction_rate_bytes": 0, "pebble_compaction_pacer_target_rate_bytes": 8 << 20} {
		if values[name] != want {
			t.Fatalf("%s = %v, want %v", name, values[name], want)
		}
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(&migrationCollector{app: app})
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	counts := make(map[string]float64)
	for _, family := range families {
		if family.GetName() == "pebble_compaction_pacer_bypasses_total" {
			for _, metric := range family.GetMetric() {
				counts[metric.GetLabel()[0].GetValue()] = metric.GetCounter().GetValue()
			}
		}
	}
	if counts["warmup"] != 1 || counts["conversion"] != 1 {
		t.Fatalf("bypass counters lost reason labels: %v", counts)
	}
}

func TestCollectorReportsStoredPoints(t *testing.T) {
	t.Parallel()
	now := time.Unix(1700120040, 0)
	db, err := store.Open(t.TempDir(), store.Options{ExactBlocks: true, TimeBuckets: true, Continuation: &whisperio.ContinuationCodec{}, Now: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.StopBackground()
	createExpirationMetric(t, db, "counted")
	if err := db.UpdateMany(context.Background(), "counted", []store.Point{{Timestamp: now.Unix() - 60, Value: 1}}); err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(&migrationCollector{app: &App{MetricStore: db}})
	check := func(points, metrics, timestamp float64) {
		t.Helper()
		families, err := reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]float64{"store_points_stored": points, "store_points_stored_metrics": metrics, "store_points_stored_timestamp_seconds": timestamp}
		for _, f := range families {
			if value, ok := want[f.GetName()]; ok {
				if f.GetType() != dto.MetricType_GAUGE || f.Metric[0].GetGauge().GetValue() != value {
					t.Fatalf("%s: got %v, want %v", f.GetName(), f.Metric, value)
				}
				delete(want, f.GetName())
			}
		}
		if len(want) != 0 {
			t.Fatalf("missing gauges: %v", want)
		}
	}
	check(0, 0, 0)
	if err := db.ConfigureColdPack(store.ColdPackOptions{Mode: "exact"}); err != nil {
		t.Fatal(err)
	}
	if done, err := db.ColdPackStep(context.Background()); done || err != nil {
		t.Fatalf("first step: done=%v err=%v", done, err)
	}
	check(0, 0, 0)
	if err := db.RunColdPack(context.Background()); err != nil {
		t.Fatal(err)
	}
	check(1, 1, float64(now.Unix()))
}

func TestRelayoutProgress(t *testing.T) {
	for _, c := range []struct {
		r    store.RelayoutStats
		want float64
	}{
		{store.RelayoutStats{}, 0},
		{store.RelayoutStats{Cursor: 25, Ceiling: 100}, 0.25},
		{store.RelayoutStats{Cursor: 120, Ceiling: 100}, 1},
		{store.RelayoutStats{Done: true}, 1},
	} {
		if got := relayoutProgress(c.r); got != c.want {
			t.Fatalf("relayoutProgress(%+v) = %v, want %v", c.r, got, c.want)
		}
	}
}

// Persister stage timing, the update histogram and memory gauges are exported.
func TestCollectorReportsPersisterTimingsAndMemory(t *testing.T) {
	c := cache.New()
	c.Add(points.OnePoint("timings.metric", 1, 100))
	app := &App{Cache: c, Persister: persister.NewWhisper(t.TempDir(), nil, nil, nil, nil, nil, nil)}
	stagetime.ObserveUpdate(3 * time.Millisecond)
	reg := prometheus.NewRegistry()
	reg.MustRegister(&migrationCollector{app: app})
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := make(map[string]*dto.MetricFamily)
	for _, f := range families {
		found[f.GetName()] = f
	}
	for _, name := range []string{"persister_stage_seconds_total", "persister_stage_calls_total", "persister_update_duration_seconds", "persister_update_seconds_max", "cache_points", "cache_metrics", "cache_estimated_bytes", "cache_point_bytes"} {
		if found[name] == nil {
			t.Fatalf("%s missing", name)
		}
	}
	if got := len(found["persister_stage_seconds_total"].GetMetric()); got != int(stagetime.NumStages) {
		t.Fatalf("stage series %d, want %d", got, stagetime.NumStages)
	}
	if got := found["cache_points"].GetMetric()[0].GetGauge().GetValue(); got != 1 {
		t.Fatalf("cache_points %v, want 1", got)
	}
	if got := found["cache_estimated_bytes"].GetMetric()[0].GetGauge().GetValue(); got != float64(c.EstimatedBytes()) {
		t.Fatalf("cache_estimated_bytes %v, want %d", got, c.EstimatedBytes())
	}
	if got := found["cache_point_bytes"].GetMetric()[0].GetGauge().GetValue(); got == 0 || got != float64(c.PointBytes()) {
		t.Fatalf("cache_point_bytes %v, want %d", got, c.PointBytes())
	}
	if found["persister_update_duration_seconds"].GetMetric()[0].GetHistogram().GetSampleCount() == 0 {
		t.Fatal("update histogram empty")
	}
	if _, ok := found["store_migration_working_bytes_reserved"]; ok {
		t.Fatal("migration working bytes reported without a migration")
	}
}

func TestMigrationCollectorRelayoutPauseReasons(t *testing.T) {
	t.Parallel()
	db, err := store.Open(t.TempDir(), store.Options{ExactBlocks: true, TimeBuckets: true, Continuation: &whisperio.ContinuationCodec{}, RelayoutMinFreeBytes: ^uint64(0), RelayoutWorkers: 4, CacheSize: 1 << 20, MemTableSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	createExpirationMetric(t, db, "pause.metrics")
	ctx, cancel := context.WithCancel(context.Background())
	finished := make(chan error, 1)
	go func() { finished <- db.RelayoutContinuation(ctx, 0) }()
	defer func() { cancel(); <-finished }()
	for deadline := time.Now().Add(5 * time.Second); !db.RelayoutStats().Paused; {
		if time.Now().After(deadline) {
			t.Fatal("relayout did not pause")
		}
		time.Sleep(time.Millisecond)
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(&migrationCollector{app: &App{MetricStore: db}})
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, f := range families {
		switch f.GetName() {
		case "store_relayout_paused":
			found++
			if f.Metric[0].GetGauge().GetValue() != 1 {
				t.Fatal("paused gauge is not set")
			}
		case "store_relayout_pauses_total", "store_relayout_pause_reason":
			found++
			if len(f.Metric) != 3 {
				t.Fatal("missing reason series")
			}
			for _, m := range f.Metric {
				if len(m.Label) != 1 || m.Label[0].GetName() != "reason" {
					t.Fatal("missing reason label")
				}
				want := 0.0
				if m.Label[0].GetValue() == "low_free_space" {
					want = 1
				}
				got := m.GetGauge().GetValue()
				if f.GetName() == "store_relayout_pauses_total" {
					got = m.GetCounter().GetValue()
				}
				if got != want {
					t.Fatalf("%s{%s}=%v, want %v", f.GetName(), m.Label[0].GetValue(), got, want)
				}
			}
		}
	}
	if found != 3 {
		t.Fatalf("pause metric families=%d", found)
	}
}

type canceledTransferMetricStore struct{ *store.Store }

func (s canceledTransferMetricStore) UpdateBatch(ctx context.Context, u []store.MetricUpdate, m *store.ContinuationMaintenance) error {
	ctx, cancel := context.WithCancel(ctx)
	cancel()
	return s.Store.UpdateBatch(ctx, u, m)
}
func TestMigrationCollectorExportsTransferRequeues(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	now := time.Unix(100000, 0)
	db := expirationTestDB(t, &now)
	name := "requeued"
	createExpirationMetric(t, db, name)
	core := cache.New()
	core.Add(points.OnePoint(name, 1, 99999))
	p := persister.NewWhisper(t.TempDir(), nil, nil, nil, core.PopNotConfirmed, core.Confirm, core.Pop)
	p.SetRequeue(core.Requeue)
	p.SetMetricStore(canceledTransferMetricStore{db})
	if err := p.FlushForTransfer(context.Background(), []string{name}); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	reg := prometheus.NewRegistry()
	reg.MustRegister(&migrationCollector{app: &App{Persister: p, MetricStore: db}})
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, family := range families {
		if family.GetName() == "persister_pebble_write_failures_total" && family.Metric[0].GetCounter().GetValue() != 0 {
			t.Fatal("cancellation counted as storage failure")
		}
		if family.GetName() != "persister_transfer_flush_requeued_total" {
			continue
		}
		found = true
		if len(family.Metric) != 4 {
			t.Fatal("reason contract", family)
		}
		for _, metric := range family.Metric {
			want := float64(0)
			if metric.GetLabel()[0].GetValue() == "canceled" {
				want = 1
			}
			if metric.GetCounter().GetValue() != want {
				t.Fatal(metric)
			}
		}
	}
	if !found {
		t.Fatal("requeue telemetry missing")
	}
}

func TestCollectorReportsCumulativeAdmissionRejections(t *testing.T) {
	c := cache.New()
	c.SetThrottle(func(*points.Points, bool) bool { return true })
	c.Add(&points.Points{Metric: "rejected", Data: make([]points.Point, 7)})
	reg := prometheus.NewRegistry()
	reg.MustRegister(&migrationCollector{app: &App{Cache: c}})
	for range 2 {
		c.Stat(func(string, float64) {})
		families, err := reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		want := map[string]float64{
			"cache_throttled_points_total":            7,
			"cache_received_points_total":             7,
			"cache_recovered_points_total":            0,
			"cache_xlog_diverted_points_total":        0,
			"cache_overflow_dropped_points_total":     0,
			"cache_invalid_tag_rejected_points_total": 0,
			"cache_xlog_write_failed_points_total":    0,
		}
		for _, f := range families {
			if value, ok := want[f.GetName()]; ok {
				if f.GetType() != dto.MetricType_COUNTER || f.GetMetric()[0].GetCounter().GetValue() != value {
					t.Fatalf("%s: %v, want counter %v", f.GetName(), f, value)
				}
				delete(want, f.GetName())
			}
		}
		if len(want) != 0 {
			t.Fatalf("missing metrics %v", want)
		}
	}
}

func TestCollectorBalancesNameRefusalsAcrossIntakePaths(t *testing.T) {
	c := cache.New()
	name := []byte(strings.Repeat("x", points.MaxMetricNameBytes+1))
	c.Add(points.OnePoint(string(name), 1, 10).Add(2, 10))
	c.AddPoint(name, 3, 10)
	c.AddPoints(name, []points.Point{{Value: 4, Timestamp: 10}, {Value: 5, Timestamp: 10}})
	var ref cache.PointRef
	c.AddPointRef(&ref, name, 6, 10)
	var slot any
	c.AddStreamPoint(name, 7, 10, &slot)
	c.AddPointBatch([][]byte{name}, []points.Point{{Value: 8, Timestamp: 10}})
	c.AddRecovered(points.OnePoint(string(name), 9, 10))
	// Repeated timestamps with a valid name remain separate unfinished input.
	c.Add(points.OnePoint("accepted", 1, 10).Add(2, 10))
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(&migrationCollector{app: &App{Cache: c}})
	for range 2 {
		c.Stat(func(string, float64) {})
		families, err := reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		counts := map[string]float64{}
		for _, f := range families {
			switch f.GetName() {
			case "cache_name_too_long_rejected_points_total":
				t.Fatal("duplicate intake name-refusal counter is registered")
			case "receiver_name_too_long_rejected_points_total", "cache_received_points_total", "cache_recovered_points_total":
				if f.GetType() != dto.MetricType_COUNTER {
					t.Fatalf("%s is not a counter", f.GetName())
				}
				counts[f.GetName()] = f.GetMetric()[0].GetCounter().GetValue()
			}
		}
		if counts["receiver_name_too_long_rejected_points_total"] != 9 || counts["cache_received_points_total"] != 10 || counts["cache_recovered_points_total"] != 1 {
			t.Fatalf("incorrect intake accounting: %v", counts)
		}
		if counts["cache_received_points_total"]+counts["cache_recovered_points_total"] != counts["receiver_name_too_long_rejected_points_total"]+float64(c.Size()) {
			t.Fatalf("unbalanced intake: %v, queued %d", counts, c.Size())
		}
	}
}

func TestPendingCheckpointMetrics(t *testing.T) {
	app := &App{Cache: cache.New()}
	app.pendingRecoveryFailures.Store(3)
	registry := prometheus.NewRegistry()
	registry.MustRegister(&migrationCollector{app: app})
	families, err := registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]float64{
		"cache_pending_checkpoint_unclaimed_metrics":    0,
		"cache_pending_checkpoint_confirmations":        0,
		"cache_pending_checkpoint_urgent_confirmations": 0,
		"pending_checkpoint_failures_total":             3,
	}
	for _, family := range families {
		expected, ok := want[family.GetName()]
		if !ok {
			continue
		}
		metric := family.Metric[0]
		actual := metric.GetGauge().GetValue()
		if family.GetType() == dto.MetricType_COUNTER {
			actual = metric.GetCounter().GetValue()
		}
		if actual != expected {
			t.Fatalf("%s=%v, want %v", family.GetName(), actual, expected)
		}
		delete(want, family.GetName())
	}
	if len(want) != 0 {
		t.Fatalf("missing checkpoint metrics: %v", want)
	}
}

func TestSharedBatchFallbackMetricReasons(t *testing.T) {
	want := map[string]uint64{"import_pending": 1, "absent": 2, "format": 3, "reanchor_deferred": 4}
	snapshot := &migrationSnapshot{batchFallbacks: want}
	found := make(map[string]bool)
	for _, spec := range migrationMetricSpecs {
		if !strings.Contains(spec.desc.String(), `fqName: "persister_shared_batch_fallbacks_total"`) {
			continue
		}
		metric := prometheus.MustNewConstMetric(spec.desc, spec.kind, spec.value(snapshot))
		out := &dto.Metric{}
		if err := metric.Write(out); err != nil {
			t.Fatal(err)
		}
		if len(out.Label) != 1 || out.Label[0].GetName() != "reason" {
			t.Fatal(out)
		}
		reason := out.Label[0].GetValue()
		if out.GetCounter().GetValue() != float64(want[reason]) || want[reason] == 0 {
			t.Fatal(out)
		}
		found[reason] = true
	}
	if len(found) != len(want) {
		t.Fatal(found)
	}
}

func TestMigrationCollectorKeepsStoreMetricsWhileStateBusy(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	db, err := store.Open(t.TempDir(), store.Options{ExactBlocks: true, CacheSize: 1 << 20, MemTableSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	p := persister.NewWhisper(t.TempDir(), nil, nil, nil, nil, nil, nil)
	p.SetMetricStore(db)
	app := &App{MetricStore: db, Persister: p}
	m := &incrementalStoreMigration{maximum: 8, phase: "files"}
	m.metrics.Store(17)
	app.incrementalMigration.Store(m)
	reg := prometheus.NewRegistry()
	reg.MustRegister(&migrationCollector{app: app})
	m.mu.Lock()
	families, err := reg.Gather()
	m.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for _, f := range families {
		found[f.GetName()] = true
		if f.GetName() == "persister_pebble_write_failures_total" && f.Metric[0].GetCounter().GetValue() != 0 {
			t.Fatal("fabricated backend failure")
		}
		if f.GetName() == "store_migration_converted_total" && f.Metric[0].GetCounter().GetValue() != 17 {
			t.Fatal("lost atomic migration progress")
		}
	}
	for _, name := range []string{"pebble_disk_bytes", "store_migration_converted_total", "persister_pebble_write_failures_total"} {
		if !found[name] {
			t.Errorf("%s missing while migration state is busy", name)
		}
	}
	for _, name := range []string{"store_migration_running", "store_migration_failed"} {
		if found[name] {
			t.Errorf("%s fabricated while migration state is busy", name)
		}
	}
}

func TestMigrationCollectorKeepsBackendCountersWithoutStoreSnapshot(t *testing.T) {
	// A store whose first telemetry sample is unavailable follows the same
	// collector exit as a busy control lock. Its independent write counters
	// must still be readable; absence must never look like a healthy zero.
	app := &App{MetricStore: &store.Store{}, Persister: persister.NewWhisper(t.TempDir(), nil, nil, nil, nil, nil, nil)}
	reg := prometheus.NewRegistry()
	reg.MustRegister(&migrationCollector{app: app})
	families, err := reg.Gather()
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, f := range families {
		if f.GetName() == "persister_pebble_write_failures_total" {
			found = true
			if f.Metric[0].GetCounter().GetValue() != 0 {
				t.Fatal("fabricated failures")
			}
		}
	}
	if !found {
		t.Fatal("backend failures unavailable with optional store snapshot")
	}
}
