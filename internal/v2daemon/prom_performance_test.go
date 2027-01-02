package v2daemon

import (
	"encoding/json"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/points"
)

// spec: Checking 8 duplicate late samples in one writable Prometheus series takes 0 warmed heap allocations.
func TestPerfWritableLateBatchProbe(t *testing.T) {
	const tenant = "example"
	name := string(prom.AppendValidatedName(nil, tenant, "metric", nil))
	var input []points.Point
	for index := range 8 {
		input = append(input, points.Point{Timestamp: int64(index + 1), Value: 2})
	}
	p := &PrometheusStore{reader: prompart.NewFloatReader(prompart.ReaderOptions{})}
	t.Cleanup(func() { require(t, p.reader.Close()) })
	head, _, err := p.preparePrometheusHead(map[string][]prom.WriteSeries{tenant: {{Name: name, Data: input}}})
	require(t, err)
	p.reader.AppendFloatHead(head)
	admission := &promHeadAdmission{tenant: tenant, minimum: 9, lateProbe: new(promLateProbe)}
	probe := func() {
		hits := p.probePrometheusLate(admission, prom.WriteSeries{Name: name}, input, 9, true, 8, true)
		for _, point := range input {
			keep, err := p.keepPrometheusProbedSample(admission, name, point, hits)
			if keep || err != nil {
				t.Fatalf("duplicate sample at %d: keep %t, error %v", point.Timestamp, keep, err)
			}
		}
	}
	if allocs := testing.AllocsPerRun(30, probe); allocs != 0 {
		t.Fatalf("warmed batch took %.0f allocations, want 0", allocs)
	}
}

func remainingPerfObjects(objects map[string]journalObject, keys map[string]string) int {
	var remaining int
	for key := range keys {
		if _, present := objects[key]; present {
			remaining++
		}
	}
	return remaining
}

// spec: Prometheus intake reclaim leaves 0 marked retired proof objects after grace.
func TestPerfRetiredIntakeProofObjects(t *testing.T) {
	objects, cfg, _ := reclaimTestConfig(t, 2, true)
	retired := reclaimTestProofs(objects.snapshot(), 2)
	if len(retired) == 0 {
		t.Fatal("no retired proofs in fixture")
	}
	store := openJournalTestStore(t, cfg)
	require(t, store.publishFullCheckpoint(t.Context(), 2))
	require(t, store.sweepRemoteProofs(t.Context()))
	require(t, store.sweepRemoteProofs(t.Context()))
	objects.advanceRetentionTime(reclaimTestGrace)
	require(t, store.sweepRemoteProofs(t.Context()))
	for _, key := range retired {
		if _, present := objects.snapshot()[key]; present {
			t.Errorf("retired proof object %q still present", key)
		}
	}
}

func perfCatalogOwner(t *testing.T, stamps ...int64) (*journalObjectTestServer, *PrometheusStore) {
	t.Helper()
	objects, cfg := checkpointStoreTest(t, true)
	useCatalogJournalTestServer(t, objects, &cfg)
	objects.mu.Lock()
	objects.serverTime = time.Unix(1_800_000_000, 0)
	objects.mu.Unlock()
	for _, stamp := range stamps {
		store := openJournalTestStore(t, cfg)
		require(t, appendJournalTestPoint(t, store, stamp, math.Float64bits(5)))
		require(t, store.Close())
		objects.advanceRetentionTime(2 * time.Second)
	}
	cfg.RemoteRetention = prompart.S3RetentionObserve
	cfg.BlockS3.CatalogPrefix = managedTestCatalog
	cfg.reclaim = &promRemoteReclaim{manual: true, seals: true, budget: prompart.IntakeStockBudget{
		Bytes: 16 << 30, Keys: 1000, PublicationBytes: 1 << 30, PublicationKeys: 120,
		ReclamationBytes: 1 << 30, ReclamationKeys: 120,
	}}
	store := openJournalTestStore(t, cfg)
	require(t, store.publishCompletedCatalog(t.Context()))
	require(t, store.publishFullCheckpoint(t.Context(), uint64(len(stamps))))
	return objects, store
}

// spec: Retained Prometheus catalog expiry removes the 1 generation below the retention bound and keeps the 1 newer generation.
func TestPerfRetainedCatalogGenerations(t *testing.T) {
	objects, store := perfCatalogOwner(t, 10, 40)
	ctx := t.Context()
	require(t, store.retireCatalogSeals(ctx))
	publisher := store.blockPublication.publisher
	expiry, err := publisher.EnableCatalogExpiry(ctx, managedTestCatalog, store.journalLease)
	require(t, err)
	window := objects.retentionTime().Sub(time.UnixMilli(20))
	plan, err := publisher.PlanCatalogExpiry(ctx, managedTestCatalog, store.journalLease, window)
	require(t, err)
	if len(plan.Generations) != 1 || plan.Generations[0].Last != 1 {
		t.Fatalf("unexpected expiry candidates %+v", plan.Generations)
	}
	require(t, publisher.CommitCatalogExpiry(ctx, expiry, plan))
	var pointer struct{ Root string }
	snapshot := objects.snapshot()
	require(t, json.Unmarshal(snapshot[managedTestCurrent].data, &pointer))
	var root struct {
		Owners []struct{ Generations []struct{ Last uint64 } }
	}
	require(t, json.Unmarshal(snapshot[managedTestPrefix+"root/"+pointer.Root].data, &root))
	if len(root.Owners) != 1 || len(root.Owners[0].Generations) != 1 || root.Owners[0].Generations[0].Last != 2 {
		t.Fatalf("unexpected retained catalog generations %+v", root.Owners)
	}
}

// spec: Prometheus catalog coverage retires all 5 payload objects of a covered seal after grace.
func TestPerfCoveredSealPayloadObjects(t *testing.T) {
	objects, store := perfCatalogOwner(t, 10)
	keys := retirementSourceKeys(objects.snapshot(), fmt.Sprintf("%x", store.id), 1)
	for key, kind := range keys {
		if kind == "slot" {
			delete(keys, key)
		}
	}
	if len(keys) != 5 {
		t.Fatalf("seal has %d payload objects, want 5: %v", len(keys), keys)
	}
	require(t, store.retireCatalogSeals(t.Context()))
	for attempt := 0; attempt < 5; attempt++ {
		require(t, store.sweepRemoteProofs(t.Context()))
		objects.advanceRetentionTime(reclaimTestGrace)
	}
	if remaining := remainingPerfObjects(objects.snapshot(), keys); remaining != 0 {
		t.Fatalf("covered seal retained %d of 5 payload objects", remaining)
	}
}
