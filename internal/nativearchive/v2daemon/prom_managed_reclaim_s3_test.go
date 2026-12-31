package v2daemon

import (
	"bytes"
	"encoding/hex"
	"errors"
	"maps"
	"math"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
)

const (
	managedTestCatalog = "compact"
	managedTestPrefix  = "prom-query-catalog-v1/" + managedTestCatalog + "/"
	managedTestCurrent = managedTestPrefix + "current"
)

func managedReclaimFixture(t *testing.T) (*journalObjectTestServer, PrometheusConfig, *PrometheusStore, journalObject) {
	t.Helper()
	objects, cfg := checkpointStoreTest(t)
	useCatalogJournalTestServer(t, objects, &cfg)
	objects.mu.Lock()
	objects.serverTime = time.Unix(1_800_000_000, 0).UTC()
	objects.mu.Unlock()

	for i, bits := range []uint64{0x8000000000000000, 0x7ff0000000000002} {
		p := openJournalTestStore(t, cfg)
		require(t, appendJournalTestPoint(t, p, int64(i+1), bits))
		require(t, p.Close())
		objects.advanceRetentionTime(2 * time.Second)
	}

	cfg.RemoteRetention = prompart.S3RetentionObserve
	cfg.BlockS3.CatalogPrefix = managedTestCatalog
	cfg.reclaim = &promRemoteReclaim{manual: true, budget: prompart.IntakeStockBudget{
		Bytes: 16 << 30, Keys: 1000, PublicationBytes: 1 << 30, PublicationKeys: 40,
		ReclamationBytes: 1 << 30, ReclamationKeys: 40,
	}}
	p := openJournalTestStore(t, cfg)
	publisher := p.blockPublication.publisher
	if through, err := publisher.PublishCatalogSeals(t.Context(), managedTestCatalog, p.id, 1, p.journalLease); err != nil || through != 1 {
		t.Fatalf("publish first catalog through %d: %v", through, err)
	}
	stale := objects.snapshot()[managedTestCurrent]
	require(t, p.publishCompletedCatalog(t.Context()))
	return objects, cfg, p, stale
}

func (s *journalObjectTestServer) replaceCatalogTestObject(key string, object journalObject) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if object.data == nil {
		delete(s.objects, key)
	} else {
		s.objects[key] = object
	}
}

func (s *journalObjectTestServer) catalogTestDeleteCalls() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deleteCalls
}

func TestPrometheusS3ManagedReclaimRefusesInvalidCatalog(t *testing.T) {
	t.Parallel()
	objects, _, p, stale := managedReclaimFixture(t)
	verified := objects.snapshot()[managedTestCurrent]
	before := p.journalLease.CheckpointFrontier()
	setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
		persist()
		if strings.Contains(r.URL.Path, "/prom-intake-checkpoint-base-v1/") {
			objects.replaceCatalogTestObject(managedTestCurrent, stale)
		}
	})
	if err := p.publishFullCheckpoint(t.Context(), 2); !errors.Is(err, prompart.ErrS3Incomplete) {
		t.Fatalf("owner CAS after catalog swap: %v", err)
	}
	if got := p.journalLease.CheckpointFrontier(); got != before ||
		bytes.Contains(objects.snapshot()["prom-journal-v1/stream/owner"].data, []byte(" checkpoint-v4 ")) {
		t.Fatalf("uncovered rebase changed owner frontier: %+v", got)
	}
	setCheckpointTestHook(objects, nil)
	objects.replaceCatalogTestObject(managedTestCurrent, verified)
	require(t, p.publishFullCheckpoint(t.Context(), 2))
	frontier := p.journalLease.CheckpointFrontier()
	if frontier.Base.Through != 2 || frontier.Base.Catalog.Through != 2 ||
		!bytes.Contains(objects.snapshot()["prom-journal-v1/stream/owner"].data, []byte(" checkpoint-v4 ")) {
		t.Fatalf("catalog binding missing from the owner: %+v", frontier)
	}
	require(t, p.sweepRemoteProofs(t.Context()))
	objects.advanceRetentionTime(reclaimTestGrace)

	closureKey := ""
	for key := range objects.snapshot() {
		if managedTestObjectKind(key) == "data" {
			closureKey = key
			break
		}
	}
	if closureKey == "" {
		t.Fatal("fixture has no copied data object")
	}
	cases := []struct {
		name, key string
		broken    journalObject
	}{
		{"missing", managedTestCurrent, journalObject{}},
		{"corrupt", managedTestCurrent, journalObject{data: []byte("{"), etag: verified.etag}},
		{"behind-floor", managedTestCurrent, stale},
		{"missing-closure", closureKey, journalObject{}},
		{"missing-registry", managedTestPrefix + "retention", journalObject{}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			old := objects.snapshot()[tc.key]
			objects.replaceCatalogTestObject(tc.key, tc.broken)
			defer objects.replaceCatalogTestObject(tc.key, old)
			if err := p.sweepRemoteProofs(t.Context()); err == nil {
				t.Fatal("invalid catalog was accepted")
			}
			if got := objects.catalogTestDeleteCalls(); got != 0 {
				t.Fatalf("invalid catalog sent %d DELETE requests", got)
			}
		})
	}
}

func managedReclaimWire(t *testing.T, r *prompart.Reader) []byte {
	t.Helper()
	rows, err := r.Select(t.Context(), prom.SelectRequest{Tenant: "one", Start: 1, End: 2})
	require(t, err)
	if len(rows) != 1 || len(rows[0].Samples) != 2 ||
		math.Float64bits(rows[0].Samples[0].Value) != 0x8000000000000000 ||
		math.Float64bits(rows[0].Samples[1].Value) != 0x7ff0000000000002 {
		t.Fatalf("expected signed zero and stale marker: %+v", rows)
	}
	var wire bytes.Buffer
	require(t, prom.WriteSelectResponse(t.Context(), &wire, rows))
	return wire.Bytes()
}

func TestPrometheusS3ManagedReclaimColdRestore(t *testing.T) {
	t.Parallel()
	objects, cfg, p, _ := managedReclaimFixture(t)
	before := managedReclaimWire(t, p.Reader())
	keys := reclaimTestProofs(objects.snapshot(), 2)
	require(t, p.publishFullCheckpoint(t.Context(), 2))
	require(t, p.sweepRemoteProofs(t.Context()))

	// A live destination copy and rollback inventory can each hold the same
	// exact proof. Clearing one kind does not remove another kind's hold.
	key := reclaimTestJournal(1)
	publisher := p.blockPublication.publisher
	holds := []prompart.CatalogHoldKind{prompart.CatalogHoldRollback, prompart.CatalogHoldStatic, prompart.CatalogHoldPendingCopy}
	for _, kind := range holds {
		require(t, publisher.SetCatalogRetentionHold(t.Context(), managedTestCatalog, string(kind), kind, []string{key}))
	}
	objects.advanceRetentionTime(reclaimTestGrace)
	for _, kind := range holds {
		require(t, p.sweepRemoteProofs(t.Context()))
		if got := objects.catalogTestDeleteCalls(); got != 0 {
			t.Fatalf("%s hold permitted %d DELETE requests", kind, got)
		}
		require(t, publisher.SetCatalogRetentionHold(t.Context(), managedTestCatalog, string(kind), kind, nil))
	}
	require(t, p.sweepRemoteProofs(t.Context())) // Write a fresh plan.
	require(t, p.sweepRemoteProofs(t.Context())) // Activate the plan and start its own grace.
	objects.advanceRetentionTime(reclaimTestGrace)
	require(t, p.sweepRemoteProofs(t.Context()))
	if got := objects.proofDeleteKeys(); !slices.Equal(got, keys) {
		t.Fatalf("deleted %v, want exactly %v", got, keys)
	}
	require(t, p.Close())
	objects.advanceRetentionTime(2 * time.Second) // Let the closed owner settle before claiming.

	objects.mu.Lock()
	objects.gets = nil
	objects.mu.Unlock()
	cfg.Path = t.TempDir()
	cold := openJournalTestStore(t, cfg)
	if got := managedReclaimWire(t, cold.Reader()); !bytes.Equal(got, before) {
		t.Fatal("cold restore changed labels, timestamps or value bits")
	}
	objects.mu.Lock()
	gets := slices.Clone(objects.gets)
	objects.mu.Unlock()
	for _, fetched := range gets {
		if fullTestPriorKey(fetched, 2) {
			t.Fatalf("cold restore read retired proof %q", fetched)
		}
	}

	// The cold reader verifies the compact inventory. Remove the old seal
	// slots in the emulator to exercise the already-retired discovery case.
	read := cfg.BlockS3.Read
	read.CatalogPrefix = managedTestCatalog
	reader, err := prompart.OpenS3Reader(t.Context(), read, prompart.ReaderOptions{})
	require(t, err)
	if got := managedReclaimWire(t, reader); !bytes.Equal(got, before) {
		t.Fatal("managed reader returned a different result")
	}
	require(t, reader.Close())
	require(t, cold.Close())
	snapshot := objects.snapshot()
	defer func() {
		objects.mu.Lock()
		defer objects.mu.Unlock()
		maps.Copy(objects.objects, snapshot)
	}()
	for key := range snapshot {
		if strings.HasPrefix(key, "prom-pub-v1/committed-seals/blocks/") && !strings.HasSuffix(key, "/managed-coverage") {
			objects.replaceCatalogTestObject(key, journalObject{})
		}
	}
	objects.replaceCatalogTestObject(managedTestCurrent, journalObject{})
	for _, prefix := range []string{managedTestCatalog, ""} {
		read.CatalogPrefix = prefix
		if restarted, err := prompart.OpenS3Reader(t.Context(), read, prompart.ReaderOptions{}); !errors.Is(err, prompart.ErrS3CatalogCoverage) {
			if restarted != nil {
				_ = restarted.Close()
			}
			t.Fatalf("cold reader with catalog prefix %q accepted incomplete coverage: %v", prefix, err)
		}
	}
}

func managedTestObjectKind(key string) string {
	if strings.HasPrefix(key, managedTestPrefix) {
		return strings.TrimPrefix(key, managedTestPrefix)
	}
	parts := strings.Split(key, "/")
	if len(parts) != 4 || parts[0] != "prom-pub-v1" {
		return ""
	}
	shard, err := hex.DecodeString(parts[1])
	if err != nil || !strings.HasPrefix(string(shard), managedTestPrefix+"generation/") {
		return ""
	}
	return parts[2]
}

func TestPrometheusS3ManagedReclaimVerifiesDestination(t *testing.T) {
	t.Parallel()
	objects, cfg, p, _ := managedReclaimFixture(t)
	require(t, p.publishFullCheckpoint(t.Context(), 2))
	require(t, p.sweepRemoteProofs(t.Context()))
	require(t, p.Close())
	objects.advanceRetentionTime(reclaimTestGrace)

	destination := &journalObjectTestServer{objects: make(map[string]journalObject)}
	dstConfig := cfg
	dstUpload, dstJournal := *cfg.BlockS3, *cfg.JournalS3
	dstConfig.BlockS3, dstConfig.JournalS3 = &dstUpload, &dstJournal
	useCatalogJournalTestServer(t, destination, &dstConfig)
	var missingKey string
	var missing journalObject
	destination.mu.Lock()
	for key, object := range objects.snapshot() {
		kind := managedTestObjectKind(key)
		if kind == "" || kind == "retention" {
			continue
		}
		if missingKey == "" && kind == "data" {
			missingKey, missing = key, object
		} else {
			destination.objects[key] = object
		}
	}
	destination.mu.Unlock()
	if missingKey == "" {
		t.Fatal("fixture has no copied data object")
	}
	read := dstConfig.BlockS3.Read
	read.CatalogPrefix, read.BlockUploadsPrefix = managedTestCatalog, ""
	cfg.reclaim.destination = &read
	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	if err := p.sweepRemoteProofs(t.Context()); !errors.Is(err, prompart.ErrS3Incomplete) {
		t.Fatalf("destination advertised a partial copy: %v", err)
	}
	if got := objects.catalogTestDeleteCalls(); got != 0 {
		t.Fatalf("partial copy allowed %d primary DELETE requests", got)
	}
	destination.replaceCatalogTestObject(missingKey, missing)
	require(t, p.sweepRemoteProofs(t.Context()))
	if got := objects.proofDeleteKeys(); len(got) == 0 {
		t.Fatal("complete destination did not allow the already marked proof to retire")
	}
	if got := destination.catalogTestDeleteCalls(); got != 0 {
		t.Fatalf("destination received %d DELETE requests", got)
	}
}

func TestPrometheusS3ManagedReclaimAdoptsLegacyBase(t *testing.T) {
	t.Parallel()
	objects, cfg, p, _ := managedReclaimFixture(t)
	require(t, p.Close())
	objects.advanceRetentionTime(2 * time.Second)

	legacyCfg := cfg
	legacyUpload := *cfg.BlockS3
	legacyUpload.CatalogPrefix = ""
	legacyCfg.BlockS3, legacyCfg.reclaim = &legacyUpload, nil
	legacy := openJournalTestStore(t, legacyCfg)
	require(t, legacy.publishFullCheckpoint(t.Context(), 2))
	if base := legacy.journalLease.CheckpointFrontier().Base; base.Through != 2 || base.Catalog != (prompart.IntakeCatalogAnchor{}) {
		t.Fatalf("expected a legacy full base, got %+v", base)
	}
	require(t, legacy.Close())
	objects.advanceRetentionTime(2 * time.Second)

	owner := openJournalTestStore(t, cfg)
	if err := owner.sweepRemoteProofs(t.Context()); !errors.Is(err, prompart.ErrS3CatalogCoverage) {
		t.Fatalf("managed sweep against an unbound base: %v", err)
	}
	if got := objects.catalogTestDeleteCalls(); got != 0 {
		t.Fatalf("unbound base authorized %d DELETE requests", got)
	}
	require(t, appendJournalTestPoint(t, owner, 3, math.Float64bits(3)))
	require(t, owner.Close())
	objects.advanceRetentionTime(2 * time.Second)

	owner = openJournalTestStore(t, cfg)
	require(t, owner.publishFullCheckpoint(t.Context(), 3))
	if base := owner.journalLease.CheckpointFrontier().Base; base.Through != 3 || base.Catalog.Through != 3 {
		t.Fatalf("legacy base was not adopted into the catalog: %+v", base)
	}
}
