package v2daemon

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/carbonserver"
	"github.com/go-graphite/go-carbon/internal/prompart"
	wire "github.com/go-graphite/go-carbon/prom"
)

type sealRetirementReply struct {
	status int
	body   string
}

func retirementReplies(t *testing.T, r *prompart.Reader) []sealRetirementReply {
	t.Helper()
	listener := carbonserver.NewCarbonserverListener(nil)
	listener.SetPromParts(r)
	require(t, listener.Listen("127.0.0.1:0"))
	t.Cleanup(func() { _ = listener.Stop() })
	handler := listener.InProcessHandler()
	var out []sealRetirementReply
	for i, req := range []wire.SelectRequest{
		{Tenant: "one", Start: 10, End: 50},
		{Tenant: "one", Start: 20, End: 20, LabelsOnly: true},
		{Tenant: "absent", Start: 10, End: 50},
		{Tenant: "one", Start: 50, End: 10},
	} {
		in := httptest.NewRequestWithContext(t.Context(), http.MethodPost, wire.SelectPath, bytes.NewReader(wire.EncodeSelectRequest(req)))
		in.Header.Set("X-Scope-OrgID", req.Tenant)
		got := httptest.NewRecorder()
		handler.ServeHTTP(got, in)
		if expected := []int{200, 200, 200, 400}[i]; got.Code != expected || got.Body.Len() == 0 {
			t.Fatalf("select %d: status %d, body %q, want %d", i, got.Code, got.Body, expected)
		}
		out = append(out, sealRetirementReply{got.Code, got.Body.String()})
	}
	return out
}

func retirementSourceKeys(objects map[string]journalObject, owner string, through uint64) map[string]string {
	keys := make(map[string]string)
	for i := uint64(1); i <= through; i++ {
		slot := fmt.Sprintf("prom-pub-v1/committed-seals/blocks/%s/%020d", owner, i)
		if _, ok := objects[slot]; ok {
			keys[slot] = "slot"
		}
		prefix := "prom-pub-v1/" + hex.EncodeToString([]byte(slot)) + "/"
		for key := range objects {
			if suffix, ok := strings.CutPrefix(key, prefix); ok {
				kind, _, _ := strings.Cut(suffix, "/")
				keys[key] = kind
			}
		}
	}
	return keys
}

func crashRetirementOwner(t *testing.T, objects *journalObjectTestServer, p *PrometheusStore) {
	t.Helper()
	// Tear down the fixture's goroutines while retaining the last durable
	// active record, as if the process never got to release its claim.
	const key = "prom-journal-v1/stream/owner"
	active := objects.snapshot()[key]
	if !bytes.HasPrefix(active.data, []byte("active ")) {
		t.Fatal("crash cut lacks an active owner")
	}
	require(t, p.Close())
	objects.replaceCatalogTestObject(key, active)
	objects.advanceRetentionTime(31 * time.Second)
}

func TestPrometheusS3SealRetirementEndToEnd(t *testing.T) {
	t.Parallel()
	objects, cfg := checkpointStoreTest(t)
	useCatalogJournalTestServer(t, objects, &cfg)
	objects.mu.Lock()
	objects.serverTime = time.Unix(1_800_000_000, 0)
	objects.mu.Unlock()
	cfg.OutOfOrderWindow = time.Minute
	for _, samples := range [][]struct {
		stamp int64
		bits  uint64
	}{
		{{10, 0x8000000000000000}, {40, 0x7ff0000000000002}},
		{{20, 0x7ff800000000003a}, {50, math.Float64bits(5)}},
	} {
		p := openJournalTestStore(t, cfg)
		for _, sample := range samples {
			require(t, appendJournalTestPoint(t, p, sample.stamp, sample.bits))
		}
		require(t, p.Close())
		objects.advanceRetentionTime(2 * time.Second)
	}

	srcRead := cfg.BlockS3.Read
	srcRead.CatalogPrefix, srcRead.RefreshInterval = managedTestCatalog, time.Hour
	// The catalog-aware fallback pins these actual loose slots before a
	// catalog exists. It keeps its lease throughout the transition.
	old, err := prompart.OpenS3Reader(t.Context(), srcRead, prompart.ReaderOptions{})
	require(t, err)
	t.Cleanup(func() { _ = old.Close() })
	before := retirementReplies(t, old)
	rows, err := old.Select(t.Context(), wire.SelectRequest{Tenant: "one", Start: 10, End: 50})
	require(t, err)
	if len(rows) != 1 || len(rows[0].Samples) != 4 {
		t.Fatalf("expected four physical samples in the oracle: %+v", rows)
	}
	for i, bits := range []uint64{0x8000000000000000, 0x7ff800000000003a, 0x7ff0000000000002, math.Float64bits(5)} {
		if got := math.Float64bits(rows[0].Samples[i].Value); got != bits {
			t.Fatalf("oracle sample %d = %x, want %x", i, got, bits)
		}
	}

	destination := &journalObjectTestServer{objects: make(map[string]journalObject)}
	dstCfg := cfg
	dstUpload, dstJournal := *cfg.BlockS3, *cfg.JournalS3
	dstCfg.BlockS3, dstCfg.JournalS3 = &dstUpload, &dstJournal
	useCatalogJournalTestServer(t, destination, &dstCfg)
	dstRead := dstCfg.BlockS3.Read
	dstRead.CatalogPrefix, dstRead.BlockUploadsPrefix = managedTestCatalog, ""
	cfg.RemoteRetention = prompart.S3RetentionObserve
	cfg.BlockS3.CatalogPrefix = managedTestCatalog
	cfg.reclaim = &promRemoteReclaim{manual: true, seals: true, destination: &dstRead, budget: prompart.IntakeStockBudget{
		Bytes: 16 << 30, Keys: 1000, PublicationBytes: 1 << 30, PublicationKeys: 120,
		ReclamationBytes: 1 << 30, ReclamationKeys: 120,
	}}
	// Publish one generation without a retirement inventory to verify that
	// the transition can backfill a verified catalog from an older writer.
	legacyCfg := cfg
	legacyReclaim := *cfg.reclaim
	legacyReclaim.seals = false
	legacyCfg.reclaim = &legacyReclaim
	legacyPublisher := openJournalTestStore(t, legacyCfg)
	through, err := legacyPublisher.blockPublication.publisher.PublishCatalogSeals(t.Context(),
		managedTestCatalog, legacyPublisher.id, 2, legacyPublisher.journalLease)
	require(t, err)
	if through != 2 {
		t.Fatalf("legacy catalog boundary = %d, want 2", through)
	}
	legacyPublisher.blockPublication.catalog.through = 4
	require(t, legacyPublisher.Close())
	objects.advanceRetentionTime(2 * time.Second)
	p := openJournalTestStore(t, cfg)
	owner := fmt.Sprintf("%x", p.id)
	original := objects.snapshot()
	want := retirementSourceKeys(original, owner, 4)
	kinds := make(map[string]bool)
	for _, kind := range want {
		kinds[kind] = true
	}
	for _, kind := range []string{"slot", "manifest", "descriptor", "data", "index", "membership", "late"} {
		if !kinds[kind] {
			t.Fatalf("fixture is missing a source %s object: %v", kind, want)
		}
	}
	// Unrelated legacy roots must be excluded from inventory and deletion.
	legacy := map[string]journalObject{
		"prom-journal-v1/legacy-v1/owner":           original["prom-journal-v1/stream/owner"],
		"prom-intake-checkpoint-v2/legacy-v2/other": {data: []byte("legacy checkpoint")},
	}
	for key, object := range legacy {
		objects.replaceCatalogTestObject(key, object)
	}
	require(t, p.publishCompletedCatalog(t.Context()))
	var missingKey string
	var missing journalObject
	for key, obj := range objects.snapshot() {
		kind := managedTestObjectKind(key)
		if kind != "" && kind != "retention" {
			destination.replaceCatalogTestObject(key, obj)
		}
		if missingKey == "" && kind == "data" {
			missingKey, missing = key, obj
		}
	}
	if missingKey == "" {
		t.Fatal("destination lacks a test payload")
	}
	assertRead := func(read prompart.S3ReadConfig) {
		t.Helper()
		reader, err := prompart.OpenS3Reader(t.Context(), read, prompart.ReaderOptions{})
		require(t, err)
		defer reader.Close()
		if got := retirementReplies(t, reader); !slices.Equal(got, before) {
			t.Fatal("reader changed the HTTP statuses or wire bytes")
		}
	}
	assertRead(srcRead)
	assertRead(dstRead)
	require(t, p.publishFullCheckpoint(t.Context(), 4))
	prior := p.journalLease.CheckpointFrontier()
	if prior.Base.Through != 4 || prior.Base.FirstLoose != 0 {
		t.Fatalf("expected a full base still pinned to the seal: %+v", prior)
	}
	require(t, p.retireCatalogSeals(t.Context()))
	next := p.journalLease.CheckpointFrontier()
	if next.Base.FirstLoose != 5 || next.Base.Digest != prior.Base.Digest ||
		next.Base.Link != prior.Base.Link || next.Journal != prior.Journal || next.Checkpoint != prior.Checkpoint {
		t.Fatalf("incorrect seal retirement transition: %+v -> %+v", prior, next)
	}
	dir := filepath.Join(p.parts, promSequence("seal", 4))
	if err := p.blockPublication.publisher.PublishIntakeSeal(t.Context(), dir, p.id, 3, 4, p.journalLease); !errors.Is(err, prompart.ErrIntakeFenced) {
		t.Fatalf("late writer reused a closed ordinal: %v", err)
	}
	if err := p.blockPublication.publisher.PublishSeal(t.Context(), dir, p.id, 3, 4); !errors.Is(err, prompart.ErrIntakeFenced) {
		t.Fatalf("unmanaged writer reused a closed namespace: %v", err)
	}

	// Inspect durable drafts against the original physical inventory before
	// granting any grace. Every object must carry the original size and ETag.
	drafted := make(map[string]string)
	for key, obj := range objects.snapshot() {
		if !strings.HasPrefix(key, "prom-journal-v1/stream/retention-v1/") {
			continue
		}
		var plan struct {
			SealSlot string
			Keys     []struct {
				Key, ETag string
				Bytes     uint64
			}
		}
		require(t, json.Unmarshal(obj.data, &plan))
		if plan.SealSlot == "" {
			continue
		}
		for _, ref := range plan.Keys {
			if record := original[ref.Key]; ref.ETag != record.etag || ref.Bytes != uint64(len(record.data)) {
				t.Fatalf("wrong immutable identity for %q", ref.Key)
			}
			drafted[ref.Key] = want[ref.Key]
		}
	}
	if !maps.Equal(drafted, want) {
		t.Fatalf("drafts did not exactly cover old seals: got %v, want %v", drafted, want)
	}

	crashRetirementOwner(t, objects, p) // Immediately after the transition CAS.
	p = openJournalTestStore(t, cfg)
	require(t, p.sweepRemoteProofs(t.Context()))
	crashRetirementOwner(t, objects, p) // Immediately after durable marks.
	p = openJournalTestStore(t, cfg)
	objects.advanceRetentionTime(reclaimTestGrace)
	destination.replaceCatalogTestObject(missingKey, journalObject{})
	if err := p.sweepRemoteProofs(t.Context()); !errors.Is(err, prompart.ErrS3Incomplete) {
		t.Fatalf("destination advertised incomplete replacement closure: %v", err)
	}
	if got := objects.catalogTestDeleteCalls(); got != 0 {
		t.Fatalf("missing destination object allowed %d deletes", got)
	}
	destination.replaceCatalogTestObject(missingKey, missing)
	require(t, p.sweepRemoteProofs(t.Context()))
	for _, key := range objects.proofDeleteKeys() {
		if _, held := want[key]; held {
			t.Fatalf("a reader still pinned original key %q through grace", key)
		}
	}

	// Hold one exact slot independently for each external reachability
	// source, after the reader hold itself has expired.
	slot := fmt.Sprintf("prom-pub-v1/committed-seals/blocks/%s/%020d", owner, 4)
	holds := []prompart.CatalogHoldKind{prompart.CatalogHoldRollback, prompart.CatalogHoldStatic, prompart.CatalogHoldPendingCopy}
	for _, kind := range holds {
		require(t, p.blockPublication.publisher.SetCatalogRetentionHold(t.Context(), managedTestCatalog, string(kind), kind, []string{slot}))
	}
	objects.advanceRetentionTime(10 * time.Minute)
	for _, kind := range holds {
		require(t, p.sweepRemoteProofs(t.Context()))
		if _, ok := objects.snapshot()[slot]; !ok {
			t.Fatalf("%s hold allowed deletion of its exact slot", kind)
		}
		require(t, p.blockPublication.publisher.SetCatalogRetentionHold(t.Context(), managedTestCatalog, string(kind), kind, nil))
	}
	require(t, p.sweepRemoteProofs(t.Context()))
	require(t, p.sweepRemoteProofs(t.Context()))
	objects.advanceRetentionTime(reclaimTestGrace)
	objects.mu.Lock()
	objects.deleteOmit = map[string]bool{slot: true}
	objects.lists = nil
	objects.mu.Unlock()
	if err := p.sweepRemoteProofs(t.Context()); err == nil {
		t.Fatal("partial delete response did not interrupt the batch")
	}
	objects.mu.Lock()
	lists := slices.Clone(objects.lists)
	objects.mu.Unlock()
	if !slices.Equal(lists, []string{"prom-journal-v1/stream/retention-v1/" + owner + "/plan/"}) {
		t.Fatalf("sweep listed outside its exact plan namespace: %v", lists)
	}
	partial := objects.snapshot()
	if _, ok := partial[slot]; !ok {
		t.Fatal("partial delete fixture lost its deliberately omitted key")
	}
	var physicallyRemoved int
	for key := range want {
		if _, ok := partial[key]; !ok {
			physicallyRemoved++
		}
	}
	if physicallyRemoved == 0 || physicallyRemoved == len(want) {
		t.Fatalf("expected a partial physical delete, removed %d of %d", physicallyRemoved, len(want))
	}
	crashRetirementOwner(t, objects, p)
	p = openJournalTestStore(t, cfg)
	objects.mu.Lock()
	objects.deleteOmit = nil
	objects.mu.Unlock()
	require(t, p.sweepRemoteProofs(t.Context()))
	final := objects.snapshot()
	for key := range want {
		if _, stillPresent := final[key]; stillPresent {
			t.Fatalf("retired key %q survived physical deletion", key)
		}
	}
	for key, object := range legacy {
		if !bytes.Equal(final[key].data, object.data) || final[key].etag != object.etag {
			t.Fatalf("unrelated legacy root %q changed", key)
		}
	}
	if got := destination.catalogTestDeleteCalls(); got != 0 {
		t.Fatalf("destination received %d deletes", got)
	}
	require(t, p.Close())
	objects.advanceRetentionTime(2 * time.Second)

	objects.mu.Lock()
	objects.gets = nil
	objects.mu.Unlock()
	cfg.Path = t.TempDir()
	cold := openJournalTestStore(t, cfg)
	if got := retirementReplies(t, cold.Reader()); !slices.Equal(got, before) {
		t.Fatal("empty-disk writable restore changed HTTP statuses or bodies")
	}
	objects.mu.Lock()
	gets := slices.Clone(objects.gets)
	objects.mu.Unlock()
	for _, key := range gets {
		if _, retired := want[key]; retired || fullTestPriorKey(key, 4) {
			t.Fatalf("empty-disk restore fetched retired key %q", key)
		}
	}
	assertRead(srcRead)
	assertRead(dstRead)
	// The first surviving loose ordinal is writable and keeps its original
	// publication identity. A prior proof sweep must leave it alone.
	require(t, appendJournalTestPoint(t, cold, 60, math.Float64bits(6)))
	require(t, cold.Close())
	objects.advanceRetentionTime(2 * time.Second)
	tail := openJournalTestStore(t, cfg)
	deletes := objects.catalogTestDeleteCalls()
	if err := tail.sweepRemoteProofs(t.Context()); !errors.Is(err, prompart.ErrS3CatalogCoverage) {
		t.Fatalf("destination beyond its copied range: %v", err)
	}
	if objects.catalogTestDeleteCalls() != deletes {
		t.Fatal("uncovered tail permitted a deletion")
	}
	if slot := fmt.Sprintf("prom-pub-v1/committed-seals/blocks/%s/%020d", owner, 5); len(objects.snapshot()[slot].data) == 0 {
		t.Fatal("first surviving loose slot was not published")
	}
}
