package v2daemon

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/carbonserver"
	"github.com/go-graphite/go-carbon/internal/prompart"
	wire "github.com/go-graphite/go-carbon/prom"
)

func expiryHandler(t *testing.T, r *prompart.Reader) http.Handler {
	t.Helper()
	listener := carbonserver.NewCarbonserverListener(nil)
	listener.SetPromParts(r)
	require(t, listener.Listen("127.0.0.1:0"))
	t.Cleanup(func() { require(t, listener.Stop()) })
	return listener.InProcessHandler()
}

func expiryReplies(t *testing.T, handler http.Handler, start, end int64) []sealRetirementReply {
	t.Helper()
	var out []sealRetirementReply
	for _, req := range []wire.SelectRequest{
		{Tenant: "one", Start: start, End: end},
		{Tenant: "one", Start: start, End: end, LabelsOnly: true},
		{Tenant: "none", Start: start, End: end},
		{Tenant: "one", Start: end, End: start},
	} {
		in := httptest.NewRequestWithContext(t.Context(), http.MethodPost, wire.SelectPath, bytes.NewReader(wire.EncodeSelectRequest(req)))
		in.Header.Set("X-Scope-OrgID", req.Tenant)
		got := httptest.NewRecorder()
		handler.ServeHTTP(got, in)
		out = append(out, sealRetirementReply{got.Code, got.Body.String()})
	}
	return out
}

func TestPrometheusS3CatalogExpiryRecoveryAndHolds(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	objects, cfg := checkpointStoreTest(t)
	useCatalogJournalTestServer(t, objects, &cfg)
	objects.mu.Lock()
	objects.serverTime = time.Unix(1_800_000_000, 0)
	objects.mu.Unlock()
	cfg.OutOfOrderWindow = time.Minute
	// An expired interior generation creates an ordinal hole without
	// changing the relative precedence of the two surviving generations.
	for i, stamp := range []int64{30, 10, 40} {
		p := openJournalTestStore(t, cfg)
		require(t, appendJournalTestPoint(t, p, stamp, []uint64{1 << 63, 0x7ff0000000000002, math.Float64bits(3)}[i]))
		require(t, p.Close())
		objects.advanceRetentionTime(2 * time.Second)
	}
	cfg.RemoteRetention = prompart.S3RetentionObserve
	cfg.BlockS3.CatalogPrefix = managedTestCatalog
	// The production setting uses a positive duration. Keep the fixture's
	// historical timestamps small and derive the duration from emulator time.
	cfg.RemoteRetentionWindow = objects.retentionTime().Sub(time.UnixMilli(20))
	cfg.reclaim = &promRemoteReclaim{manual: true, seals: true, budget: prompart.IntakeStockBudget{
		Bytes: 16 << 30, Keys: 1000, PublicationBytes: 1 << 30, PublicationKeys: 120,
		ReclamationBytes: 1 << 30, ReclamationKeys: 120,
	}}
	p := openJournalTestStore(t, cfg)
	require(t, p.publishCompletedCatalog(ctx))
	require(t, p.publishFullCheckpoint(ctx, 3))
	require(t, p.retireCatalogSeals(ctx))
	owner := fmt.Sprintf("%x", p.id)
	base := p.journalLease.CheckpointFrontier().Base
	publisher := p.blockPublication.publisher
	snapshot := objects.snapshot()
	var pointer struct{ Root string }
	require(t, json.Unmarshal(snapshot[managedTestCurrent].data, &pointer))
	oldRoot := managedTestPrefix + "root/" + pointer.Root

	plan, err := publisher.PlanCatalogExpiry(ctx, managedTestCatalog, p.journalLease, cfg.RemoteRetentionWindow)
	require(t, err)
	if len(plan.Generations) != 1 || plan.Generations[0].First != 2 || plan.Generations[0].Last != 2 ||
		plan.Generations[0].Bytes == 0 || plan.RetainedBeforeMS != 20 {
		t.Fatalf("unexpected expiry plan %+v", plan.Generations)
	}
	require(t, p.expireRemoteCatalog(ctx))
	if got := p.journalLease.CheckpointFrontier().RetainedBeforeMS; got != 0 ||
		!bytes.Equal(snapshot[managedTestCurrent].data, objects.snapshot()[managedTestCurrent].data) ||
		len(objects.proofDeleteKeys()) != 0 {
		t.Fatalf("observe mode modified expiry state, cutoff %d", got)
	}
	candidate := plan.Generations[0]
	shard := managedTestPrefix + "generation/" + owner + "/" + candidate.Manifest
	candidatePrefix := "prom-pub-v1/" + hex.EncodeToString([]byte(shard)) + "/"
	recoveryKey := managedTestPrefix + "retirement/" + owner + "/" + candidate.Recovery
	keys := []string{recoveryKey}
	for key := range snapshot {
		if strings.HasPrefix(key, candidatePrefix) {
			keys = append(keys, key)
		}
	}
	if len(keys) < 5 || candidate.Recovery == "" {
		t.Fatalf("missing query and recovery closure in fixture: %v", keys)
	}
	checkPresent := func(want bool) {
		t.Helper()
		current := objects.snapshot()
		for _, k := range keys {
			if _, found := current[k]; found != want {
				t.Fatalf("object %q present = %t, want %t", k, found, want)
			}
		}
	}

	read := cfg.BlockS3.Read
	read.CatalogPrefix, read.RefreshInterval = managedTestCatalog, time.Hour
	old, err := prompart.OpenS3Reader(ctx, read, prompart.ReaderOptions{})
	require(t, err)
	oldHandler := expiryHandler(t, old)
	oracle := expiryReplies(t, oldHandler, 20, 45)
	oldAnswer := expiryReplies(t, oldHandler, 10, 11)
	if oracle[0].status != http.StatusOK || oracle[1].status != http.StatusOK ||
		oracle[2].status != http.StatusOK || oracle[3].status != http.StatusBadRequest {
		t.Fatalf("unexpected baseline statuses: %v", oracle)
	}
	// Enable the expiry sweeper explicitly so the test controls every CAS.
	expirer, err := publisher.EnableCatalogExpiry(ctx, managedTestCatalog, p.journalLease)
	require(t, err)

	setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
		if strings.HasSuffix(r.URL.Path, "/"+managedTestCurrent) {
			journalObjectError(w, http.StatusPreconditionFailed, "PreconditionFailed")
			return
		}
		persist()
	})
	if err := publisher.CommitCatalogExpiry(ctx, expirer, plan); err == nil {
		t.Fatal("pointer rejection was reported as a successful expiry")
	}
	setCheckpointTestHook(objects, nil)
	if got := p.journalLease.CheckpointFrontier(); got.RetainedBeforeMS != 20 || got.Base != base {
		t.Fatalf("owner CAS failed to preserve the recovery base: %+v", got)
	}
	require(t, expirer.Sweep(ctx, p.verifyRemoteRecoveryBase))
	checkPresent(true)
	if !bytes.Equal(snapshot[managedTestCurrent].data, objects.snapshot()[managedTestCurrent].data) {
		t.Fatal("failed pointer update changed the current root")
	}

	// Simulate a process restart after owner CAS and before pointer CAS.
	crashRetirementOwner(t, objects, p)
	cfg.RemoteRetention = prompart.S3RetentionReclaim
	p = openJournalTestStore(t, cfg)
	publisher = p.blockPublication.publisher
	if got := p.journalLease.CheckpointFrontier().RetainedBeforeMS; got != 20 {
		t.Fatalf("replacement owner lost retained extent: %d", got)
	}
	expirer = p.catalogExpiry
	// Widening the window cannot undo an already committed lifetime decision.
	plan, err = publisher.PlanCatalogExpiry(ctx, managedTestCatalog, p.journalLease, cfg.RemoteRetentionWindow+time.Hour)
	require(t, err)
	if plan.RetainedBeforeMS != 20 || len(plan.Generations) != 1 {
		t.Fatalf("owner retry regressed extent %d or candidates %v", plan.RetainedBeforeMS, plan.Generations)
	}
	require(t, publisher.CommitCatalogExpiry(ctx, expirer, plan))
	fresh, err := prompart.OpenS3Reader(ctx, read, prompart.ReaderOptions{})
	require(t, err)
	freshHandler := expiryHandler(t, fresh)
	if got := expiryReplies(t, freshHandler, 20, 45); !slices.Equal(got, oracle) {
		t.Fatalf("retained response changed: got %v, want %v", got, oracle)
	}
	if got := expiryReplies(t, oldHandler, 10, 11); !slices.Equal(got, oldAnswer) {
		t.Fatal("an existing reader lost its old generation at the pointer swap")
	}

	// Let the old reader's server-timed hold expire. The independently
	// pinned writer recovery root still prevents any mark for the payload.
	objects.advanceRetentionTime(reclaimTestGrace + 6*time.Minute)
	require(t, expirer.Sweep(ctx, p.verifyRemoteRecoveryBase))
	checkPresent(true)
	for key := range objects.snapshot() {
		if strings.Contains(key, "/expiry/") && strings.HasSuffix(key, "/mark") {
			t.Fatalf("marked payload while the owner recovery root still named it: %s", key)
		}
	}
	require(t, publisher.SetCatalogRetentionHold(ctx, managedTestCatalog, "copy", prompart.CatalogHoldPendingCopy, []string{oldRoot}))
	require(t, publisher.ReanchorExpiredCatalog(ctx, expirer, p.verifyRemoteRecoveryBase))
	if got := p.journalLease.CheckpointFrontier().Base; got.Catalog == base.Catalog || got.Digest != base.Digest || got.FirstLoose != base.FirstLoose {
		t.Fatalf("reanchor did not replace just the catalog dependency: %+v", got)
	}
	require(t, expirer.Sweep(ctx, p.verifyRemoteRecoveryBase))
	objects.advanceRetentionTime(reclaimTestGrace)
	require(t, expirer.Sweep(ctx, p.verifyRemoteRecoveryBase))
	checkPresent(true)
	require(t, publisher.SetCatalogRetentionHold(ctx, managedTestCatalog, "copy", prompart.CatalogHoldPendingCopy, nil))
	require(t, publisher.SetCatalogRetentionHold(ctx, managedTestCatalog, "rollback", prompart.CatalogHoldRollback, []string{keys[0]}))
	require(t, expirer.Sweep(ctx, p.verifyRemoteRecoveryBase))
	checkPresent(true)
	require(t, publisher.SetCatalogRetentionHold(ctx, managedTestCatalog, "rollback", prompart.CatalogHoldRollback, nil))
	require(t, expirer.Sweep(ctx, p.verifyRemoteRecoveryBase))
	require(t, expirer.StageCatalogOrphanRoots(ctx))
	objects.advanceRetentionTime(reclaimTestGrace - 3*time.Second)
	require(t, expirer.Sweep(ctx, p.verifyRemoteRecoveryBase))
	checkPresent(true)
	objects.advanceRetentionTime(3 * time.Second)
	require(t, expirer.Sweep(ctx, p.verifyRemoteRecoveryBase))
	checkPresent(false)
	if _, ok := objects.snapshot()[oldRoot]; !ok {
		t.Fatal("old immutable root vanished before its own mark completed grace")
	}
	objects.advanceRetentionTime(reclaimTestGrace)
	require(t, expirer.Sweep(ctx, p.verifyRemoteRecoveryBase))
	if _, ok := objects.snapshot()[oldRoot]; ok {
		t.Fatal("unreachable historical root remained after its grace")
	}

	if got := expiryReplies(t, freshHandler, 20, 45); !slices.Equal(got, oracle) {
		t.Fatalf("physical deletion changed a mounted retained-window reader: got %v, want %v", got, oracle)
	}
	require(t, p.Close())
	objects.advanceRetentionTime(2 * time.Second)
	cfg.Path = t.TempDir()
	cold := openJournalTestStore(t, cfg)
	if got := cold.journalLease.CheckpointFrontier().RetainedBeforeMS; got != 20 {
		t.Fatalf("empty disk owner lost retained extent: %d", got)
	}
	if got := expiryReplies(t, expiryHandler(t, cold.Reader()), 20, 45); !slices.Equal(got[:1], oracle[:1]) {
		t.Fatalf("cold writer changed retained sample bytes: got %v, want %v", got[0], oracle[0])
	}
	require(t, appendJournalTestPoint(t, cold, 50, math.Float64bits(4)))
	require(t, cold.Close())
}
