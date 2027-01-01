package v2daemon

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	promreceiver "github.com/go-graphite/go-carbon/receiver/prometheus"
	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
)

const (
	reclaimTestGraceFloor = 24*time.Hour + 25*time.Second // Lease safety and whole-second rounding.
	reclaimTestGrace      = reclaimTestGraceFloor + time.Second

	shardedReclaimTestTimeout = 5 * time.Second
	shardedReclaimTestGrace   = reclaimTestGraceFloor + shardedReclaimTestTimeout
	shardedReclaimTestSettle  = shardedReclaimTestTimeout + time.Second
)

func setShardedReclaimTestTimeouts(cfg *PrometheusConfig) {
	// The loopback server must read and checksum a full 16 MiB shard
	// while other tests are running under the race detector.
	cfg.JournalS3.Timeout = shardedReclaimTestTimeout
	cfg.BlockS3.Read.RequestTimeout = shardedReclaimTestTimeout
	cfg.BlockS3.Read.StartupTimeout = shardedReclaimTestTimeout
}

func (s *journalObjectTestServer) advanceRetentionTime(d time.Duration) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.serverTime = s.serverTime.Add(d)
}

func (s *journalObjectTestServer) retentionTime() time.Time {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.serverTime
}

func (s *journalObjectTestServer) proofDeleteKeys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(s.deleteKeys), func(key string) bool { return strings.Contains(key, "/conditional-probe/") })
}

func reclaimTestJournal(n uint64) string {
	return "prom-journal-v1/stream/" + promSequence("request", n)
}

func reclaimTestConfig(t *testing.T, count int, inProcess ...bool) (*journalObjectTestServer, PrometheusConfig, map[string]struct{}) {
	t.Helper()
	objects, cfg := checkpointStoreTest(t, inProcess...)
	objects.mu.Lock()
	objects.serverTime = time.Unix(1_800_000_000, 0).UTC()
	objects.mu.Unlock()
	p := openJournalTestStore(t, cfg)
	for i := 1; i <= count; i++ {
		require(t, appendJournalTestPoint(t, p, int64(i), math.Float64bits(float64(i))))
	}
	require(t, p.Close())
	objects.advanceRetentionTime(2 * time.Second)
	held := make(map[string]struct{})
	cfg.reclaim = &promRemoteReclaim{
		budget: prompart.IntakeStockBudget{
			Bytes: 16 << 30, Keys: 1000, PublicationBytes: 1 << 30, PublicationKeys: 40,
			ReclamationBytes: 1 << 30, ReclamationKeys: 40,
		},
		guard: func(ctx context.Context, visit func(context.Context, prompart.IntakeRetentionRoots) error) error {
			return visit(ctx, prompart.IntakeRetentionRoots{
				Digest: sha256.Sum256([]byte("verified roots")), Held: held, CatalogThrough: 100,
			})
		},
	}
	return objects, cfg, held
}

func reclaimTestProofs(objects map[string]journalObject, floor uint64) []string {
	keys := make([]string, 0)
	for key := range objects {
		if fullTestPriorKey(key, floor) || strings.HasPrefix(key, "prom-intake-checkpoint-base-v1/") {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	return keys
}

func reclaimTestCursor(t *testing.T, objects *journalObjectTestServer) (marked time.Time, next int, abandoned bool) {
	t.Helper()
	var cursorKey string
	snapshot := objects.snapshot()
	for key, object := range snapshot {
		if !strings.HasSuffix(key, "/cursor") {
			continue
		}
		if cursorKey != "" {
			t.Fatal("expected a single active cursor")
		}
		cursorKey = key
		var cursor struct {
			Next      int
			Abandoned bool
		}
		require(t, json.Unmarshal(object.data, &cursor))
		next, abandoned = cursor.Next, cursor.Abandoned
	}
	if cursorKey == "" {
		t.Fatal("expected a durable cursor")
	}
	markKey := strings.TrimSuffix(cursorKey, "/cursor") + "/mark"
	var mark struct{ At time.Time }
	require(t, json.Unmarshal(snapshot[markKey].data, &mark))
	return mark.At, next, abandoned
}

func reclaimTestReply(t *testing.T, p *PrometheusStore, ts int64) (int, string, string) {
	t.Helper()
	r, err := promreceiver.New(promreceiver.Options{Listen: "127.0.0.1:0"}, p)
	require(t, err)
	defer r.Stop()
	write := prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{
		Labels:  []prompb.Label{{Name: "__name__", Value: "metric"}},
		Samples: []prompb.Sample{{Timestamp: ts, Value: float64(ts)}},
	}}}
	raw, err := write.Marshal()
	require(t, err)
	req := httptest.NewRequest(http.MethodPost, "/api/v1/write", bytes.NewReader(snappy.Encode(nil, raw)))
	req.Header.Set("X-Scope-OrgID", "one")
	req.Header.Set("Content-Encoding", "snappy")
	req.Header.Set("Content-Type", "application/x-protobuf")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	return w.Code, w.Body.String(), w.Header().Get("Retry-After")
}

func TestPrometheusS3ReclaimGraceAndHolds(t *testing.T) {
	t.Parallel()
	objects, cfg, held := reclaimTestConfig(t, 2)
	retired := reclaimTestProofs(objects.snapshot(), 2)
	p := openJournalTestStore(t, cfg)
	require(t, p.sweepRemoteProofs(t.Context()))
	if got := p.journalLease.CheckpointFrontier().Base.Through; got != 0 || len(objects.proofDeleteKeys()) != 0 {
		t.Fatalf("legacy root was swept: base=%d", got)
	}
	require(t, p.publishFullCheckpoint(t.Context(), 2))
	// The draft PUT predates activation and must never start the grace.
	objects.advanceRetentionTime(reclaimTestGrace)
	require(t, p.sweepRemoteProofs(t.Context()))
	mark, _, _ := reclaimTestCursor(t, objects)
	if !mark.Equal(objects.retentionTime()) {
		t.Fatalf("marked at %v, want object server time %v", mark, objects.retentionTime())
	}
	objects.advanceRetentionTime(reclaimTestGrace - time.Second)
	require(t, p.sweepRemoteProofs(t.Context()))
	if len(objects.proofDeleteKeys()) != 0 {
		t.Fatal("deleted before the rounded grace boundary")
	}

	held[reclaimTestJournal(1)] = struct{}{} // An old reader.
	held[retired[0]] = struct{}{}            // A rollback root.
	objects.advanceRetentionTime(time.Second)
	require(t, p.sweepRemoteProofs(t.Context()))
	_, _, abandoned := reclaimTestCursor(t, objects)
	if !abandoned || len(objects.proofDeleteKeys()) != 0 {
		t.Fatal("held retirement plan was used")
	}
	delete(held, reclaimTestJournal(1))
	require(t, p.sweepRemoteProofs(t.Context()))
	if len(objects.proofDeleteKeys()) != 0 {
		t.Fatal("rollback root was ignored")
	}
	clear(held)
	require(t, p.sweepRemoteProofs(t.Context())) // Publish a replacement exact-key draft.
	require(t, p.sweepRemoteProofs(t.Context())) // Activate it.
	if len(objects.proofDeleteKeys()) != 0 {
		t.Fatal("replacement inherited the abandoned mark's grace")
	}
	objects.advanceRetentionTime(reclaimTestGrace)
	require(t, p.sweepRemoteProofs(t.Context()))
	if got := objects.proofDeleteKeys(); !slices.Equal(got, retired) {
		t.Fatalf("deleted %v, want exactly %v", got, retired)
	}
	require(t, p.sweepRemoteProofs(t.Context())) // Retire completed bookkeeping.
	for key := range objects.snapshot() {
		if strings.Contains(key, "/retention-v1/") {
			t.Fatalf("completed plan left metadata %q", key)
		}
	}
}

func TestPrometheusS3ReclaimRestartPartialAndStock(t *testing.T) {
	t.Parallel()
	objects, cfg, _ := reclaimTestConfig(t, 2)
	initial := objects.snapshot()
	retired := reclaimTestProofs(initial, 2)
	budget := &cfg.reclaim.budget
	budget.Keys = uint64(len(initial)+4) + budget.PublicationKeys + budget.ReclamationKeys
	p := openJournalTestStore(t, cfg)
	require(t, p.publishFullCheckpoint(t.Context(), 2))
	require(t, p.sweepRemoteProofs(t.Context()))
	if err := appendJournalTestPoint(t, p, 3, math.Float64bits(3)); !errors.Is(err, prom.ErrWriteOwnerUnavailable) ||
		!errors.Is(err, prompart.ErrIntakeStockCredit) {
		t.Fatalf("stock exhaustion returned %v", err)
	}
	if status, body, retry := reclaimTestReply(t, p, 3); status != http.StatusInternalServerError ||
		body != "send data to ingesters: DoBatch: InstancesCount <= 0\n" || retry == "" {
		t.Fatalf("remote write stock exhaustion returned %d %q", status, body)
	}
	if _, exists := objects.snapshot()[reclaimTestJournal(3)]; exists || p.journalLease.CheckpointFrontier().Journal != 2 {
		t.Fatal("over-budget group reached the remote journal")
	}
	require(t, p.Close())
	objects.advanceRetentionTime(reclaimTestGrace)
	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	objects.mu.Lock()
	objects.deleteErrors = map[string]string{reclaimTestJournal(1): "AccessDenied"}
	objects.deleteOmit = map[string]bool{reclaimTestJournal(2): true}
	objects.mu.Unlock()

	// Lose the cursor reply after persisting partial progress. The next
	// cold owner has to reconcile the old cursor and exact failed suffix.
	setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
		persist()
		if strings.HasSuffix(r.URL.Path, "/cursor") {
			w.Header().Del("X-Amz-Checksum-Sha256")
		}
	})
	if err := p.sweepRemoteProofs(t.Context()); err == nil {
		t.Fatal("partial delete and lost cursor response succeeded")
	}
	_, next, _ := reclaimTestCursor(t, objects)
	if next != 1 {
		t.Fatalf("persisted cursor = %d, want checkpoint link only", next)
	}
	after := objects.snapshot()
	for _, key := range []string{reclaimTestJournal(1), reclaimTestJournal(2)} {
		if _, ok := after[key]; !ok {
			t.Fatalf("failed, omitted or above-F key disappeared: %q", key)
		}
	}
	setCheckpointTestHook(objects, nil)
	require(t, p.Close())
	objects.advanceRetentionTime(2 * time.Second)
	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	objects.mu.Lock()
	objects.deleteErrors, objects.deleteOmit = nil, nil
	objects.mu.Unlock()
	require(t, p.sweepRemoteProofs(t.Context()))
	require(t, p.sweepRemoteProofs(t.Context()))
	if status, body, _ := reclaimTestReply(t, p, 3); status != http.StatusOK || body != "" {
		t.Fatalf("remote write after credit returned %d %q", status, body)
	}
	require(t, appendJournalTestPoint(t, p, 4, math.Float64bits(4)))
	if got := objects.proofDeleteKeys(); !slices.Equal(got, append(slices.Clone(retired), retired[1:]...)) {
		t.Fatalf("partial retry submitted wrong keys: %v, initial %v", got, retired)
	}
	for key, object := range initial {
		if slices.Contains(retired, key) || key == fullTestOwner {
			continue
		}
		if got := objects.snapshot()[key]; got.etag != object.etag {
			t.Fatalf("non-proof object changed: %q", key)
		}
	}
	query := prom.SelectRequest{Tenant: "one", Start: 0, End: 10,
		Matchers: []prom.Matcher{{Name: "__name__", Value: "metric", Type: "="}}}
	beforeRestore, err := p.Reader().Select(t.Context(), query)
	require(t, err)
	require(t, p.Close())
	cfg.Path, cfg.reclaim = t.TempDir(), nil
	p = openJournalTestStore(t, cfg)
	journalTestSamples(t, p, math.Float64bits(1), math.Float64bits(2), math.Float64bits(3), math.Float64bits(4))
	afterRestore, err := p.Reader().Select(t.Context(), query)
	require(t, err)
	if !reflect.DeepEqual(afterRestore, beforeRestore) {
		t.Fatalf("cold restore changed rows: got %+v, want %+v", afterRestore, beforeRestore)
	}
}

func TestPrometheusS3ReclaimFencesOldOwnerAndReplacedBase(t *testing.T) {
	t.Parallel()
	objects, cfg, _ := reclaimTestConfig(t, 2)
	old := openJournalTestStore(t, cfg)
	require(t, old.publishFullCheckpoint(t.Context(), 2))
	require(t, old.sweepRemoteProofs(t.Context()))
	require(t, appendJournalTestPoint(t, old, 3, math.Float64bits(3)))
	firstBase := old.journalLease.CheckpointFrontier().Base
	wantFirst := reclaimTestProofs(objects.snapshot(), 2)
	wantFirst = slices.DeleteFunc(wantFirst, func(key string) bool { return strings.Contains(key, "-base-v1/") })
	objects.advanceRetentionTime(reclaimTestGrace)
	cfg.Path = t.TempDir()
	p := openJournalTestStore(t, cfg) // Existing active record expired at the server.
	if err := old.sweepRemoteProofs(t.Context()); !errors.Is(err, prompart.ErrIntakeFenced) {
		t.Fatalf("superseded sweeper returned %v", err)
	}
	if len(objects.proofDeleteKeys()) != 0 {
		t.Fatal("superseded owner issued a delete")
	}
	require(t, p.sweepRemoteProofs(t.Context()))
	require(t, p.sweepRemoteProofs(t.Context()))
	journalTestSamples(t, p, math.Float64bits(1), math.Float64bits(2), math.Float64bits(3))
	require(t, p.Close())
	objects.advanceRetentionTime(2 * time.Second)
	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	require(t, p.publishFullCheckpoint(t.Context(), 3))
	require(t, p.sweepRemoteProofs(t.Context()))
	objects.advanceRetentionTime(reclaimTestGrace)

	objects.mu.Lock()
	objects.versioning = "Suspended"
	objects.mu.Unlock()
	if err := p.sweepRemoteProofs(t.Context()); err == nil || len(objects.proofDeleteKeys()) != len(wantFirst) {
		t.Fatalf("sweep on previously versioned bucket: %v, keys %v", err, objects.proofDeleteKeys())
	}
	objects.mu.Lock()
	objects.versioning = ""
	objects.mu.Unlock()
	wantSecond := reclaimTestProofs(objects.snapshot(), 3)
	oldSuffix := fmt.Sprintf("/%020d/%x", firstBase.Through, firstBase.Digest)
	wantSecond = slices.DeleteFunc(wantSecond, func(key string) bool {
		return strings.Contains(key, "-base-v1/") && !strings.HasSuffix(key, oldSuffix)
	})
	require(t, p.sweepRemoteProofs(t.Context()))
	if got := objects.proofDeleteKeys(); !slices.Equal(got, append(wantFirst, wantSecond...)) {
		t.Fatalf("reclaim generations deleted %v, second generation wants %v", got, wantSecond)
	}
}

func TestPrometheusS3ReclaimRecoversLostMarkReceipt(t *testing.T) {
	objects, cfg, _ := reclaimTestConfig(t, 1)
	p := openJournalTestStore(t, cfg)
	require(t, p.publishFullCheckpoint(t.Context(), 1))
	before := objects.snapshot()

	setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
		persist()
		if strings.HasSuffix(r.URL.Path, "/cursor") {
			w.Header()["Date"] = nil
		}
	})
	if err := p.sweepRemoteProofs(t.Context()); err == nil {
		t.Fatal("activation accepted a missing PUT Date")
	}
	setCheckpointTestHook(objects, nil)
	require(t, p.Close())
	objects.advanceRetentionTime(reclaimTestGrace)
	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	require(t, p.sweepRemoteProofs(t.Context()))
	first, _, _ := reclaimTestCursor(t, objects)
	objects.advanceRetentionTime(reclaimTestGrace - time.Second)
	require(t, p.sweepRemoteProofs(t.Context()))
	if len(objects.proofDeleteKeys()) != 0 || !first.Add(reclaimTestGrace-time.Second).Equal(objects.retentionTime()) {
		t.Fatal("recovered activation used the earlier ambiguous timestamp")
	}
	objects.advanceRetentionTime(time.Second)
	require(t, p.sweepRemoteProofs(t.Context()))
	want := reclaimTestProofs(before, 1)
	want = slices.DeleteFunc(want, func(key string) bool { return strings.Contains(key, "-base-v1/") })
	if got := objects.proofDeleteKeys(); !slices.Equal(got, want) {
		t.Fatalf("recovered mark deleted %v, want %v", got, want)
	}
}

func TestPrometheusS3ReclaimDraftWithoutCommittedBase(t *testing.T) {
	objects, cfg, _ := reclaimTestConfig(t, 2)
	retired := reclaimTestProofs(objects.snapshot(), 2)
	p := openJournalTestStore(t, cfg)
	setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, body []byte, persist func()) {
		if strings.HasSuffix(r.URL.Path, "/owner") && strings.Contains(string(body), "checkpoint-v3") {
			journalObjectError(w, 403, "AccessDenied")
			return
		}
		persist()
	})
	if err := p.publishFullCheckpoint(t.Context(), 2); err == nil {
		t.Fatal("injected full-base CAS failure succeeded")
	}
	setCheckpointTestHook(objects, nil)
	require(t, p.Close())
	objects.advanceRetentionTime(reclaimTestGrace)
	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	require(t, p.sweepRemoteProofs(t.Context()))
	if len(objects.proofDeleteKeys()) != 0 {
		t.Fatal("uncommitted draft authorized proof deletion")
	}
	remaining := objects.snapshot()
	for _, key := range retired {
		if _, ok := remaining[key]; !ok {
			t.Fatalf("uncommitted plan hid %q", key)
		}
	}
	for key := range remaining {
		if strings.Contains(key, "/retention-v1/") {
			t.Fatalf("superseded claim left an uncommitted draft: %q", key)
		}
	}
}

func TestPrometheusS3ReclaimAbandonsChangedKey(t *testing.T) {
	objects, cfg, _ := reclaimTestConfig(t, 2)
	p := openJournalTestStore(t, cfg)
	require(t, p.publishFullCheckpoint(t.Context(), 2))
	require(t, p.sweepRemoteProofs(t.Context()))
	objects.advanceRetentionTime(reclaimTestGrace)
	key := reclaimTestJournal(1)
	replacement := objects.snapshot()[key]
	replacement.etag = `"replacement"`
	objects.mu.Lock()
	objects.deleteReplace = map[string]journalObject{key: replacement}
	objects.mu.Unlock()

	// Replace the object after the pre-DELETE HEAD. The conditional delete
	// must fail for this key, and the old mark cannot authorize its retry.
	if err := p.sweepRemoteProofs(t.Context()); err == nil {
		t.Fatal("changed key was accepted by the sweep")
	}
	if got := objects.snapshot()[key]; got.etag != replacement.etag {
		t.Fatalf("conditional DELETE lost the replacement object: %q", got.etag)
	}
	_, _, abandoned := reclaimTestCursor(t, objects)
	if !abandoned {
		t.Fatal("changed key did not abandon its plan")
	}
	deletes := objects.proofDeleteKeys()
	require(t, p.sweepRemoteProofs(t.Context()))
	if got := objects.proofDeleteKeys(); !slices.Equal(got, deletes) {
		t.Fatalf("abandoned plan retried deletion: %v", got)
	}
}

func TestPrometheusS3ReclaimReplacedBaseShards(t *testing.T) {
	t.Parallel()
	objects, cfg, _ := reclaimTestConfig(t, 1)
	setShardedReclaimTestTimeouts(&cfg)
	// Let the released predecessor settle on the emulator's clock.
	objects.advanceRetentionTime(shardedReclaimTestSettle)
	p := openJournalTestStore(t, cfg)
	frontier := p.journalLease.CheckpointFrontier()
	image, manifest, err := p.prepareFullCheckpoint(t.Context(), frontier, nil, prompart.IntakeCatalogAnchor{})
	require(t, err)
	t.Cleanup(image.close)
	full, err := parsePromFullCheckpoint(t.Context(), image, p.checkpointScope, p.id)
	require(t, err)

	// Seed a previously installed sharded base with a dictionary entry that
	// does not change any sample or label. Its old journal stays protected.
	state := PrometheusStore{
		id: p.id, checkpoints: p.checkpoints, latest: promLatest{tokens: make(map[string]uint64), points: make(map[string]promLatestPoint)},
		tenantMax: make(map[string]int64), heads: make(map[string]*promHeadCensus),
		aux: promAuxiliary{tenants: make(map[string]*promAuxTenant), capacity: p.aux.capacity, recovering: true},
	}
	require(t, state.applyFullCheckpoint(t.Context(), full))
	state.latest.intern(strings.Repeat("q", 16<<20))
	image, err = state.encodeFullCheckpoint(t.Context(), p.checkpointScope, frontier.Checkpoint, manifest, prompart.IntakeCatalogAnchor{})
	require(t, err)
	t.Cleanup(image.close)
	oldBase := prompart.IntakeCheckpointBase{Through: frontier.Checkpoint, Link: frontier.Digest, Digest: image.digest}
	require(t, p.blockPublication.publisher.PutIntakeCheckpointBase(t.Context(), p.checkpointPrefix, p.id, oldBase, manifest, image.SectionReader))
	require(t, p.journalLease.CommitCheckpointBase(t.Context(), frontier, oldBase))
	require(t, p.Close())
	objects.advanceRetentionTime(shardedReclaimTestSettle)
	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	require(t, appendJournalTestPoint(t, p, 2, math.Float64bits(2)))
	require(t, p.Close())

	objects.advanceRetentionTime(shardedReclaimTestSettle)
	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	want := make([]string, 0, 5)
	oldSuffix := fmt.Sprintf("/%020d/%x", oldBase.Through, oldBase.Digest)
	for key := range objects.snapshot() {
		if strings.Contains(key, oldSuffix) || fullTestPriorKey(key, 2) && !fullTestPriorKey(key, 1) {
			want = append(want, key)
		}
	}
	slices.Sort(want)
	if len(want) != 5 {
		t.Fatalf("expected two shards, one base manifest, one checkpoint and one journal group: %v", want)
	}
	require(t, p.publishFullCheckpoint(t.Context(), 2))
	require(t, p.sweepRemoteProofs(t.Context()))
	objects.advanceRetentionTime(shardedReclaimTestGrace)
	require(t, p.sweepRemoteProofs(t.Context()))
	if got := objects.proofDeleteKeys(); !slices.Equal(got, want) {
		t.Fatalf("sharded rebase deleted %v, want %v", got, want)
	}
	require(t, p.Close())
	cfg.Path, cfg.reclaim = t.TempDir(), nil
	journalTestSamples(t, openJournalTestStore(t, cfg), math.Float64bits(1), math.Float64bits(2))
}

func TestPrometheusS3ReclaimProtectsLegacyIncrementRoot(t *testing.T) {
	objects, cfg, _ := reclaimTestConfig(t, 1)
	reclaim := cfg.reclaim
	cfg.reclaim = nil
	cfg.IntakeCheckpointIncrementalWrites = true
	p := openJournalTestStore(t, cfg)
	appendIncrementTestBatch(t, p, 2, math.Float64bits(2))
	require(t, p.Close())

	objects.advanceRetentionTime(reclaimTestGrace)
	cfg.Path, cfg.reclaim = t.TempDir(), reclaim
	p = openJournalTestStore(t, cfg)
	legacy := p.journalLease.CheckpointFrontier()
	if legacy.Checkpoint != 2 || legacy.Increment.Through != 2 || legacy.Base.Through != 0 {
		t.Fatalf("expected a legacy incremental root: %+v", legacy)
	}
	retired := reclaimTestProofs(objects.snapshot(), 2)
	require(t, p.sweepRemoteProofs(t.Context()))
	if got := p.journalLease.CheckpointFrontier(); got != legacy || len(objects.proofDeleteKeys()) != 0 {
		t.Fatalf("sweep touched a legacy incremental root: %+v", got)
	}

	require(t, p.publishFullCheckpoint(t.Context(), 2))
	require(t, p.sweepRemoteProofs(t.Context()))
	objects.advanceRetentionTime(reclaimTestGrace)
	require(t, p.sweepRemoteProofs(t.Context()))
	if got := objects.proofDeleteKeys(); !slices.Equal(got, retired) {
		t.Fatalf("rebased incremental root deleted %v, want %v", got, retired)
	}
}
