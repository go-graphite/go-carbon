package v2daemon

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"encoding/xml"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/v2part"
	publicprom "github.com/go-graphite/go-carbon/prom"
)

type compactReclaimTestOptions struct {
	inProcess               bool
	wrap                    func(http.Handler) http.Handler
	configure               func(*PrometheusConfig)
	laterOffsetMS           int64
	additionalJournalGroups int
}

func compactReclaimFixture(t *testing.T, covered uint64, sharded bool, options ...compactReclaimTestOptions) (*journalObjectTestServer, PrometheusConfig, prompart.IntakeCheckpointBase) {
	t.Helper()
	var opts compactReclaimTestOptions
	if len(options) != 0 {
		opts = options[0]
	}
	var wraps []func(http.Handler) http.Handler
	if opts.wrap != nil {
		wraps = append(wraps, opts.wrap)
	}
	objects, cfg := compactCheckpointFixture(t, opts.inProcess, wraps...)
	if opts.configure != nil {
		opts.configure(&cfg)
	}
	predecessorSettle := 2 * time.Second
	if sharded {
		setShardedReclaimTestTimeouts(&cfg)
		predecessorSettle = shardedReclaimTestSettle
	}
	laterOffsetMS := opts.laterOffsetMS
	now := time.Unix(1_800_000_000, 0).UTC()
	objects.mu.Lock()
	objects.serverTime = now
	objects.mu.Unlock()
	cfg.CompactCatalogPrefix = ""
	var prior prompart.IntakeCheckpointBase
	if sharded {
		cfg.IntakeCheckpointIncrementalWrites = false
		writeIncrementTestSeal(t, cfg, 10, 1<<63)
		objects.advanceRetentionTime(2 * time.Second)
		p := openJournalTestStore(t, cfg)
		f := p.journalLease.CheckpointFrontier()
		image, manifest, err := p.prepareFullCheckpoint(t.Context(), f, nil, prompart.IntakeCatalogAnchor{})
		require(t, err)
		t.Cleanup(image.close)
		full, err := parsePromFullCheckpoint(t.Context(), image, p.checkpointScope, p.id)
		require(t, err)
		state := PrometheusStore{
			id: p.id, checkpoints: p.checkpoints, latest: promLatest{tokens: make(map[string]uint64), points: make(map[string]promLatestPoint)},
			tenantMax: make(map[string]int64), heads: make(map[string]*promHeadCensus),
			aux: promAuxiliary{tenants: make(map[string]*promAuxTenant), capacity: p.aux.capacity, recovering: true},
		}
		require(t, state.applyFullCheckpoint(t.Context(), full))
		// Expired metadata makes the predecessor span two shards. The
		// next seal sweeps it so repeated successor verification stays small.
		metadata := publicprom.MetricMetadata{MetricFamilyName: "old_metric"}
		metadata.Help = strings.Repeat("q", promMetadataBytes-metadataSize(metadata))
		require(t, state.aux.apply("one", publicprom.AuxiliaryBatch{
			Metadata: []publicprom.MetricMetadata{metadata},
		}, now.Add(-2*promMetadataTTL).UnixMilli()))
		image, err = state.encodeFullCheckpoint(t.Context(), p.checkpointScope, f.Checkpoint, manifest, prompart.IntakeCatalogAnchor{})
		require(t, err)
		t.Cleanup(image.close)
		prior = prompart.IntakeCheckpointBase{Through: f.Checkpoint, Link: f.Digest, Digest: image.digest}
		require(t, p.blockPublication.publisher.PutIntakeCheckpointBase(t.Context(), p.checkpointPrefix, p.id, prior, manifest, image.SectionReader))
		require(t, p.journalLease.CommitCheckpointBase(t.Context(), f, prior))
		require(t, p.Close())
		objects.advanceRetentionTime(2 * time.Second)
	}
	cfg.IntakeCheckpointIncrementalWrites = true
	writePair := func(first, second archiveBitSample) {
		t.Helper()
		// The row limit starts the first seal before the owner can dequeue
		// the second batch. Close drains both seals and their checkpoints.
		seed := cfg
		seed.SealMaxRows = 1
		p := openJournalTestStore(t, seed)
		appendIncrementTestBatch(t, p, first.ts, first.bits)
		objects.advanceRetentionTime(2 * time.Second)
		appendIncrementTestBatch(t, p, second.ts, second.bits)
		require(t, p.Close())
	}
	if sharded {
		p := openJournalTestStore(t, cfg)
		rejected, err := p.AppendPrometheusTyped(t.Context(), "one", incrementTestBatch(40, archiveTestStale),
			publicprom.AuxiliaryBatch{Metadata: []publicprom.MetricMetadata{{MetricFamilyName: "metric"}}}, now)
		require(t, rejected)
		require(t, err)
		require(t, p.Close())
	} else {
		// Even with incremental writes enabled, the first link is legacy.
		writePair(archiveBitSample{10, 1 << 63}, archiveBitSample{40, archiveTestStale})
	}
	objects.advanceRetentionTime(2 * time.Second)
	writePair(archiveBitSample{laterOffsetMS + 20, 0x7ff800000000003a}, archiveBitSample{laterOffsetMS + 50, 0x4014000000000000})
	objects.advanceRetentionTime(2 * time.Second)
	p := openJournalTestStore(t, cfg)
	for last := uint64(1); last <= 4; last++ {
		_, err := os.Stat(filepath.Join(p.parts, promSequence("seal", last)))
		require(t, err)
	}
	publishCompactReclaimArchive(t, p, 1, covered)
	for i := range opts.additionalJournalGroups {
		archiveTestWrite(t, p, laterOffsetMS+60+int64(i), 0x4014000000000000)
	}
	require(t, p.Close())
	objects.advanceRetentionTime(predecessorSettle)
	cfg.CompactCatalogPrefix = compactTestPrefix
	cfg.reclaim = &promRemoteReclaim{manual: true, budget: prompart.IntakeStockBudget{
		Bytes: 16 << 30, Keys: 1000, PublicationBytes: 1 << 30, PublicationKeys: 40,
		ReclamationBytes: 1 << 30, ReclamationKeys: 40,
	}}
	return objects, cfg, prior
}

type compactReclaimTestClient func(*http.Request) (*http.Response, error)

func (client compactReclaimTestClient) Do(r *http.Request) (*http.Response, error) {
	return client(r)
}

// Keep the signed SDK requests and the object handlers for fixture state
// transitions that do not depend on network timing.
func compactReclaimHTTPClient(handler http.Handler) compactReclaimTestClient {
	return func(r *http.Request) (*http.Response, error) {
		if r.Body != nil {
			defer r.Body.Close()
		}
		if err := r.Context().Err(); err != nil {
			return nil, err
		}
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, r.Clone(r.Context()))
		if err := r.Context().Err(); err != nil {
			return nil, err
		}
		return response.Result(), nil
	}
}

func compactReclaimMirrorFixture(t *testing.T, laterOffsetMS int64) (*journalObjectTestServer, *journalObjectTestServer, PrometheusConfig) {
	t.Helper()
	var destination atomic.Pointer[journalObjectTestServer]
	wrapMirror := func(primary http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/mirror" && !strings.HasPrefix(r.URL.Path, "/mirror/") {
				primary.ServeHTTP(w, r)
				return
			}
			replica := destination.Load()
			r.URL.Path = "/archive" + strings.TrimPrefix(r.URL.Path, "/mirror")
			replica.ServeHTTP(w, r)
		})
	}
	source, cfg, _ := compactReclaimFixture(t, 2, false, compactReclaimTestOptions{
		inProcess: true, wrap: wrapMirror, laterOffsetMS: laterOffsetMS,
	})
	mirror := cloneCompactLooseMirror(source)
	destination.Store(mirror)
	read := cfg.BlockS3.Read
	read.Bucket, read.BlockUploadsPrefix, read.CatalogPrefix = "mirror", "", "mirror-compact"
	read.RequireManagedCompact = true
	cfg.reclaim.destination = &read

	return source, mirror, cfg
}

func publishCompactReclaimArchive(t *testing.T, p *PrometheusStore, first, last uint64) {
	t.Helper()
	path := buildCompactReclaimArchive(t, p, first, last)
	require(t, p.blockPublication.publisher.PublishCatalogArchive(t.Context(), compactTestPrefix, path, p.id, first, last, v2part.Digest{}, p.journalLease))
	if p.archive.compact != nil {
		p.archive.compact.through.Store(last)
	}
}

func buildCompactReclaimArchive(t *testing.T, p *PrometheusStore, first, last uint64) string {
	t.Helper()
	var views []prompart.FloatSeal
	var ends []uint64
	for end := first; end <= last; end++ {
		view, err := prompart.OpenFloatSeal(t.Context(), filepath.Join(p.parts, promSequence("seal", end)), p.id, end, end, false)
		require(t, err)
		defer func() { require(t, view.Close()) }()
		views = append(views, view)
		ends = append(ends, end)
	}
	path := filepath.Join(p.archive.dir, promSequence("archive", last))
	view, _, err := prompart.PublishVerifiedFloatArchive(t.Context(), path, p.id, first, last, views, ends, false, nil)
	require(t, err)
	require(t, view.Close())
	return path
}

func compactReclaimKeys(snapshot map[string]journalObject, after, through uint64, prior prompart.IntakeCheckpointBase) []string {
	var keys []string
	if prior.Through != 0 {
		suffix := fmt.Sprintf("/%020d/%x", prior.Through, prior.Digest)
		for key := range snapshot {
			if strings.Contains(key, suffix) {
				keys = append(keys, key)
			}
		}
	}
	for key := range snapshot {
		if fullTestPriorKey(key, through) && !fullTestPriorKey(key, after) {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	return keys
}

func drainCompactReclaim(t *testing.T, objects *journalObjectTestServer, p *PrometheusStore, grace time.Duration) {
	t.Helper()
	for range 40 {
		require(t, p.sweepRemoteProofs(t.Context()))
		objects.advanceRetentionTime(grace)
		pending := false
		for key := range objects.snapshot() {
			pending = pending || strings.Contains(key, "/cohort/")
		}
		if !pending {
			return
		}
	}
	t.Fatal("proof cohort did not drain")
}

// spec: One ready proof sweep deletes all 8 eligible journal and checkpoint objects after hold release and grace.
func TestPerfPrometheusCompactProofSweepBatch(t *testing.T) {
	objects, mirror, cfg := compactReclaimMirrorFixture(t, 0)
	advance := func() {
		objects.advanceRetentionTime(reclaimTestGrace)
		mirror.advanceRetentionTime(reclaimTestGrace)
	}
	p := openJournalTestStore(t, cfg)
	const attempt = "batch-proof"
	copyPlan, err := p.reclaim.BeginCompactCatalogCopy(t.Context(), attempt)
	require(t, err)
	require(t, p.publishCompactCheckpoint(t.Context()))
	sweep := func() {
		t.Helper()
		require(t, p.reclaim.SweepCompactProofs(t.Context(), p.verifyRemoteRecoveryBase))
	}
	before := objects.snapshot()
	replies := retirementReplies(t, p.Reader())
	want := compactReclaimKeys(before, 0, 4, prompart.IntakeCheckpointBase{})
	if len(want) != 8 {
		t.Fatalf("expected journal and checkpoint proof children, got %v", want)
	}
	publisher := p.blockPublication.publisher
	require(t, publisher.SetCatalogRetentionHold(t.Context(), compactTestPrefix, "batch-rollback",
		prompart.CatalogHoldRollback, []string{reclaimTestJournal(1)}))
	sweep()
	advance()
	sweep()
	if got := objects.proofDeleteKeys(); len(got) != 0 {
		t.Fatalf("sweep passed a hold: %v", got)
	}
	require(t, publisher.SetCatalogRetentionHold(t.Context(), compactTestPrefix, "batch-rollback",
		prompart.CatalogHoldRollback, nil))
	sweep()
	if got := objects.proofDeleteKeys(); len(got) != 0 {
		t.Fatalf("sweep bypassed grace after hold release: %v", got)
	}
	advance()
	sweep()
	got := objects.proofDeleteKeys()
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("one ready visit deleted %v, want %v", got, want)
	}
	owner := fmt.Sprintf("%x", p.id)
	all, covered := retirementSourceKeys(before, owner, 4), retirementSourceKeys(before, owner, 2)
	requireLoosePresent(t, objects, before, all)
	receipt, err := p.reclaim.CommitCompactCatalogCopy(t.Context(), attempt)
	require(t, err)
	if receipt.Root != copyPlan.Root || receipt.Through != 2 {
		t.Fatalf("copy receipt does not cover the planned seals: %+v", receipt)
	}
	sweep()
	requireLoosePresent(t, objects, before, all)
	advance()
	sweep()
	after := objects.snapshot()
	for key := range covered {
		if _, present := after[key]; present {
			t.Fatalf("eligible loose key survived the scheduled visit: %q", key)
		}
		delete(all, key)
	}
	requireLoosePresent(t, objects, before, all)
	if got := retirementReplies(t, p.Reader()); !slices.Equal(got, replies) {
		t.Fatal("retirement changed Select responses")
	}
}

func TestPrometheusCompactProofRecovery(t *testing.T) {
	t.Parallel()
	for _, covered := range []uint64{2, 4} {
		t.Run(fmt.Sprintf("F=%d", covered), func(t *testing.T) {
			objects, cfg, prior := compactReclaimFixture(t, covered, false, compactReclaimTestOptions{inProcess: true})
			stale := t.TempDir()
			require(t, os.CopyFS(filepath.Join(stale, "prometheus"), os.DirFS(filepath.Join(cfg.Path, "prometheus"))))
			initial := objects.snapshot()
			want := compactReclaimKeys(initial, prior.Through, 4, prior)
			if len(want) != 8 || !slices.ContainsFunc(want, func(key string) bool { return strings.HasPrefix(key, checkpointIncrementKey) }) ||
				!slices.ContainsFunc(want, func(key string) bool { return strings.HasPrefix(key, checkpointBaseKey) }) {
				t.Fatalf("fixture lacks mixed checkpoint proofs: %v", want)
			}
			read := cfg.BlockS3.Read
			read.CatalogPrefix, read.RequireManagedCompact = compactTestPrefix, true
			p := openJournalTestStore(t, cfg)
			before := retirementReplies(t, p.Reader())
			require(t, p.publishCompactCheckpoint(t.Context()))
			base := p.journalLease.CheckpointFrontier().Base
			if !base.Compact || base.Through != 4 || base.Catalog.Through != covered {
				t.Fatalf("unexpected owner base %+v", base)
			}
			r, err := prompart.OpenS3Reader(t.Context(), read, prompart.ReaderOptions{})
			require(t, err)
			if got := retirementReplies(t, r); !slices.Equal(got, before) {
				t.Fatal("hybrid reader changed exact HTTP responses before deletion")
			}
			if covered < base.Through {
				tail := fmt.Sprintf("prom-pub-v1/committed-seals/blocks/%x/%020d", p.id, base.Through)
				objects.replaceCatalogTestObject(tail, journalObject{})
				short, err := prompart.OpenS3Reader(t.Context(), read, prompart.ReaderOptions{})
				if err == nil {
					require(t, short.Close())
					t.Fatal("fresh hybrid reader accepted a missing known tail seal")
				}
				objects.replaceCatalogTestObject(tail, initial[tail])
			}
			require(t, p.sweepRemoteProofs(t.Context()))
			objects.advanceRetentionTime(reclaimTestGrace - time.Second)
			require(t, p.sweepRemoteProofs(t.Context()))
			if got := len(objects.proofDeleteKeys()); got != 0 {
				t.Fatalf("grace permitted %d proof DELETE attempts", got)
			}
			objects.advanceRetentionTime(time.Second)
			drainCompactReclaim(t, objects, p, reclaimTestGrace)
			got := objects.proofDeleteKeys()
			// The phase orders journals before links even though the key
			// namespace sorts links first.
			if len(got) != len(want) || !slices.Equal(got[:4], []string{reclaimTestJournal(1), reclaimTestJournal(2), reclaimTestJournal(3), reclaimTestJournal(4)}) {
				t.Fatalf("unexpected proof order: %v", got)
			}
			slices.Sort(got)
			if !slices.Equal(got, want) {
				t.Fatalf("deleted %v, want exactly %v", got, want)
			}
			for key := range retirementSourceKeys(initial, fmt.Sprintf("%x", p.id), 4) {
				if _, exists := objects.snapshot()[key]; !exists {
					t.Fatalf("phase I removed loose object %q", key)
				}
			}
			if covered == base.Through {
				catalogOnly := read
				catalogOnly.BlockUploadsPrefix = ""
				compact, err := prompart.OpenS3Reader(t.Context(), catalogOnly, prompart.ReaderOptions{})
				require(t, err)
				if got := retirementReplies(t, compact); !slices.Equal(got, before) {
					t.Fatal("catalog-only reader changed exact HTTP responses")
				}
				require(t, compact.Close())
			}
			require(t, p.Close())
			objects.advanceRetentionTime(2 * time.Second)

			objects.mu.Lock()
			objects.gets = nil
			objects.mu.Unlock()
			if got := retirementReplies(t, r); !slices.Equal(got, before) {
				t.Fatal("existing hybrid reader changed exact HTTP responses")
			}
			require(t, r.Close())
			r, err = prompart.OpenS3Reader(t.Context(), read, prompart.ReaderOptions{})
			require(t, err)
			if got := retirementReplies(t, r); !slices.Equal(got, before) {
				t.Fatal("fresh hybrid reader changed exact HTTP responses")
			}
			require(t, r.Close())
			for i, path := range []string{stale, t.TempDir()} {
				cfg.Path, cfg.reclaim, cfg.RequireManagedCompact = path, nil, true
				p = openJournalTestStore(t, cfg)
				if got := retirementReplies(t, p.Reader()); !slices.Equal(got, before) {
					t.Fatal("owner recovery changed exact HTTP responses")
				}
				if got := p.journalLease.CheckpointFrontier(); got.Base != base || p.sequence != 4 {
					t.Fatalf("recovered wrong frontier %+v, sequence %d", got, p.sequence)
				}
				if i == 1 {
					appendIncrementTestBatch(t, p, 45, 0x4012000000000000)
					if p.sequence != 5 {
						t.Fatalf("next acknowledged ordinal = %d, want 5", p.sequence)
					}
				}
				require(t, p.Close())
				objects.advanceRetentionTime(2 * time.Second)
			}
			objects.mu.Lock()
			gets := slices.Clone(objects.gets)
			objects.mu.Unlock()
			for _, key := range gets {
				if slices.Contains(want, key) {
					t.Fatalf("recovery read removed proof %q", key)
				}
			}
		})
	}
}

func TestPrometheusCompactProofHoldsAndIdentity(t *testing.T) {
	t.Parallel()
	objects, cfg, _ := compactReclaimFixture(t, 2, false)
	p := openJournalTestStore(t, cfg)
	require(t, p.publishCompactCheckpoint(t.Context()))
	require(t, p.sweepRemoteProofs(t.Context()))
	publisher := p.blockPublication.publisher
	key := reclaimTestJournal(1)
	require(t, publisher.SetCatalogRetentionHold(t.Context(), compactTestPrefix, "rollback", prompart.CatalogHoldRollback, []string{key}))
	objects.advanceRetentionTime(reclaimTestGrace)
	require(t, p.sweepRemoteProofs(t.Context()))
	require(t, publisher.SetCatalogRetentionHold(t.Context(), compactTestPrefix, "rollback", prompart.CatalogHoldRollback, nil))
	require(t, p.sweepRemoteProofs(t.Context()))
	require(t, p.sweepRemoteProofs(t.Context()))
	if got := len(objects.proofDeleteKeys()); got != 0 {
		t.Fatalf("held or re-marked proof caused %d DELETE calls", got)
	}
	objects.advanceRetentionTime(reclaimTestGrace)
	snapshot := objects.snapshot()
	indexFound := false
	compactObjects := "prom-pub-v1/" + hex.EncodeToString([]byte("prom-query-catalog-v1/"+compactTestPrefix+"/"))
	for object := range snapshot {
		if strings.HasPrefix(object, compactObjects) && strings.Contains(object, "/index/") {
			indexFound = true
			objects.replaceCatalogTestObject(object, journalObject{})
			if err := p.sweepRemoteProofs(t.Context()); err == nil {
				t.Fatal("missing compact index allowed a sweep")
			}
			objects.replaceCatalogTestObject(object, snapshot[object])
			break
		}
	}
	if !indexFound {
		t.Fatal("fixture is missing a compact index")
	}
	replaced := snapshot[key]
	replaced.etag = `"changed-identity"`
	objects.replaceCatalogTestObject(key, replaced)
	if err := p.sweepRemoteProofs(t.Context()); err == nil {
		t.Fatal("replacement proof identity was accepted")
	}
	if got := len(objects.proofDeleteKeys()); got != 0 {
		t.Fatalf("incomplete or replaced proof caused %d DELETE calls", got)
	}
	require(t, p.Close())
}

func TestPrometheusCompactProofSamePDraftAfterTakeover(t *testing.T) {
	t.Parallel()
	objects, cfg, _ := compactReclaimFixture(t, 2, false, compactReclaimTestOptions{inProcess: true})
	p := openJournalTestStore(t, cfg)
	require(t, p.publishCompactCheckpoint(t.Context()))
	drainCompactReclaim(t, objects, p, reclaimTestGrace)
	appendIncrementTestBatch(t, p, 45, 0x4012000000000000)
	require(t, p.Close())
	objects.advanceRetentionTime(2 * time.Second)
	p = openJournalTestStore(t, cfg)
	before := p.journalLease.CheckpointFrontier()
	if before.Checkpoint <= before.Base.Through {
		t.Fatal("fixture lacks a live checkpoint suffix")
	}
	publishCompactReclaimArchive(t, p, 3, 4)
	setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, body []byte, persist func()) {
		if strings.HasSuffix(r.URL.Path, "/owner") && bytes.Contains(body, []byte(" checkpoint-v7 ")) {
			journalObjectError(w, 403, "AccessDenied")
			return
		}
		persist()
	})
	if err := p.publishCompactCheckpoint(t.Context()); err == nil {
		t.Fatal("same-P owner CAS unexpectedly succeeded")
	}
	setCheckpointTestHook(objects, nil)
	header := fmt.Sprintf("/%020d/%x", before.Base.Through, before.Base.Digest)
	oldBase := ""
	for key := range objects.snapshot() {
		if strings.HasSuffix(key, header) {
			oldBase = key
			break
		}
	}
	if oldBase == "" {
		t.Fatal("missing predecessor base")
	}
	require(t, p.Close())
	objects.advanceRetentionTime(reclaimTestGrace)
	p = openJournalTestStore(t, cfg)
	calls := len(objects.proofDeleteKeys())
	// Sweeping alone can reconcile the previous token's draft, but cannot
	// grant that draft proof authority.
	for range 3 {
		require(t, p.sweepRemoteProofs(t.Context()))
	}
	if got := p.journalLease.CheckpointFrontier(); got.Base != before.Base || len(objects.proofDeleteKeys()) != calls {
		t.Fatalf("previous owner draft became active: %+v", got)
	}
	require(t, p.publishCompactCheckpoint(t.Context()))
	after := p.journalLease.CheckpointFrontier()
	if after.Base.Through != before.Base.Through || after.Base.Catalog.Through != 4 ||
		after.Checkpoint != before.Checkpoint || after.Digest != before.Digest || after.Increment != before.Increment {
		t.Fatalf("same-P successor changed chain: before %+v after %+v", before, after)
	}
	publisher := p.blockPublication.publisher
	require(t, publisher.SetCatalogRetentionHold(t.Context(), compactTestPrefix, "older-base", prompart.CatalogHoldRollback, []string{oldBase}))
	objects.advanceRetentionTime(reclaimTestGrace)
	require(t, p.sweepRemoteProofs(t.Context()))
	if slices.Contains(objects.proofDeleteKeys(), oldBase) {
		t.Fatal("same-P predecessor hold was ignored")
	}
	require(t, publisher.SetCatalogRetentionHold(t.Context(), compactTestPrefix, "older-base", prompart.CatalogHoldRollback, nil))
	drainCompactReclaim(t, objects, p, reclaimTestGrace)
	if !slices.Contains(objects.proofDeleteKeys(), oldBase) {
		t.Fatal("new owner did not retire the exact predecessor base")
	}
	require(t, p.Close())
}

func TestPrometheusCompactProofShardedPredecessor(t *testing.T) {
	t.Parallel()
	objects, cfg, prior := compactReclaimFixture(t, 2, true)
	p := openJournalTestStore(t, cfg)
	initial := objects.snapshot()
	want := compactReclaimKeys(initial, prior.Through, 4, prior)
	oldSuffix := fmt.Sprintf("/%020d/%x", prior.Through, prior.Digest)
	if len(want) != 9 || !strings.HasSuffix(want[0], oldSuffix) {
		t.Fatalf("fixture lacks the old header, two shards and six absorbed proofs: %v", want)
	}
	require(t, p.publishCompactCheckpoint(t.Context()))
	base := p.journalLease.CheckpointFrontier().Base
	newSuffix := fmt.Sprintf("/%020d/%x/", base.Through, base.Digest)
	for key := range objects.snapshot() {
		if strings.Contains(key, newSuffix) {
			t.Fatalf("replacement checkpoint is sharded: %s", key)
		}
	}
	drainCompactReclaim(t, objects, p, shardedReclaimTestGrace)
	got := objects.proofDeleteKeys()
	if len(got) != len(want) || !slices.Equal(got[len(got)-3:], want[:3]) {
		t.Fatalf("expected header before shards after links, got %v", got)
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Fatalf("deleted %v, want exactly %v", got, want)
	}
	if len(objects.snapshot()[reclaimTestJournal(prior.Through)].data) == 0 {
		t.Fatal("legacy journal proof was inferred without a captured predecessor")
	}
	require(t, p.Close())
}

func TestPrometheusCompactProofRejectsUnsafeEndpoint(t *testing.T) {
	t.Parallel()
	for _, name := range []string{"versioned", "unconditional-multi-delete"} {
		t.Run(name, func(t *testing.T) {
			objects, cfg, _ := compactReclaimFixture(t, 2, false)
			const registry = "prom-query-catalog-v1/" + compactTestPrefix + "/retention"
			unenrolled := objects.snapshot()[registry]
			objects.mu.Lock()
			switch name {
			case "versioned":
				objects.versioning = "Suspended"
			case "unconditional-multi-delete":
				objects.ignoreDeleteETags = true
			}
			objects.mu.Unlock()

			p, err := OpenPrometheusStore(t.Context(), cfg)
			if err == nil {
				require(t, p.Close())
				t.Fatal("unsafe bucket enrolled")
			}
			if got := objects.proofDeleteKeys(); len(got) != 0 {
				t.Fatalf("unsafe bucket received proof DELETE attempts: %v", got)
			}
			if state := objects.snapshot()[registry]; state.etag != unenrolled.etag || !bytes.Equal(state.data, unenrolled.data) {
				t.Fatal("unsafe bucket installed an enrollment registry")
			}
		})
	}
}

func TestPrometheusCompactProofDestination(t *testing.T) {
	t.Parallel()
	objects, cfg, _ := compactReclaimFixture(t, 2, false, compactReclaimTestOptions{inProcess: true})
	mirror := &journalObjectTestServer{objects: make(map[string]journalObject), serverTime: objects.retentionTime()}
	catalogPrefix := "prom-query-catalog-v1/" + compactTestPrefix + "/"
	blobPrefix := "prom-pub-v1/" + hex.EncodeToString([]byte(catalogPrefix))
	missing := ""
	for key, object := range objects.snapshot() {
		if strings.HasPrefix(key, catalogPrefix) || strings.HasPrefix(key, blobPrefix) {
			mirror.objects[key] = object
			if strings.Contains(key, "/index/") {
				missing = key
			}
		}
	}
	if missing == "" {
		t.Fatal("fixture is missing a destination index")
	}
	read := cfg.BlockS3.Read
	read.Client.HTTPClient = compactReclaimHTTPClient(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.URL.Path = "/archive" + strings.TrimPrefix(r.URL.Path, "/mirror")
		mirror.ServeHTTP(w, r)
	}))
	read.Bucket, read.BlockUploadsPrefix, read.CatalogPrefix = "mirror", "", compactTestPrefix
	read.RequireManagedCompact = true
	cfg.reclaim.destination = &read
	p := openJournalTestStore(t, cfg)
	require(t, p.publishCompactCheckpoint(t.Context()))
	require(t, p.sweepRemoteProofs(t.Context()))
	objects.advanceRetentionTime(reclaimTestGrace)
	mirror.advanceRetentionTime(reclaimTestGrace)
	index := mirror.snapshot()[missing]
	mirror.replaceCatalogTestObject(missing, journalObject{})
	if err := p.sweepRemoteProofs(t.Context()); err == nil {
		t.Fatal("incomplete destination permitted a proof sweep")
	}
	if got := objects.proofDeleteKeys(); len(got) != 0 {
		t.Fatalf("incomplete destination received primary proof DELETE attempts: %v", got)
	}
	if r, err := prompart.OpenS3Reader(t.Context(), read, prompart.ReaderOptions{}); err == nil {
		require(t, r.Close())
		t.Fatal("incomplete compact destination admitted a reader")
	}
	mirror.replaceCatalogTestObject(missing, index)
	r, err := prompart.OpenS3Reader(t.Context(), read, prompart.ReaderOptions{})
	require(t, err)
	verified := retirementReplies(t, r)
	_, err = p.reclaim.BeginCompactCatalogCopy(t.Context(), "baseline")
	require(t, err)
	_, err = p.reclaim.CommitCompactCatalogCopy(t.Context(), "baseline")
	require(t, err)
	drainCompactReclaim(t, objects, p, reclaimTestGrace)
	if got := retirementReplies(t, r); !slices.Equal(got, verified) {
		t.Fatal("primary proof sweep changed independent destination responses")
	}
	if len(mirror.proofDeleteKeys()) != 0 {
		t.Fatal("phase I sent proof DELETEs to the catalog-only destination")
	}
	require(t, r.Close())
	require(t, p.Close())
}

func TestPrometheusCompactProofResumePartialPage(t *testing.T) {
	t.Parallel()
	const prefix = "prom-journal-v1/stream/request-"
	const journalKeys = 16
	const (
		normal = iota
		loseBeforeDelete
		loseAfterDelete
	)
	var initial map[string]journalObject
	var tracking atomic.Bool
	var fault atomic.Int32
	var dispatched atomic.Bool
	var lists, heads, deletes atomic.Int64
	denied := func() (*http.Response, error) {
		w := httptest.NewRecorder()
		journalObjectError(w, http.StatusForbidden, "AccessDenied")
		return w.Result(), nil
	}
	hook := func(r *http.Request, forward func() (*http.Response, error)) (*http.Response, error) {
		if !tracking.Load() {
			return forward()
		}
		q := r.URL.Query()
		cut := fault.Load()
		switch {
		case q.Get("list-type") == "2" && q.Get("prefix") == prefix && len(q.Get("start-after")) == len(prefix)+19:
			lists.Add(1)
			if cut == loseAfterDelete && dispatched.Load() {
				return denied()
			}
		case r.Method == http.MethodHead && strings.HasPrefix(r.URL.Path, "/archive/"+prefix):
			heads.Add(1)
			if cut == loseAfterDelete && dispatched.Load() {
				return denied()
			}
		case r.Method == http.MethodPost && q.Has("delete"):
			raw, err := io.ReadAll(r.Body)
			_ = r.Body.Close()
			if err != nil {
				return nil, err
			}
			r.Body = io.NopCloser(bytes.NewReader(raw))
			var batch struct {
				Objects []testObjectKey `xml:"Object"`
			}
			if err := xml.Unmarshal(raw, &batch); err != nil {
				return nil, err
			}
			if len(batch.Objects) == 0 || !strings.HasPrefix(batch.Objects[0].Key, prefix) {
				return forward()
			}
			for _, ref := range batch.Objects {
				if want := initial[ref.Key].etag; want == "" || ref.ETag != want {
					t.Errorf("conditional DELETE %q carried ETag %q, want raw ETag %q", ref.Key, ref.ETag, want)
				}
			}
			deletes.Add(1)
			if cut == loseBeforeDelete {
				return denied()
			}
			response, err := forward()
			if cut == loseAfterDelete && err == nil && response.StatusCode == http.StatusOK {
				_ = response.Body.Close()
				dispatched.Store(true)
				return denied()
			}
			return response, err
		}
		return forward()
	}
	objects, cfg, _ := compactReclaimFixture(t, 2, false, compactReclaimTestOptions{
		inProcess: true, additionalJournalGroups: journalKeys - 4,
		configure: func(cfg *PrometheusConfig) {
			client := retirementListTestEndpoint(t, cfg.JournalS3.Client, hook)
			cfg.JournalS3.Client, cfg.BlockS3.Read.Client = client, client
		},
	})
	initial = objects.snapshot()
	p := openJournalTestStore(t, cfg)
	before := retirementReplies(t, p.Reader())
	tracking.Store(true)
	restart := func() {
		crashRetirementOwner(t, objects, p)
		cfg.Path = t.TempDir()
		p = openJournalTestStore(t, cfg)
		lists.Store(0)
		heads.Store(0)
		deletes.Store(0)
	}
	assertCursor := func(next, pageEnd int) {
		t.Helper()
		mark, got, abandoned := reclaimTestCursor(t, objects)
		if mark.IsZero() || got != next || abandoned {
			t.Fatalf("cursor next=%d marked=%s abandoned=%t, want next=%d", got, mark, abandoned, next)
		}
		for key, object := range objects.snapshot() {
			if strings.HasSuffix(key, "/cursor") {
				var cursor struct{ PageEnd int }
				require(t, json.Unmarshal(object.data, &cursor))
				if cursor.PageEnd != pageEnd {
					t.Fatalf("cursor intent end=%d, want %d", cursor.PageEnd, pageEnd)
				}
			}
		}
		if compactProofDone(objects) {
			t.Fatal("proof advanced across an unresolved journal interval")
		}
	}
	assertCounts := func(wantList, wantHead, wantDelete int64) {
		t.Helper()
		l, h, d := lists.Swap(0), heads.Swap(0), deletes.Swap(0)
		if l != wantList || h != wantHead || d != wantDelete {
			t.Fatalf("journal LIST/HEAD/DELETE=%d/%d/%d, want %d/%d/%d", l, h, d, wantList, wantHead, wantDelete)
		}
	}
	require(t, p.publishCompactCheckpoint(t.Context()))
	lists.Store(0)
	heads.Store(0)
	require(t, p.sweepRemoteProofs(t.Context()))
	assertCounts(1, 0, 0)
	objects.advanceRetentionTime(reclaimTestGrace)

	// Persist the intent and lose its reply, so no DELETE can be issued yet.
	setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, raw []byte, persist func()) {
		persist()
		if strings.HasSuffix(r.URL.Path, "/cursor") && bytes.Contains(raw, []byte(fmt.Sprintf(`"PageEnd":%d`, journalKeys))) {
			journalObjectError(w, 403, "AccessDenied")
		}
	})
	if err := p.sweepRemoteProofs(t.Context()); err == nil {
		t.Fatal("lost intent reply was accepted")
	}
	setCheckpointTestHook(objects, nil)
	assertCursor(0, journalKeys)
	assertCounts(1, 0, 0)
	restart()

	// An unsuccessful dispatch returns no credit even though the intent exists.
	fault.Store(loseBeforeDelete)
	if err := p.sweepRemoteProofs(t.Context()); err == nil {
		t.Fatal("dispatch lost before effect was reported complete")
	}
	assertCursor(0, journalKeys)
	assertCounts(2, 0, 1)
	if got := objects.proofDeleteKeys(); len(got) != 0 {
		t.Fatalf("a lost pre-dispatch response had an effect: %v", got)
	}

	// Leave key 2 in place, lose the DELETE reply, and cut the subsequent
	// absence read. No key earns credit until a fresh observation succeeds.
	missing := reclaimTestJournal(2)
	objects.mu.Lock()
	objects.deleteOmit = map[string]bool{missing: true}
	objects.mu.Unlock()
	fault.Store(loseAfterDelete)
	if err := p.sweepRemoteProofs(t.Context()); err == nil || !dispatched.Load() {
		t.Fatalf("missing absence observation after dispatch: %v", err)
	}
	assertCursor(0, journalKeys)
	assertCounts(2, 1, 1)
	fault.Store(normal)
	restart()

	// The resumed page can observe absences but cannot advance past key 2.
	// Lose the reply to its successful prefix CAS, then reopen again.
	setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, raw []byte, persist func()) {
		persist()
		if strings.HasSuffix(r.URL.Path, "/cursor") && bytes.Contains(raw, []byte(`"Next":1`)) {
			journalObjectError(w, 403, "AccessDenied")
		}
	})
	if err := p.sweepRemoteProofs(t.Context()); err == nil {
		t.Fatal("partial page was reported complete")
	}
	setCheckpointTestHook(objects, nil)
	assertCursor(1, journalKeys)
	assertCounts(2, 0, 1)
	if err := p.blockPublication.publisher.SetCatalogRetentionHold(t.Context(), compactTestPrefix, "late", prompart.CatalogHoldStatic, []string{missing}); err == nil {
		t.Fatal("closed proof page acquired a new static hold")
	}
	objects.mu.Lock()
	objects.deleteOmit = nil
	objects.mu.Unlock()
	restart()
	if got := retirementReplies(t, p.Reader()); !slices.Equal(got, before) {
		t.Fatal("partial proof sweep changed exact owner recovery")
	}
	drainCompactReclaim(t, objects, p, reclaimTestGrace)
	var attempts []string
	for _, key := range objects.proofDeleteKeys() {
		if strings.HasPrefix(key, prefix) {
			attempts = append(attempts, key)
		}
	}
	var want []string
	for i := uint64(1); i <= journalKeys; i++ {
		want = append(want, reclaimTestJournal(i))
	}
	want = append(want, missing, missing)
	if !slices.Equal(attempts, want) {
		t.Fatalf("resume did not retry exactly the unresolved journal group: %v", attempts)
	}
	for i := uint64(1); i <= journalKeys; i++ {
		if _, exists := objects.snapshot()[reclaimTestJournal(i)]; exists {
			t.Fatalf("journal group %d survived drain", i)
		}
	}
	if got := retirementReplies(t, p.Reader()); !slices.Equal(got, before) {
		t.Fatal("proof sweep changed exact HTTP statuses or bodies")
	}
	require(t, p.Close())
}

func TestPrometheusCompactProofAdvancesPWhileArchiveLags(t *testing.T) {
	t.Parallel()
	objects, cfg, _ := compactReclaimFixture(t, 2, false, compactReclaimTestOptions{inProcess: true})
	p := openJournalTestStore(t, cfg)
	require(t, p.publishCompactCheckpoint(t.Context()))
	first := p.journalLease.CheckpointFrontier().Base
	drainCompactReclaim(t, objects, p, reclaimTestGrace)
	appendIncrementTestBatch(t, p, 45, 0x4012000000000000)
	require(t, p.Close())
	objects.advanceRetentionTime(2 * time.Second)
	p = openJournalTestStore(t, cfg)
	before := retirementReplies(t, p.Reader())
	snapshot := objects.snapshot()
	want := compactReclaimKeys(snapshot, first.Through, 5, first)
	attempts := len(objects.proofDeleteKeys())
	require(t, p.publishCompactCheckpoint(t.Context()))
	second := p.journalLease.CheckpointFrontier().Base
	if second.Through != 5 || second.Catalog != first.Catalog || second.FirstLoose != first.FirstLoose {
		t.Fatalf("lagging coverage did not permit a higher P: first %+v, second %+v", first, second)
	}
	drainCompactReclaim(t, objects, p, reclaimTestGrace)
	got := objects.proofDeleteKeys()[attempts:]
	slices.Sort(got)
	if len(want) != 3 || !slices.Equal(got, want) {
		t.Fatalf("lagging rebase deleted %v, want %v", got, want)
	}
	require(t, p.Close())
	objects.advanceRetentionTime(2 * time.Second)
	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	if got := retirementReplies(t, p.Reader()); !slices.Equal(got, before) {
		t.Fatal("lagging rebase changed exact responses")
	}
	require(t, p.Close())
}

func TestPrometheusCompactProofRecoversUncertainReceipts(t *testing.T) {
	t.Parallel()
	objects, cfg, _ := compactReclaimFixture(t, 2, false)
	p := openJournalTestStore(t, cfg)
	setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, body []byte, persist func()) {
		if strings.HasSuffix(r.URL.Path, "/retention") && bytes.Contains(body, []byte(`"Committed":[`)) &&
			!bytes.Contains(body, []byte(`"Pending":`)) {
			journalObjectError(w, 403, "AccessDenied")
			return
		}
		persist()
	})
	if err := p.publishCompactCheckpoint(t.Context()); err == nil || !p.journalLease.CheckpointFrontier().Base.Compact {
		t.Fatalf("fixture did not stop after the owner CAS: %v", err)
	}
	setCheckpointTestHook(objects, nil)
	require(t, p.Close())
	objects.advanceRetentionTime(2 * time.Second)
	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
		persist()
		if strings.HasSuffix(r.URL.Path, "/cursor") {
			w.Header()["Date"] = nil
		}
	})
	if err := p.sweepRemoteProofs(t.Context()); err == nil {
		t.Fatal("sweep accepted an ambiguous activation clock")
	}
	setCheckpointTestHook(objects, nil)
	if got := objects.proofDeleteKeys(); len(got) != 0 {
		t.Fatalf("unconfirmed activation dispatched %v", got)
	}
	require(t, p.Close())
	objects.advanceRetentionTime(reclaimTestGrace)
	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	require(t, p.sweepRemoteProofs(t.Context()))
	mark, next, abandoned := reclaimTestCursor(t, objects)
	if !mark.Equal(objects.retentionTime()) || next != 0 || abandoned {
		t.Fatalf("activation did not take a fresh observation: %v %d %v", mark, next, abandoned)
	}
	objects.advanceRetentionTime(reclaimTestGrace - time.Second)
	require(t, p.sweepRemoteProofs(t.Context()))
	if got := objects.proofDeleteKeys(); len(got) != 0 {
		t.Fatalf("recovered activation skipped grace: %v", got)
	}
	objects.advanceRetentionTime(time.Second)
	drainCompactReclaim(t, objects, p, reclaimTestGrace)
	require(t, p.Close())
}
