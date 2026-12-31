package v2daemon

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/v2part"
	publicprom "github.com/go-graphite/go-carbon/prom"
)

type compactReclaimTestOptions struct {
	wrap          func(http.Handler) http.Handler
	configure     func(*PrometheusConfig)
	laterOffsetMS int64
}

func compactReclaimFixture(t *testing.T, covered uint64, sharded bool, options ...compactReclaimTestOptions) (*journalObjectTestServer, PrometheusConfig, prompart.IntakeCheckpointBase) {
	t.Helper()
	var laterOffsetMS int64
	var wrap []func(http.Handler) http.Handler
	if len(options) != 0 {
		laterOffsetMS = options[0].laterOffsetMS
		if options[0].wrap != nil {
			wrap = append(wrap, options[0].wrap)
		}
	}
	objects, cfg := compactCheckpointTestConfig(t, wrap...)
	if len(options) != 0 && options[0].configure != nil {
		options[0].configure(&cfg)
	}
	predecessorSettle := 2 * time.Second
	if sharded {
		setShardedReclaimTestTimeouts(&cfg)
		predecessorSettle = shardedReclaimTestSettle
	}
	now := time.Unix(1_800_000_000, 0).UTC()
	objects.mu.Lock()
	objects.serverTime = now
	objects.mu.Unlock()
	cfg.CompactCatalogPrefix = ""
	cfg.IntakeCheckpointIncrementalWrites = false
	writeIncrementTestSeal(t, cfg, 10, 1<<63)
	objects.advanceRetentionTime(2 * time.Second)
	var prior prompart.IntakeCheckpointBase
	if sharded {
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
	if sharded {
		p := openJournalTestStore(t, cfg)
		rejected, err := p.AppendPrometheusTyped(t.Context(), "one", incrementTestBatch(40, archiveTestStale),
			publicprom.AuxiliaryBatch{Metadata: []publicprom.MetricMetadata{{MetricFamilyName: "metric"}}}, now)
		require(t, rejected)
		require(t, err)
		require(t, p.Close())
	} else {
		writeIncrementTestSeal(t, cfg, 40, archiveTestStale)
	}
	objects.advanceRetentionTime(2 * time.Second)
	writeIncrementTestSeal(t, cfg, laterOffsetMS+20, 0x7ff800000000003a)
	objects.advanceRetentionTime(2 * time.Second)
	writeIncrementTestSeal(t, cfg, laterOffsetMS+50, 0x4014000000000000)
	objects.advanceRetentionTime(2 * time.Second)
	p := openJournalTestStore(t, cfg)
	publishCompactReclaimArchive(t, p, 1, covered)
	require(t, p.Close())
	objects.advanceRetentionTime(predecessorSettle)
	cfg.CompactCatalogPrefix = compactTestPrefix
	cfg.reclaim = &promRemoteReclaim{manual: true, budget: prompart.IntakeStockBudget{
		Bytes: 16 << 30, Keys: 1000, PublicationBytes: 1 << 30, PublicationKeys: 40,
		ReclamationBytes: 1 << 30, ReclamationKeys: 40,
	}}
	return objects, cfg, prior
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

func TestPrometheusCompactProofSweepBatch(t *testing.T) {
	objects, cfg, _ := compactReclaimFixture(t, 2, false)
	mirror, _ := compactLooseMirror(t, objects, &cfg)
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
			objects, cfg, prior := compactReclaimFixture(t, covered, false)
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
	objects, cfg, _ := compactReclaimFixture(t, 2, false)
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
	objects, cfg, _ := compactReclaimFixture(t, 2, false)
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
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.URL.Path = "/archive" + strings.TrimPrefix(r.URL.Path, "/mirror")
		mirror.ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	read := cfg.BlockS3.Read
	read.Bucket, read.BlockUploadsPrefix, read.CatalogPrefix, read.Client.Endpoint = "mirror", "", compactTestPrefix, server.URL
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
	objects, cfg, _ := compactReclaimFixture(t, 2, false)
	p := openJournalTestStore(t, cfg)
	before := retirementReplies(t, p.Reader())
	require(t, p.publishCompactCheckpoint(t.Context()))
	require(t, p.sweepRemoteProofs(t.Context()))
	objects.advanceRetentionTime(reclaimTestGrace)
	missing := reclaimTestJournal(2)
	objects.mu.Lock()
	objects.deleteOmit = map[string]bool{missing: true}
	objects.mu.Unlock()
	if err := p.sweepRemoteProofs(t.Context()); err == nil {
		t.Fatal("partial page was reported complete")
	}
	mark, next, abandoned := reclaimTestCursor(t, objects)
	if mark.IsZero() || next != 1 || abandoned {
		t.Fatalf("expected the verified contiguous prefix of one, got %v %d %v", mark, next, abandoned)
	}
	if err := p.blockPublication.publisher.SetCatalogRetentionHold(t.Context(), compactTestPrefix, "late", prompart.CatalogHoldStatic, []string{missing}); err == nil {
		t.Fatal("closed proof page acquired a new static hold")
	}
	require(t, p.Close())
	objects.advanceRetentionTime(2 * time.Second)
	objects.mu.Lock()
	objects.deleteOmit = nil
	objects.mu.Unlock()
	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	if got := retirementReplies(t, p.Reader()); !slices.Equal(got, before) {
		t.Fatal("partial proof sweep changed exact owner recovery")
	}
	drainCompactReclaim(t, objects, p, reclaimTestGrace)
	attempts := objects.proofDeleteKeys()
	if got := len(slices.DeleteFunc(slices.Clone(attempts), func(key string) bool { return key != missing })); got != 2 {
		t.Fatalf("resume did not retry exactly the unresolved journal group: %v", attempts)
	}
	for i := uint64(1); i <= 4; i++ {
		if _, exists := objects.snapshot()[reclaimTestJournal(i)]; exists {
			t.Fatalf("journal group %d survived drain", i)
		}
	}
	require(t, p.Close())
}

func TestPrometheusCompactProofAdvancesPWhileArchiveLags(t *testing.T) {
	t.Parallel()
	objects, cfg, _ := compactReclaimFixture(t, 2, false)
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
