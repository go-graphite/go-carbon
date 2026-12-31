package v2daemon

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
)

func TestPrometheusCompactReplacement(t *testing.T) {
	ctx := t.Context()
	source, cfg, _ := compactReclaimFixture(t, 2, false, compactReclaimTestOptions{laterOffsetMS: 21})
	mirror, replica := compactLooseMirror(t, source, &cfg)
	p := openJournalTestStore(t, cfg)
	publishCompactReclaimArchive(t, p, 3, 4)
	require(t, p.reclaim.SyncCompactCatalog(ctx))
	require(t, p.publishCompactCheckpoint(ctx))
	var inputs []prompart.FloatArchiveInput
	for _, last := range []uint64{2, 4} {
		in, err := prompart.OpenFloatArchiveForMerge(ctx, filepath.Join(p.archive.dir, promSequence("archive", last)), p.id, last-1, last)
		require(t, err)
		inputs = append(inputs, in)
	}
	plan, err := prompart.PlanFloatArchiveCompaction(inputs, nil, 2*60*60*1000)
	require(t, err)
	before := p.journalLease.CheckpointFrontier()
	var mergedDir string
	publish := func() error {
		mergedDir = filepath.Join(t.TempDir(), "merged")
		return p.reclaim.PublishCompactReplacement(ctx, mergedDir, plan, before.Base.Catalog, nil)
	}
	if err := publish(); err == nil {
		t.Fatal("replacement accepted before loose proof completion")
	}
	for i := 0; ; i++ {
		state := source.snapshot()[compactLooseRegistry].data
		if bytes.Contains(state, []byte(`"LooseComplete":4`)) && !bytes.Contains(state, []byte(`"Committed":`)) {
			break
		}
		if i == 30 {
			t.Fatalf("loose closures did not complete: %s", state)
		}
		source.advanceRetentionTime(reclaimTestGrace)
		mirror.advanceRetentionTime(reclaimTestGrace)
		require(t, p.reclaim.SweepCompactProofs(ctx, p.verifyRemoteRecoveryBase))
	}
	primary := cfg.BlockS3.Read
	primary.CatalogPrefix, primary.RequireManagedCompact = compactTestPrefix, true
	replies := func(read prompart.S3ReadConfig) []sealRetirementReply {
		r, err := prompart.OpenS3Reader(ctx, read, prompart.ReaderOptions{})
		require(t, err)
		defer func() { require(t, r.Close()) }()
		return retirementReplies(t, r)
	}
	want := replies(primary)
	old := source.snapshot()
	const catalog = "prom-query-catalog-v1/" + compactTestPrefix + "/"
	generations := "prom-pub-v1/" + hex.EncodeToString([]byte(catalog+"generation/"))
	children := plan.Children()
	var merged prompart.CompactArchiveIdentity
	checkLocal := func(store *PrometheusStore) {
		t.Helper()
		if !slices.Equal(want, retirementReplies(t, store.Reader())) {
			t.Fatal("local restart changed HTTP responses")
		}
		views, err := store.Reader().PlanFloatExpiry(time.Unix(1_800_000_000, 0), func(string) time.Duration { return time.Hour })
		require(t, err)
		delete(views, prompart.FloatGeneration{First: 5, Last: 5})
		expected := children
		if merged.First != 0 {
			expected = []prompart.CompactArchiveIdentity{merged}
			raw, err := os.ReadFile(filepath.Join(store.archive.identityPath(merged), "seal.json"))
			require(t, err)
			if sha256.Sum256(raw) != merged.Manifest {
				t.Fatal("local path does not contain the exact merged manifest")
			}
		}
		if len(views) != len(expected) {
			t.Fatalf("mounted %d archive generations, want %d", len(views), len(expected))
		}
		for _, id := range expected {
			if len(views[prompart.FloatGeneration{First: id.First, Last: id.Last, Archive: true}]) == 0 {
				t.Fatalf("archive [%d,%d] is absent", id.First, id.Last)
			}
		}
	}
	restart := func(stage string, base prompart.IntakeCheckpointBase) {
		t.Helper()
		crashRetirementOwner(t, source, p)
		cold := cfg
		cold.Path = t.TempDir()
		p = openJournalTestStore(t, cold)
		checkLocal(p)
		if p.journalLease.CheckpointFrontier().Base != base {
			t.Fatal("cold restart changed the checkpoint base")
		}
		require(t, p.Close())
		source.advanceRetentionTime(2 * time.Second)
		p = openJournalTestStore(t, cfg)
		checkLocal(p)
		if p.journalLease.CheckpointFrontier().Base != base {
			t.Fatal("warm restart changed the checkpoint base")
		}
		t.Logf("%s: warm and cold restart selected exact coverage and identical HTTP replies", stage)
	}
	for _, cut := range []struct{ stage, refuse string }{
		{"payload hold", "/archive/" + generations},
		{"merged payload", "/archive/" + catalog + "root/"},
		{"immutable root", "/archive/" + compactTestPointer},
	} {
		setCheckpointTestHook(source, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
			if strings.HasPrefix(r.URL.Path, cut.refuse) {
				journalObjectError(w, http.StatusPreconditionFailed, "PreconditionFailed")
				return
			}
			persist()
		})
		if err := publish(); err == nil || source.snapshot()[compactTestPointer].etag != old[compactTestPointer].etag {
			t.Fatalf("%s: replacement published despite the refused write", cut.stage)
		}
		setCheckpointTestHook(source, nil)
		restart(cut.stage, before.Base)
	}
	require(t, appendJournalTestPoint(t, p, 4*promHeadHalfBlockMS, 0x4014000000000000))
	require(t, p.publishCompactCatalog(ctx))
	if source.snapshot()[compactTestPointer].etag != old[compactTestPointer].etag {
		t.Fatal("cascade ran with the setting off")
	}
	crashRetirementOwner(t, source, p)
	cfg.CompactCascade = true
	p = openJournalTestStore(t, cfg)
	before = p.journalLease.CheckpointFrontier()

	setCheckpointTestHook(source, func(w http.ResponseWriter, r *http.Request, body []byte, persist func()) {
		if strings.HasSuffix(r.URL.Path, "/retention") && !bytes.Contains(body, []byte(`"compact-publish-`)) &&
			source.snapshot()[compactTestPointer].etag != old[compactTestPointer].etag {
			journalObjectError(w, http.StatusForbidden, "AccessDenied")
			return
		}
		persist()
	})
	if err := p.publishCompactCatalog(ctx); err == nil || source.snapshot()[compactTestPointer].etag == old[compactTestPointer].etag {
		t.Fatalf("expected a committed pointer with its publication hold still pending: %v", err)
	}
	setCheckpointTestHook(source, nil)
	localMerge := mergedDir
	raw, err := os.ReadFile(filepath.Join(localMerge, "seal.json"))
	require(t, err)
	merged.First, merged.Last = plan.Ordinals()
	merged.Manifest = sha256.Sum256(raw)
	restart("primary pointer CAS before hold release", before.Base)
	require(t, publish())
	if !slices.Equal(want, replies(primary)) || !slices.Equal(want, replies(replica)) {
		t.Fatal("responses changed with a published primary and lagging mirror")
	}

	outbox := p.blockPublication.publisher
	next := before.Base
	next.Catalog, err = outbox.CompactCheckpointAnchor(ctx, compactTestPrefix, p.id)
	require(t, err)
	full, err := p.readWriterFullCheckpoint(ctx, before.Base)
	require(t, err)
	defer full.image.close()
	image, seal, err := p.rebindFullCheckpoint(ctx, full, next.Catalog)
	require(t, err)
	defer image.close()
	next.Digest = image.digest
	stage := func() error {
		return p.reclaim.StageCompact(ctx, p.journalLease.CheckpointFrontier(), next, seal, nil, nil, full.image.SectionReader, nil)
	}
	if err := stage(); err == nil {
		t.Fatal("checkpoint rebind accepted before mirror verification")
	}
	require(t, p.reclaim.SyncCompactCatalog(ctx))
	restart("mirror verification", before.Base)
	require(t, stage())
	restart("persisted cohort", before.Base)
	outbox = p.blockPublication.publisher
	require(t, outbox.PutReboundCompactCheckpointBase(ctx, p.checkpointPrefix, compactTestPrefix, p.id, before.Base, next, image.SectionReader))
	restart("rebound image", before.Base)
	require(t, stage()) // A new lease must stage the cohort under its own epoch.
	setCheckpointTestHook(source, func(w http.ResponseWriter, r *http.Request, body []byte, persist func()) {
		if strings.HasSuffix(r.URL.Path, "/retention") && bytes.Contains(body, []byte(`"Committed":[`)) &&
			!bytes.Contains(body, []byte(`"Pending":`)) {
			journalObjectError(w, http.StatusForbidden, "AccessDenied")
			return
		}
		persist()
	})
	commitBefore := p.journalLease.CheckpointFrontier()
	commitErr := p.reclaim.CommitCompactCheckpoint(ctx, commitBefore, next)
	if commitErr == nil {
		t.Fatal("expected to stop between owner CAS and its registry receipt")
	}
	setCheckpointTestHook(source, nil)
	if after := p.journalLease.CheckpointFrontier(); after.Base != next || after.Checkpoint != commitBefore.Checkpoint ||
		next.Catalog == before.Base.Catalog || !slices.Equal(want, replies(replica)) {
		t.Fatalf("checkpoint or mirror did not switch at the same ordinal: %v", commitErr)
	}
	restart("owner CAS before registry receipt", next)
	require(t, p.publishCompactCatalog(ctx))
	for _, id := range children {
		_, err := os.Stat(filepath.Join(p.archive.dir, promSequence("archive", id.Last), "seal.json"))
		require(t, err)
	}
	objects := map[string]string{catalog + "root/" + hex.EncodeToString(before.Base.Catalog.Root[:]): "root"}
	for key := range old {
		if strings.HasPrefix(key, generations) {
			objects[key] = "payload"
		}
	}
	requireLoosePresent(t, source, old, objects)
}
