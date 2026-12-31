package v2daemon

import (
	"bytes"
	"encoding/hex"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"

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
	publish := func() error {
		return p.reclaim.PublishCompactReplacement(ctx, filepath.Join(t.TempDir(), "merged"), plan, before.Base.Catalog)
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
	setCheckpointTestHook(source, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
		if r.URL.Path == "/archive/"+compactTestPointer {
			journalObjectError(w, http.StatusPreconditionFailed, "PreconditionFailed")
			return
		}
		persist()
	})
	if err := publish(); err == nil || !slices.Equal(want, replies(primary)) ||
		source.snapshot()[compactTestPointer].etag != old[compactTestPointer].etag {
		t.Fatal("staged replacement became visible after a refused pointer CAS")
	}
	setCheckpointTestHook(source, nil)
	crashRetirementOwner(t, source, p)
	p = openJournalTestStore(t, cfg)
	if p.journalLease.CheckpointFrontier().Base != before.Base {
		t.Fatal("restart after the refused CAS changed the checkpoint base")
	}
	require(t, publish())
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
		return p.reclaim.StageCompact(ctx, before, next, seal, nil, nil, full.image.SectionReader, nil)
	}
	if err := stage(); err == nil {
		t.Fatal("checkpoint rebind accepted before mirror verification")
	}
	require(t, p.reclaim.SyncCompactCatalog(ctx))
	require(t, stage())
	require(t, outbox.PutReboundCompactCheckpointBase(ctx, p.checkpointPrefix, compactTestPrefix, p.id, before.Base, next, image.SectionReader))
	require(t, p.reclaim.CommitCompactCheckpoint(ctx, before, next))
	if after := p.journalLease.CheckpointFrontier(); after.Base != next || after.Checkpoint != before.Checkpoint ||
		next.Catalog == before.Base.Catalog || !slices.Equal(want, replies(replica)) {
		t.Fatal("checkpoint or mirror did not switch at the same ordinal")
	}
	const catalog = "prom-query-catalog-v1/" + compactTestPrefix + "/"
	children := map[string]string{catalog + "root/" + hex.EncodeToString(before.Base.Catalog.Root[:]): "root"}
	generations := "prom-pub-v1/" + hex.EncodeToString([]byte(catalog+"generation/"))
	for key := range old {
		if strings.HasPrefix(key, generations) {
			children[key] = "payload"
		}
	}
	requireLoosePresent(t, source, old, children)
}
