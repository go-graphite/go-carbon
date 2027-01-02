package v2daemon

import (
	"bytes"
	"errors"
	"net/http"
	"path"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
)

// spec: An unfinished two-seal compact archive makes 0 changes to the mirror inventory before its replacement is finalized.
func TestPerfPrometheusCompactFinalMirror(t *testing.T) {
	testPrometheusCompactFinalMirror(t, false)
}

func TestPrometheusCompactFinalMirrorRecovery(t *testing.T) {
	testPrometheusCompactFinalMirror(t, true)
}

func testPrometheusCompactFinalMirror(t *testing.T, recoverMirror bool) {
	t.Helper()
	ctx := t.Context()
	source, mirror, cfg := compactReclaimMirrorFixture(t, 21)
	cfg.CompactCascade = true
	p := openJournalTestStore(t, cfg)
	defer func() { require(t, p.Close()) }()
	publishCompactReclaimArchive(t, p, 3, 4)
	old := mirror.snapshot()
	require(t, p.reclaim.SyncCompactCatalog(ctx))
	current := mirror.snapshot()
	if len(current) != len(old) {
		t.Fatal("unfinished archive advanced the mirror")
	}
	for key, object := range old {
		if got, ok := current[key]; !ok || got.etag != object.etag {
			t.Fatalf("unfinished archive changed mirror object %q", key)
		}
	}
	if !recoverMirror {
		return
	}
	require(t, p.publishCompactCheckpoint(ctx))
	for range 10 {
		source.advanceRetentionTime(reclaimTestGrace)
		mirror.advanceRetentionTime(reclaimTestGrace)
		require(t, p.reclaim.SweepCompactProofs(ctx, p.verifyRemoteRecoveryBase))
		if compactProofDone(source) {
			break
		}
	}
	state := source.snapshot()[compactLooseRegistry].data
	if !compactProofDone(source) || bytes.Contains(state, []byte(`"LooseComplete":4`)) {
		t.Fatalf("expected journal proofs complete and loose seals held: %s", state)
	}
	want := retirementReplies(t, p.Reader())
	require(t, appendJournalTestPoint(t, p, 4*promHeadHalfBlockMS, 0x4014000000000000))
	require(t, p.Close())
	source.advanceRetentionTime(2 * time.Second)
	p = openJournalTestStore(t, cfg)
	work, err := p.reclaim.CompactReplacementWork(ctx)
	require(t, err)
	if len(work.Inputs) != 2 {
		t.Fatalf("want two mergeable archive inputs, work=%+v registry=%s", work, source.snapshot()[compactLooseRegistry].data)
	}
	setCheckpointTestHook(mirror, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
		if strings.HasSuffix(r.URL.Path, compactMirrorCurrent) {
			journalObjectError(w, http.StatusForbidden, "AccessDenied")
			return
		}
		persist()
	})
	if err := p.publishCompactCatalog(ctx); err == nil {
		t.Fatal("expected mirror CAS refusal")
	}
	setCheckpointTestHook(mirror, nil)
	if mirror.snapshot()[compactMirrorCurrent].etag != old[compactMirrorCurrent].etag {
		t.Fatal("refused CAS advanced the mirror")
	}
	crashRetirementOwner(t, source, p)
	p = openJournalTestStore(t, cfg)
	require(t, p.publishCompactCatalog(ctx))
	if mirror.snapshot()[compactMirrorCurrent].etag == old[compactMirrorCurrent].etag {
		t.Fatal("retry did not publish the final mirror root")
	}
	if !slices.Equal(want, retirementReplies(t, p.Reader())) {
		t.Fatal("recovered merge changed Select statuses or bodies")
	}
	for i := 0; !bytes.Contains(source.snapshot()[compactLooseRegistry].data, []byte(`"LooseComplete":4`)); i++ {
		if i == 20 {
			t.Fatal("loose seals did not retire after mirror verification and grace")
		}
		source.advanceRetentionTime(reclaimTestGrace)
		mirror.advanceRetentionTime(reclaimTestGrace)
		require(t, p.reclaim.SweepCompactProofs(ctx, p.verifyRemoteRecoveryBase))
	}
	plan, err := p.reclaim.BeginCompactCatalogCopy(ctx, "renew")
	require(t, err)
	if len(plan.Objects) != 1 || !strings.HasSuffix(plan.Objects[0].Destination, "/root/"+plan.Root) {
		t.Fatalf("receipt renewal planned retained payloads: %+v", plan.Objects)
	}
	for key, object := range mirror.snapshot() {
		if _, existed := old[key]; !existed && path.Base(path.Dir(key)) == "data" {
			mirror.replaceCatalogTestObject(key, journalObject{})
			if _, err := p.reclaim.CommitCompactCatalogCopy(ctx, "renew"); !errors.Is(err, prompart.ErrS3Incomplete) {
				t.Fatalf("renewal accepted missing retained payload: %v", err)
			}
			mirror.replaceCatalogTestObject(key, object)
			_, err := p.reclaim.CommitCompactCatalogCopy(ctx, "renew")
			require(t, err)
			return
		}
	}
	t.Fatal("verified mirror has no sample payload")
}
