package v2daemon

import (
	"bytes"
	"encoding/hex"
	"errors"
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
)

const (
	compactLooseRegistry = "prom-query-catalog-v1/" + compactTestPrefix + "/retention"
	compactMirrorCurrent = "prom-query-catalog-v1/mirror-compact/current"
)

func cloneCompactLooseMirror(src *journalObjectTestServer) *journalObjectTestServer {
	mirror := &journalObjectTestServer{objects: make(map[string]journalObject), serverTime: src.retentionTime(), copyFrom: src}
	sourcePrefix := "prom-query-catalog-v1/" + compactTestPrefix + "/"
	destinationPrefix := "prom-query-catalog-v1/mirror-compact/"
	sourceParts := "prom-pub-v1/" + hex.EncodeToString([]byte(sourcePrefix))
	destinationParts := "prom-pub-v1/" + hex.EncodeToString([]byte(destinationPrefix))
	for key, object := range src.snapshot() {
		if suffix, ok := strings.CutPrefix(key, sourcePrefix); ok {
			key = destinationPrefix + suffix
		} else if suffix, ok := strings.CutPrefix(key, sourceParts); ok {
			key = destinationParts + suffix
		} else {
			continue
		}
		object.etag = `"mirror-` + strings.Trim(object.etag, `"`) + `"`
		mirror.objects[key] = object
	}
	return mirror
}

func compactLooseMirror(t *testing.T, src *journalObjectTestServer, cfg *PrometheusConfig) (*journalObjectTestServer, prompart.S3ReadConfig) {
	t.Helper()
	mirror := cloneCompactLooseMirror(src)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.URL.Path = "/archive" + strings.TrimPrefix(r.URL.Path, "/mirror")
		mirror.ServeHTTP(w, r)
	})
	read := cfg.BlockS3.Read
	if _, inProcess := read.Client.HTTPClient.(compactReclaimTestClient); inProcess {
		read.Client.HTTPClient = compactReclaimHTTPClient(handler)
	} else {
		server := httptest.NewServer(handler)
		t.Cleanup(server.Close)
		read.Client.Endpoint = server.URL
	}
	read.Bucket, read.BlockUploadsPrefix, read.CatalogPrefix = "mirror", "", "mirror-compact"
	read.RequireManagedCompact = true
	cfg.reclaim.destination = &read
	return mirror, read
}

func sweepCompactUntil(t *testing.T, p *PrometheusStore, ready func() bool) {
	t.Helper()
	for range 40 {
		if ready() {
			return
		}
		require(t, p.sweepRemoteProofs(t.Context()))
	}
	t.Fatal("compact sweep did not reach the expected cut")
}

func looseDeletes(s *journalObjectTestServer, keys map[string]string) []string {
	return slices.DeleteFunc(s.proofDeleteKeys(), func(key string) bool { return keys[key] == "" })
}

func requireLoosePresent(t *testing.T, s *journalObjectTestServer, initial map[string]journalObject, keys map[string]string) {
	t.Helper()
	current := s.snapshot()
	for key := range keys {
		object, ok := current[key]
		if !ok || object.etag != initial[key].etag || !bytes.Equal(object.data, initial[key].data) {
			t.Fatalf("canonical key changed or disappeared: %s", key)
		}
	}
}

func compactLooseMarkSince(s *journalObjectTestServer, since time.Time) bool {
	for key, obj := range s.snapshot() {
		if strings.HasSuffix(key, "/mark") && bytes.Contains(obj.data, []byte(`"PrimaryETag"`)) &&
			!obj.modified.Before(since) {
			return true
		}
	}
	return false
}

func compactProofDone(s *journalObjectTestServer) bool {
	return bytes.Contains(s.snapshot()[compactLooseRegistry].data, []byte(`"ProofDone":true`))
}

// spec: Retiring 2 compact-covered loose seals reissues only 1 unconfirmed slot delete and does not delete the loose suffix.
func TestPerfPrometheusCompactLooseSlotFirstAndRecovery(t *testing.T) {
	testPrometheusCompactLooseSlotFirstAndRecovery(t, false)
}

func TestPrometheusCompactLooseSlotFirstAndRecovery(t *testing.T) {
	t.Parallel()
	testPrometheusCompactLooseSlotFirstAndRecovery(t, true)
}

func testPrometheusCompactLooseSlotFirstAndRecovery(t *testing.T, reopen bool) {
	t.Helper()
	source, cfg, _ := compactReclaimFixture(t, 2, false, compactReclaimTestOptions{inProcess: true})
	mirror, mirrorRead := compactLooseMirror(t, source, &cfg)
	var stale string
	if reopen {
		stale = t.TempDir()
		require(t, os.CopyFS(filepath.Join(stale, "prometheus"), os.DirFS(filepath.Join(cfg.Path, "prometheus"))))
	}
	initial := source.snapshot()
	p := openJournalTestStore(t, cfg)
	owner := fmt.Sprintf("%x", p.id)
	covered := retirementSourceKeys(initial, owner, 2)
	all := retirementSourceKeys(initial, owner, 4)
	tail := make(map[string]string)
	for key, kind := range all {
		if covered[key] == "" {
			tail[key] = kind
		}
	}
	firstSlot := fmt.Sprintf("prom-pub-v1/committed-seals/blocks/%s/%020d", owner, 1)
	if len(covered) < 8 || len(tail) < 8 || covered[firstSlot] != "slot" {
		t.Fatalf("fixture has incomplete canonical closures, covered=%v tail=%v", covered, tail)
	}
	var fullReplies []sealRetirementReply
	if reopen {
		fullReplies = retirementReplies(t, p.Reader())
	}
	advance := func(d time.Duration) {
		source.advanceRetentionTime(d)
		mirror.advanceRetentionTime(d)
	}

	copyPlan, err := p.reclaim.BeginCompactCatalogCopy(t.Context(), "initial")
	require(t, err)
	if copyPlan.Through != 2 || len(copyPlan.Objects) < 5 {
		t.Fatalf("wrong copy closure: %+v", copyPlan)
	}
	require(t, p.publishCompactCheckpoint(t.Context()))
	base := p.journalLease.CheckpointFrontier().Base
	if base.Through != 4 || base.FirstLoose != 3 {
		t.Fatalf("fixture did not separate the checkpoint and loose boundaries: %+v", base)
	}
	for i := 0; !compactProofDone(source); i++ {
		if i == 16 {
			t.Fatal("phase I did not finish during the stalled copy")
		}
		require(t, p.sweepRemoteProofs(t.Context()))
		advance(reclaimTestGrace)
	}
	if len(looseDeletes(source, covered)) != 0 {
		t.Fatal("stalled copy permitted loose deletes after phase I")
	}
	requireLoosePresent(t, source, initial, all)
	receipt, err := p.reclaim.CommitCompactCatalogCopy(t.Context(), "initial")
	require(t, err)
	if receipt.Root != copyPlan.Root || receipt.Through != 2 {
		t.Fatalf("receipt did not bind the exact destination root: %+v", receipt)
	}
	again, err := p.reclaim.CommitCompactCatalogCopy(t.Context(), "initial")
	require(t, err)
	if again != receipt {
		t.Fatal("copy receipt changed on retry")
	}
	marked := source.retentionTime()
	sweepCompactUntil(t, p, func() bool { return compactLooseMarkSince(source, marked) })
	advance(reclaimTestGrace - time.Second)
	require(t, p.sweepRemoteProofs(t.Context()))
	if len(looseDeletes(source, covered)) != 0 {
		t.Fatal("loose delete before server-time grace")
	}
	advance(time.Second)

	// A lost slot delete must not dispatch its manifest or children.
	source.mu.Lock()
	source.deleteOmit = map[string]bool{firstSlot: true}
	source.mu.Unlock()
	if err := p.sweepRemoteProofs(t.Context()); err == nil {
		t.Fatal("an unconfirmed slot deletion was treated as successful")
	}
	if got := looseDeletes(source, covered); !slices.Equal(got, []string{firstSlot}) {
		t.Fatalf("children dispatched with an unconfirmed slot: %v", got)
	}
	requireLoosePresent(t, source, initial, covered)
	source.mu.Lock()
	source.deleteOmit = nil
	source.mu.Unlock()
	require(t, p.sweepRemoteProofs(t.Context()))
	if _, exists := source.snapshot()[firstSlot]; exists {
		t.Fatal("slot retry did not confirm absence")
	}

	// Re-verify the same mirror while the source cursor is mid-seal.
	// A changed pointer ETag invalidates the receipt even for the same root.
	mirrorPointer := mirror.snapshot()[compactMirrorCurrent]
	mirrorPointer.etag = `"same-root-new-etag"`
	mirror.replaceCatalogTestObject(compactMirrorCurrent, mirrorPointer)
	require(t, p.sweepRemoteProofs(t.Context()))
	if got := looseDeletes(source, covered); !slices.Equal(got, []string{firstSlot, firstSlot}) {
		t.Fatalf("changed destination ETag permitted more deletes: %v", got)
	}
	// A new pending hold invalidates the old grace but keeps verified progress.
	_, err = p.reclaim.BeginCompactCatalogCopy(t.Context(), "renew")
	require(t, err)
	renewed, err := p.reclaim.CommitCompactCatalogCopy(t.Context(), "renew")
	require(t, err)
	if renewed.Root != receipt.Root || renewed.ETag != mirrorPointer.etag {
		t.Fatalf("receipt did not verify the new destination ETag: %+v", renewed)
	}
	advance(time.Second)
	marked = source.retentionTime()
	sweepCompactUntil(t, p, func() bool { return compactLooseMarkSince(source, marked) })
	require(t, p.sweepRemoteProofs(t.Context()))
	if got := looseDeletes(source, covered); !slices.Equal(got, []string{firstSlot, firstSlot}) {
		t.Fatalf("re-mark reused the old grace or lost the confirmed slot: %v", got)
	}
	for range 32 {
		advance(reclaimTestGrace)
		require(t, p.sweepRemoteProofs(t.Context()))
		if len(slices.Compact(slices.Clone(looseDeletes(source, covered)))) == len(covered) {
			break
		}
	}
	current := source.snapshot()
	attempts := looseDeletes(source, all)
	for key := range covered {
		if _, exists := current[key]; exists {
			t.Fatalf("covered key still present: %s", key)
		}
	}
	if len(attempts) != len(covered)+1 {
		t.Fatalf("unexpected loose delete attempts: %v", attempts)
	}
	require(t, p.sweepRemoteProofs(t.Context()))
	if !bytes.Contains(source.snapshot()[compactLooseRegistry].data, []byte(`"LooseComplete":2`)) {
		t.Fatal("verified loose deletion did not advance contiguous completion")
	}
	requireLoosePresent(t, source, initial, tail)
	if len(looseDeletes(mirror, all)) != 0 {
		t.Fatal("source reclamation dispatched a destination DELETE")
	}
	if !reopen {
		return
	}
	publisher := p.blockPublication.publisher
	if err := publisher.SetCatalogRetentionHold(t.Context(), compactTestPrefix, "closed", prompart.CatalogHoldStatic, []string{firstSlot}); !errors.Is(err, prompart.ErrS3CatalogCoverage) {
		t.Fatalf("closed loose slot acquired a late hold: %v", err)
	}
	if err := publisher.PublishIntakeSeal(t.Context(), filepath.Join(p.parts, promSequence("seal", 1)), p.id, 1, 1, p.journalLease); !errors.Is(err, prompart.ErrIntakeFenced) {
		t.Fatalf("writer could republish a closed loose slot: %v", err)
	}
	hybrid := cfg.BlockS3.Read
	hybrid.CatalogPrefix, hybrid.RequireManagedCompact = compactTestPrefix, true
	r, err := prompart.OpenS3Reader(t.Context(), hybrid, prompart.ReaderOptions{})
	require(t, err)
	if !slices.Equal(retirementReplies(t, r), fullReplies) {
		t.Fatal("fresh hybrid responses changed after covered source deletion")
	}
	require(t, r.Close())
	primaryCompact := hybrid
	primaryCompact.BlockUploadsPrefix = ""
	r, err = prompart.OpenS3Reader(t.Context(), primaryCompact, prompart.ReaderOptions{})
	require(t, err)
	mr, err := prompart.OpenS3Reader(t.Context(), mirrorRead, prompart.ReaderOptions{})
	require(t, err)
	if !slices.Equal(retirementReplies(t, r), retirementReplies(t, mr)) {
		t.Fatal("independent compact-only destination replies differ")
	}
	require(t, r.Close())
	require(t, mr.Close())
	require(t, p.Close())
	for _, path := range []string{stale, t.TempDir()} {
		advance(2 * time.Second)
		cfg.Path, cfg.reclaim, cfg.RequireManagedCompact = path, nil, true
		p = openJournalTestStore(t, cfg)
		if !slices.Equal(retirementReplies(t, p.Reader()), fullReplies) ||
			p.journalLease.CheckpointFrontier().Base != base {
			t.Fatal("writer changed its responses or recovery base after loose deletion")
		}
		require(t, p.Close())
	}
}

func TestPrometheusCompactLooseRetainsChangedChild(t *testing.T) {
	t.Parallel()
	source, cfg, _ := compactReclaimFixture(t, 2, false)
	mirror, _ := compactLooseMirror(t, source, &cfg)
	p := openJournalTestStore(t, cfg)
	defer func() { require(t, p.Close()) }()
	_, err := p.reclaim.BeginCompactCatalogCopy(t.Context(), "initial")
	require(t, err)
	_, err = p.reclaim.CommitCompactCatalogCopy(t.Context(), "initial")
	require(t, err)
	initial := source.snapshot()
	keys := retirementSourceKeys(initial, fmt.Sprintf("%x", p.id), 1)
	var changed string
	for key, kind := range keys {
		if kind == "index" {
			changed = key
			break
		}
	}
	if changed == "" {
		t.Fatal("missing canonical index")
	}
	require(t, p.publishCompactCheckpoint(t.Context()))
	require(t, p.sweepRemoteProofs(t.Context()))
	source.advanceRetentionTime(reclaimTestGrace)
	mirror.advanceRetentionTime(reclaimTestGrace)
	for i := 0; i < 16 && !compactLooseMarkSince(source, time.Time{}); i++ {
		require(t, p.sweepRemoteProofs(t.Context()))
		if i == 1 {
			source.advanceRetentionTime(reclaimTestGrace)
			mirror.advanceRetentionTime(reclaimTestGrace)
		}
	}
	if !compactLooseMarkSince(source, time.Time{}) {
		t.Fatal("phase II never marked")
	}
	object := initial[changed]
	object.etag = `"replacement-index"`
	source.replaceCatalogTestObject(changed, object)
	initial[changed] = object
	for range 18 {
		source.advanceRetentionTime(reclaimTestGrace)
		mirror.advanceRetentionTime(reclaimTestGrace)
		if err := p.sweepRemoteProofs(t.Context()); err != nil {
			if !strings.Contains(err.Error(), "object missing or replaced") {
				t.Fatalf("wrong identity failure: %v", err)
			}
			if got := looseDeletes(source, keys); len(got) != 0 {
				t.Fatalf("a changed child permitted other keys in its seal to be deleted: %v", got)
			}
			requireLoosePresent(t, source, initial, keys)
			return
		}
	}
	t.Fatal("sweep never checked changed identity")
}

func TestPrometheusCompactLooseCopyRootLastAndOldReader(t *testing.T) {
	t.Parallel()
	source, cfg, _ := compactReclaimFixture(t, 2, false)
	mirror, mirrorRead := compactLooseMirror(t, source, &cfg)
	p := openJournalTestStore(t, cfg)
	defer func() { require(t, p.Close()) }()
	advance := func(d time.Duration) {
		source.advanceRetentionTime(d)
		mirror.advanceRetentionTime(d)
	}
	_, err := p.reclaim.BeginCompactCatalogCopy(t.Context(), "initial")
	require(t, err)
	_, err = p.reclaim.CommitCompactCatalogCopy(t.Context(), "initial")
	require(t, err)

	hybrid := cfg.BlockS3.Read
	hybrid.CatalogPrefix, hybrid.RequireManagedCompact = compactTestPrefix, true
	old, err := prompart.OpenS3Reader(t.Context(), hybrid, prompart.ReaderOptions{})
	require(t, err)
	t.Cleanup(func() { _ = old.Close() })
	want := retirementReplies(t, old)
	initial := source.snapshot()
	owner := fmt.Sprintf("%x", p.id)
	keys := retirementSourceKeys(initial, owner, 4)
	unproven := retirementSourceKeys(initial, owner, 2)
	for key := range unproven {
		delete(keys, key)
	}
	if len(keys) == 0 {
		t.Fatal("fixture has no loose tail")
	}
	require(t, os.RemoveAll(filepath.Join(p.archive.dir, promSequence("archive", 2))))

	path := buildCompactReclaimArchive(t, p, 3, 4)
	publish := func() error {
		return p.blockPublication.publisher.PublishCatalogArchive(t.Context(), compactTestPrefix, path,
			p.id, 3, 4, v2part.Digest{}, p.journalLease)
	}
	const primaryCurrent = "prom-query-catalog-v1/" + compactTestPrefix + "/current"
	setCheckpointTestHook(source, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
		if strings.Contains(r.URL.Path, "/data/") {
			journalObjectError(w, http.StatusForbidden, "AccessDenied")
			return
		}
		persist()
	})
	if err := publish(); err == nil {
		t.Fatal("incomplete publication unexpectedly succeeded")
	}
	state := source.snapshot()[compactLooseRegistry]
	if !bytes.Contains(state.data, []byte(`"Kind":"pending-publish"`)) ||
		source.snapshot()[primaryCurrent].etag != initial[primaryCurrent].etag {
		t.Fatal("missing publication hold or early primary pointer advance")
	}
	setCheckpointTestHook(source, nil)
	require(t, publish())
	if bytes.Contains(source.snapshot()[compactLooseRegistry].data, []byte(`"Kind":"pending-publish"`)) {
		t.Fatal("complete primary publication kept its staging hold")
	}
	// Losing the local archive must still permit verification of the exact
	// source pins authenticated by the managed primary root.
	require(t, os.RemoveAll(path))
	p.archive.compact.through.Store(4)
	require(t, p.publishCompactCheckpoint(t.Context()))
	if base := p.journalLease.CheckpointFrontier().Base; base.Through != 4 || base.FirstLoose != 5 {
		t.Fatalf("new archive did not advance the F boundary: %+v", base)
	}

	oldMirror := mirror.snapshot()[compactMirrorCurrent]
	copyPlan, err := p.reclaim.BeginCompactCatalogCopy(t.Context(), "append")
	require(t, err)
	existing := mirror.snapshot()
	published := source.snapshot()
	var missing prompart.CompactCatalogCopyObject
	for _, obj := range copyPlan.Objects {
		if _, ok := existing[obj.Destination]; ok {
			continue
		}
		if strings.Contains(obj.Destination, "/index/") && missing.Destination == "" {
			missing = obj
			continue
		}
		mirror.replaceCatalogTestObject(obj.Destination, published[obj.Source])
	}
	if missing.Destination == "" {
		t.Fatal("copy plan has no new index to withhold")
	}
	if _, err := p.reclaim.CommitCompactCatalogCopy(t.Context(), "append"); err == nil ||
		mirror.snapshot()[compactMirrorCurrent].etag != oldMirror.etag {
		t.Fatal("missing index advanced the destination pointer")
	}
	require(t, p.sweepRemoteProofs(t.Context()))
	requireLoosePresent(t, source, initial, keys)
	if !slices.Equal(retirementReplies(t, old), want) {
		t.Fatal("active old hybrid reader changed its responses")
	}
	mirror.replaceCatalogTestObject(missing.Destination, published[missing.Source])
	setCheckpointTestHook(mirror, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
		persist()
		if strings.HasSuffix(r.URL.Path, "/"+compactMirrorCurrent) {
			// Persist the pointer and return an error to force readback.
			journalObjectError(w, http.StatusForbidden, "AccessDenied")
		}
	})
	receipt, err := p.reclaim.CommitCompactCatalogCopy(t.Context(), "append")
	setCheckpointTestHook(mirror, nil)
	require(t, err)
	if receipt.Root != copyPlan.Root || receipt.Through != 4 || receipt.ETag == oldMirror.etag {
		t.Fatalf("destination did not commit the verified new closure: %+v", receipt)
	}
	require(t, p.sweepRemoteProofs(t.Context()))
	requireLoosePresent(t, source, initial, keys)
	require(t, old.Close())

	// The old hybrid reader's hold outlives its active lease. Phase I can
	// finish after one grace period, while that old reader still pins bytes.
	advance(reclaimTestGrace)
	sweepCompactUntil(t, p, func() bool { return compactProofDone(source) })
	requireLoosePresent(t, source, initial, keys)
	if got := looseDeletes(source, keys); len(got) != 0 {
		t.Fatalf("old reader permitted DELETE before its post-lease grace: %v", got)
	}
	for i := 0; i < 24 && len(looseDeletes(source, keys)) != len(keys); i++ {
		advance(reclaimTestGrace)
		require(t, p.sweepRemoteProofs(t.Context()))
	}
	for key := range keys {
		if _, ok := source.snapshot()[key]; ok {
			t.Fatalf("old snapshot expiry did not release %s", key)
		}
	}
	requireLoosePresent(t, source, initial, unproven)
	require(t, p.sweepRemoteProofs(t.Context()))
	if bytes.Contains(source.snapshot()[compactLooseRegistry].data, []byte(`"LooseComplete"`)) {
		t.Fatal("loose completion advanced across an unproven historical gap")
	}
	fresh, err := prompart.OpenS3Reader(t.Context(), mirrorRead, prompart.ReaderOptions{})
	require(t, err)
	defer func() { require(t, fresh.Close()) }()
	if !slices.Equal(retirementReplies(t, fresh), want) {
		t.Fatal("destination replies changed when the loose tail was removed")
	}
	const mirrorRegistry = "prom-query-catalog-v1/mirror-compact/retention"
	mirror.replaceCatalogTestObject(mirrorRegistry, journalObject{})
	mirrorRead.RequireManagedCompact = false
	if r, err := prompart.OpenS3Reader(t.Context(), mirrorRead, prompart.ReaderOptions{}); err == nil {
		require(t, r.Close())
		t.Fatal("missing registry allowed a destination catalog-only mount without a hold")
	}
}
