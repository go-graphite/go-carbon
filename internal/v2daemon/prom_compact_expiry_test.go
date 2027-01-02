package v2daemon

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/go-graphite/go-carbon/carbonserver"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/s3store"
	"github.com/go-graphite/go-carbon/points"
	wire "github.com/go-graphite/go-carbon/prom"
)

const (
	compactExpiryLiveMS   = int64(3 * 24 * 60 * 60 * 1000)
	compactExpiryCutoff   = int64(2 * 24 * 60 * 60 * 1000)
	compactPrimaryCurrent = "prom-query-catalog-v1/" + compactTestPrefix + "/current"
)

type compactExpiryFixture struct {
	p              *PrometheusStore
	cfg            PrometheusConfig
	source, mirror *journalObjectTestServer
	mirrorRead     prompart.S3ReadConfig
	stale          string
}

func makeCompactExpiryFixture(t *testing.T, looseTail bool, class types.StorageClass, awsLists, coverage bool) compactExpiryFixture {
	t.Helper()
	source, cfg := compactCheckpointFixture(t, !awsLists)
	if awsLists {
		client := retirementListTestEndpoint(t, cfg.JournalS3.Client, nil)
		cfg.JournalS3.Client, cfg.BlockS3.Read.Client = client, client
	}
	source.mu.Lock()
	source.serverTime = time.Unix(1_800_000_000, 0).UTC()
	source.mu.Unlock()
	cfg.CompactCatalogPrefix = ""
	times := []int64{10, 40, compactExpiryLiveMS + 10, compactExpiryLiveMS + 20}
	if looseTail {
		times = append(times, compactExpiryLiveMS+30)
	}
	for _, ts := range times {
		// Close at each intended boundary. Sealing by row count can
		// coalesce adjacent writes while the previous seal is finishing.
		writer := openJournalTestStore(t, cfg)
		if !awsLists || ts != 40 {
			archiveTestWrite(t, writer, ts, 0x4014000000000000)
		} else {
			// Five archive blocks in one seal keep the logical frontier and
			// cutoff fixed while the expired generation needs a LIST page.
			name := string(prom.AppendValidatedName(nil, "one", "metric", nil))
			var samples []points.Point
			for i := int64(0); i < 5; i++ {
				samples = append(samples, points.Point{Timestamp: ts + i*(4*time.Hour).Milliseconds(), Value: 5})
			}
			rejected, err := writer.AppendPrometheus(t.Context(), "one", []prom.WriteSeries{{Name: name, Data: samples}})
			require(t, err)
			require(t, rejected)
		}
		require(t, writer.Close())
		source.advanceRetentionTime(2 * time.Second)
	}
	if class != "" {
		cfg.CompactCatalogPrefix = compactTestPrefix
		cfg.CompactDataStorageClass = class
	}
	p := openJournalTestStore(t, cfg)
	publishCompactReclaimArchive(t, p, 1, 2)
	publishCompactReclaimArchive(t, p, 3, 4)
	require(t, p.Close())
	source.advanceRetentionTime(2 * time.Second)
	cfg.CompactCatalogPrefix = compactTestPrefix
	cfg.reclaim = &promRemoteReclaim{manual: true, budget: prompart.IntakeStockBudget{
		Bytes: 16 << 30, Keys: 1000, PublicationBytes: 1 << 30, PublicationKeys: 40,
		ReclamationBytes: 1 << 30, ReclamationKeys: 40,
	}}
	mirror, mirrorRead := compactLooseMirror(t, source, &cfg)
	if awsLists {
		mirrorRead.Client.HTTPClient = nil
		mirrorRead.Client = retirementListTestEndpoint(t, mirrorRead.Client, nil)
		cfg.reclaim.destination = &mirrorRead
	}
	cfg.reclaim.expiryWindow = source.retentionTime().Sub(time.UnixMilli(compactExpiryCutoff))
	stale := t.TempDir()
	require(t, os.CopyFS(filepath.Join(stale, "prometheus"), os.DirFS(filepath.Join(cfg.Path, "prometheus"))))
	if class != "" {
		mirror.mu.Lock()
		mirror.lifecycle = `<LifecycleConfiguration><Rule><ID>expire</ID><Filter><Prefix>other/</Prefix></Filter><Status>Enabled</Status><Expiration><Days>30</Days></Expiration></Rule></LifecycleConfiguration>`
		mirror.mu.Unlock()
		unexpected, err := OpenPrometheusStore(t.Context(), cfg)
		if unexpected != nil {
			_ = unexpected.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "without lifecycle rules") {
			t.Fatalf("managed enrollment with expiration returned %v", err)
		}
		mirror.mu.Lock()
		mirror.lifecycle = ""
		mirror.mu.Unlock()
		source.advanceRetentionTime(2 * time.Second)
		mirror.advanceRetentionTime(2 * time.Second)
	}
	p = openJournalTestStore(t, cfg)
	t.Cleanup(func() { _ = p.Close() })
	x := compactExpiryFixture{p: p, cfg: cfg, source: source, mirror: mirror, mirrorRead: mirrorRead, stale: stale}
	if coverage {
		for i, endpoint := range []*journalObjectTestServer{source, mirror} {
			prefix := [2]string{compactTestPrefix, mirrorRead.CatalogPrefix}[i]
			endpoint.mu.Lock()
			endpoint.checksumHeadPrefix = fmt.Sprintf("prom-pub-v1/%x", "prom-query-catalog-v1/"+prefix+"/generation/")
			endpoint.mu.Unlock()
		}
	}
	if class != "" {
		// Enrollment needs an initial mirror. Recreate its immutable data
		// over HTTP to exercise the copy plan on an empty destination key.
		prefix := "prom-pub-v1/" + hex.EncodeToString([]byte("prom-query-catalog-v1/"+mirrorRead.CatalogPrefix+"/generation/"))
		mirror.mu.Lock()
		for key := range mirror.objects {
			if strings.HasPrefix(key, prefix) {
				delete(mirror.objects, key)
			}
		}
		mirror.mu.Unlock()
	}
	x.copy(t, "initial", class != "")
	x.checkStorageClasses(t, class)
	require(t, p.publishCompactCheckpoint(t.Context()))
	for range 64 {
		if !bytes.Contains(source.snapshot()[compactLooseRegistry].data, []byte(`"Committed"`)) {
			break
		}
		require(t, p.sweepRemoteProofs(t.Context()))
		x.advance(reclaimTestGrace)
	}
	state := source.snapshot()[compactLooseRegistry].data
	if !bytes.Contains(state, []byte(`"LooseComplete":4`)) || bytes.Contains(state, []byte(`"Committed"`)) {
		t.Fatalf("Phase I and II did not finish: %s", state)
	}
	// The grace advancement is for the preceding phases. Pin the exact
	// policy cutoff against the new authoritative time.
	p.remoteRetentionWindow = source.retentionTime().Sub(time.UnixMilli(compactExpiryCutoff))
	return x
}

func (x compactExpiryFixture) checkStorageClasses(t *testing.T, class types.StorageClass) {
	t.Helper()
	for _, bucket := range []struct {
		server *journalObjectTestServer
		prefix string
	}{{x.source, compactTestPrefix}, {x.mirror, x.mirrorRead.CatalogPrefix}} {
		prefix := "prom-pub-v1/" + hex.EncodeToString([]byte("prom-query-catalog-v1/"+bucket.prefix+"/generation/"))
		found := false
		for key, object := range bucket.server.snapshot() {
			want := ""
			kind := strings.SplitN(strings.TrimPrefix(key, prefix), "/", 3)
			if strings.HasPrefix(key, prefix) && len(kind) == 3 && kind[1] == "data" {
				want = string(class)
				found = true
			}
			if object.storageClass != want {
				t.Fatalf("object %s class = %q, want %q", key, object.storageClass, want)
			}
		}
		if !found {
			t.Fatal("fixture has no compact sample objects")
		}
	}
}

func (x compactExpiryFixture) advance(d time.Duration) {
	x.source.advanceRetentionTime(d)
	x.mirror.advanceRetentionTime(d)
}

func (x compactExpiryFixture) copy(t *testing.T, attempt string, upload bool) prompart.CompactCatalogCopy {
	t.Helper()
	plan, err := x.p.reclaim.BeginCompactCatalogCopy(t.Context(), attempt)
	require(t, err)
	if upload {
		client, err := s3store.NewClient(x.mirrorRead.Client)
		require(t, err)
		target, origin := x.mirror.snapshot(), x.source.snapshot()
		retried := false
		for _, object := range plan.Objects {
			if _, exists := target[object.Destination]; exists {
				continue
			}
			input := object.CopyObjectInput(x.cfg.BlockS3.Read.Bucket, x.mirrorRead.Bucket)
			_, err := client.CopyObject(t.Context(), input)
			require(t, err)
			got := x.mirror.snapshot()[object.Destination]
			want := origin[object.Source]
			if !bytes.Equal(got.data, want.data) || got.checksum != want.checksum || got.storageClass != string(object.StorageClass) {
				t.Fatalf("copy changed object content or class for %s", object.Destination)
			}
			if !retried && object.StorageClass != "" {
				input.StorageClass = ""
				_, err := client.CopyObject(t.Context(), input)
				var api smithy.APIError
				if !errors.As(err, &api) || api.ErrorCode() != "PreconditionFailed" {
					t.Fatalf("copy retried over an existing object: %v", err)
				}
				retried = true
			}
		}
	}
	receipt, err := x.p.reclaim.CommitCompactCatalogCopy(t.Context(), attempt)
	require(t, err)
	if receipt.Root != plan.Root || receipt.Through != plan.Through {
		t.Fatalf("wrong destination receipt: %+v for %+v", receipt, plan)
	}
	return plan
}

func (x compactExpiryFixture) sweep(t *testing.T) {
	t.Helper()
	require(t, x.p.catalogExpiry.Sweep(t.Context(), x.p.verifyRemoteRecoveryBase))
}

func (x compactExpiryFixture) stage(t *testing.T) prompart.CatalogExpiryPlan {
	t.Helper()
	p := x.p
	plan, err := p.catalogExpiry.PlanCompactCatalogExpiry(t.Context(), p.remoteRetentionWindow)
	require(t, err)
	if len(plan.Generations) != 1 || plan.Generations[0].First != 1 || plan.Generations[0].Last != 2 ||
		plan.RetainedBeforeMS != compactExpiryCutoff {
		t.Fatalf("cutoff %d selected %d generations", plan.RetainedBeforeMS, len(plan.Generations))
	}
	require(t, p.catalogExpiry.CommitCompactCatalogExpiry(t.Context(), plan, p.Reader()))
	return plan
}

func expiryGenerationKeys(objects map[string]journalObject, prefix, owner, manifest string) map[string]string {
	shard := "prom-query-catalog-v1/" + prefix + "/generation/" + owner + "/" + manifest
	path := "prom-pub-v1/" + hex.EncodeToString([]byte(shard)) + "/"
	out := make(map[string]string)
	for key := range objects {
		if suffix, ok := strings.CutPrefix(key, path); ok {
			kind, _, _ := strings.Cut(suffix, "/")
			out[key] = kind
		}
	}
	return out
}

func compactExpiryReplies(t *testing.T, r *prompart.Reader, tail bool) []sealRetirementReply {
	t.Helper()
	l := carbonserver.NewCarbonserverListener(nil)
	l.SetPromParts(r)
	require(t, l.Listen("127.0.0.1:0"))
	t.Cleanup(func() { require(t, l.Stop()) })
	end := compactExpiryLiveMS + 20
	if tail {
		end += 10
	}
	var out []sealRetirementReply
	for i, q := range []wire.SelectRequest{
		{Tenant: "one", Start: compactExpiryLiveMS, End: end},
		{Tenant: "one", Start: compactExpiryLiveMS, End: end, LabelsOnly: true},
		{Tenant: "none", Start: compactExpiryLiveMS, End: end},
		{Tenant: "one", Start: end, End: end - 1},
		{Tenant: "one", Start: 0, End: 50},
	} {
		req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, wire.SelectPath, bytes.NewReader(wire.EncodeSelectRequest(q)))
		req.Header.Set("X-Scope-OrgID", q.Tenant)
		got := httptest.NewRecorder()
		l.InProcessHandler().ServeHTTP(got, req)
		if got.Code != []int{200, 200, 200, 400, 200}[i] {
			_, err := r.Select(t.Context(), q)
			t.Fatalf("select %d: status %d, body %s, direct error: %v", i, got.Code, got.Body, err)
		}
		out = append(out, sealRetirementReply{got.Code, got.Body.String()})
	}
	return out
}

// spec: Managed compact expiry discovery reads 0 archive body bytes from the primary and mirror for an already verified generation.
func TestPerfPrometheusManagedCompactExpiryUsesCoverage(t *testing.T) {
	x := makeCompactExpiryFixture(t, true, "", true, true)
	before := compactExpiryReplies(t, x.p.Reader(), true)
	endpoints := [2]*journalObjectTestServer{x.source, x.mirror}
	for _, endpoint := range endpoints {
		endpoint.mu.Lock()
		endpoint.gets = nil
		endpoint.mu.Unlock()
	}
	plan, err := x.p.catalogExpiry.PlanCompactCatalogExpiry(t.Context(), x.p.remoteRetentionWindow)
	require(t, err)
	if len(plan.Generations) != 1 {
		t.Fatalf("expected one expiry generation, got %d", len(plan.Generations))
	}
	var bodyBytes [2]int
	for i, endpoint := range endpoints {
		endpoint.mu.Lock()
		for _, key := range endpoint.gets {
			if strings.HasPrefix(key, endpoint.checksumHeadPrefix) {
				bodyBytes[i] += len(endpoint.objects[key].data)
			}
		}
		endpoint.mu.Unlock()
	}
	if bodyBytes != [2]int{} {
		t.Fatalf("expiry discovery reread archive bytes on primary/mirror: %v", bodyBytes)
	}
	t.Logf("expiry discovery archive bodies primary/mirror: %v B", bodyBytes)
	require(t, x.p.catalogExpiry.CommitCompactCatalogExpiry(t.Context(), plan, x.p.Reader()))
	after := compactExpiryReplies(t, x.p.Reader(), true)
	if !slices.Equal(before[:4], after[:4]) || before[4] == after[4] {
		t.Fatal("expiry changed the HTTP bytes or statuses for retained data")
	}
}

func TestPrometheusManagedCompactExpiryRecoveryAndHolds(t *testing.T) {
	x := makeCompactExpiryFixture(t, true, types.StorageClassGlacierIr, true, false)
	p := x.p
	base := p.journalLease.CheckpointFrontier()
	hybrid := x.cfg.BlockS3.Read
	hybrid.CatalogPrefix, hybrid.RequireManagedCompact = compactTestPrefix, true
	old, err := prompart.OpenS3Reader(t.Context(), hybrid, prompart.ReaderOptions{})
	require(t, err)
	defer func() { require(t, old.Close()) }()
	original := compactExpiryReplies(t, old, true)
	originalCompact := compactExpiryReplies(t, p.Reader(), false)
	if got := compactExpiryReplies(t, p.Reader(), true); !slices.Equal(got, original) {
		t.Fatal("tiered primary changed HTTP replies from the local reader")
	}
	stalled, err := p.reclaim.BeginCompactCatalogCopy(t.Context(), "old-copy")
	require(t, err)
	publisher := p.blockPublication.publisher
	oldRoot := "prom-query-catalog-v1/" + compactTestPrefix + "/root/" + stalled.Root
	require(t, publisher.SetCatalogRetentionHold(t.Context(), compactTestPrefix, "rollback", prompart.CatalogHoldRollback, []string{oldRoot}))

	setCheckpointTestHook(x.source, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
		persist()
		if strings.HasSuffix(r.URL.Path, "/"+compactPrimaryCurrent) {
			journalObjectError(w, http.StatusForbidden, "AccessDenied") // Effect committed, reply lost.
		}
	})
	plan := x.stage(t)
	setCheckpointTestHook(x.source, nil)
	afterOmission := compactExpiryReplies(t, p.Reader(), true)
	afterCompact := compactExpiryReplies(t, p.Reader(), false)
	if !slices.Equal(original[:4], afterOmission[:4]) || !slices.Equal(originalCompact[:4], afterCompact[:4]) ||
		afterOmission[4] == original[4] {
		t.Fatal("omission changed retained replies or retained the expired range")
	}
	if got := compactExpiryReplies(t, old, true); !slices.Equal(got, original) {
		t.Fatal("the old hybrid snapshot changed within its lease")
	}
	extent := p.journalLease.CheckpointFrontier()
	if extent.Base != base.Base || extent.RetainedBeforeMS != compactExpiryCutoff {
		t.Fatalf("the policy did not commit independently of the recovery image: %+v", extent)
	}
	owner := fmt.Sprintf("%x", p.id)
	src, dst := x.source.snapshot(), x.mirror.snapshot()
	primary := expiryGenerationKeys(src, compactTestPrefix, owner, plan.Generations[0].Manifest)
	mirror := expiryGenerationKeys(dst, x.mirrorRead.CatalogPrefix, owner, plan.Generations[0].Manifest)
	tail := retirementSourceKeys(src, owner, 5)
	if len(primary) < 16 || len(primary) != len(mirror) || len(tail) == 0 {
		t.Fatalf("incomplete test inventory: primary %v, mirror %v, tail %v", primary, mirror, tail)
	}
	var expiryLists [2]atomic.Int64
	for i, endpoint := range []*journalObjectTestServer{x.source, x.mirror} {
		catalog := []string{compactTestPrefix, x.mirrorRead.CatalogPrefix}[i]
		scope := fmt.Sprintf("prom-pub-v1/%x", "prom-query-catalog-v1/"+catalog+"/generation/"+owner+"/")
		generation := scope + hex.EncodeToString([]byte(plan.Generations[0].Manifest))
		endpoint.mu.Lock()
		endpoint.listHook = func(_ http.ResponseWriter, r *http.Request) bool {
			q := r.URL.Query()
			if q.Get("prefix") == scope && strings.HasPrefix(q.Get("start-after"), generation) {
				expiryLists[i].Add(1)
			}
			return false
		}
		endpoint.mu.Unlock()
	}

	x.sweep(t)
	requireLoosePresent(t, x.source, src, primary)
	require(t, p.publishCompactCheckpoint(t.Context()))
	rebound := p.journalLease.CheckpointFrontier()
	if rebound.Base.Through != base.Base.Through || rebound.Base.Catalog.Through != base.Base.Catalog.Through ||
		rebound.Base.Link != base.Base.Link || rebound.Base.FirstLoose != base.Base.FirstLoose ||
		rebound.Base.Digest == base.Base.Digest || rebound.Base.Catalog == base.Base.Catalog ||
		rebound.Checkpoint != base.Checkpoint || rebound.Journal != base.Journal || rebound.Increment != base.Increment {
		t.Fatalf("same-boundary reanchor changed checkpoint state: before %+v after %+v", base, rebound)
	}
	again, err := p.reclaim.BeginCompactCatalogCopy(t.Context(), "old-copy")
	require(t, err)
	if again.Root != stalled.Root || !slices.Equal(again.Objects, stalled.Objects) {
		t.Fatal("retry changed the stalled copy identity")
	}
	_, err = p.reclaim.CommitCompactCatalogCopy(t.Context(), "old-copy")
	require(t, err)
	successor, err := p.reclaim.BeginCompactCatalogCopy(t.Context(), "expiry")
	require(t, err)
	var index string
	for _, obj := range successor.Objects {
		if strings.Contains(obj.Destination, "/index/") {
			index = obj.Destination
		}
		if strings.Contains(obj.Destination, "/root/") {
			x.mirror.replaceCatalogTestObject(obj.Destination, x.source.snapshot()[obj.Source])
		}
	}
	if index == "" {
		t.Fatal("no retained successor index to withhold")
	}
	x.mirror.replaceCatalogTestObject(index, journalObject{})
	oldDestination := dst[compactMirrorCurrent].etag
	if _, err := p.reclaim.CommitCompactCatalogCopy(t.Context(), "expiry"); err == nil ||
		x.mirror.snapshot()[compactMirrorCurrent].etag != oldDestination {
		t.Fatal("missing index advanced the destination pointer")
	}
	requireLoosePresent(t, x.source, src, primary)
	x.mirror.replaceCatalogTestObject(index, dst[index])

	// The predecessor image may be retired while the destination is
	// still on the old root. Phase III cannot mark the generation yet.
	for range 16 {
		require(t, p.sweepRemoteProofs(t.Context()))
		x.advance(reclaimTestGrace)
		if !bytes.Contains(x.source.snapshot()[compactLooseRegistry].data, []byte(`"Committed"`)) {
			break
		}
	}
	if bytes.Contains(x.source.snapshot()[compactLooseRegistry].data, []byte(`"Committed"`)) {
		t.Fatal("same-boundary predecessor image did not retire")
	}
	x.sweep(t)
	requireLoosePresent(t, x.source, src, primary)
	mirrorOld, err := prompart.OpenS3Reader(t.Context(), x.mirrorRead, prompart.ReaderOptions{})
	require(t, err)
	t.Cleanup(func() { require(t, mirrorOld.Close()) })
	oldCopyReplies := compactExpiryReplies(t, mirrorOld, false)
	if !slices.Equal(oldCopyReplies, originalCompact) {
		t.Fatal("tiered mirror changed HTTP replies from the local reader")
	}
	_, err = p.reclaim.CommitCompactCatalogCopy(t.Context(), "expiry")
	require(t, err)
	if got := compactExpiryReplies(t, mirrorOld, false); !slices.Equal(got, oldCopyReplies) {
		t.Fatal("the old destination snapshot changed within its lease")
	}
	require(t, publisher.SetCatalogRetentionHold(t.Context(), compactTestPrefix, "rollback", prompart.CatalogHoldRollback, nil))
	x.sweep(t)
	for key := range x.source.snapshot() {
		if strings.Contains(key, "/compact-expiry/") && strings.HasSuffix(key, "/mark") {
			t.Fatal("the old destination reader allowed a generation mark")
		}
	}
	if len(looseDeletes(x.source, primary)) != 0 || len(looseDeletes(x.mirror, mirror)) != 0 {
		t.Fatal("generation deletion crossed the old reader, copy or image")
	}
	x.advance(reclaimTestGrace + 10*time.Minute)
	x.sweep(t)
	x.advance(reclaimTestGrace - time.Second)
	x.sweep(t)
	if len(looseDeletes(x.source, primary)) != 0 {
		t.Fatal("expiry reused time spent waiting for hold release")
	}
	x.advance(time.Second)
	for range 32 {
		x.sweep(t)
		x.advance(reclaimTestGrace)
		if !bytes.Contains(x.source.snapshot()[compactLooseRegistry].data, []byte(`"Expiry"`)) {
			break
		}
	}
	for i, endpoint := range []*journalObjectTestServer{x.source, x.mirror} {
		if got := expiryLists[i].Load(); got != 5 {
			t.Fatalf("endpoint %d performed %d interval LISTs, want 5", i, got)
		}
		keys := []map[string]string{primary, mirror}[i]
		got := looseDeletes(endpoint, keys)
		if len(got) != len(keys) || keys[got[0]] != "manifest" {
			t.Fatalf("endpoint %d did not delete the exact closure manifest first: %v", i, got)
		}
		for key := range keys {
			if _, exists := endpoint.snapshot()[key]; exists {
				t.Fatalf("endpoint %d kept %s after verified absence", i, key)
			}
		}
	}
	requireLoosePresent(t, x.source, src, tail)
	if _, present := x.source.snapshot()[oldRoot]; !present {
		t.Fatal("root disappeared before its own mark")
	}

	x.source.mu.Lock()
	firstRead := len(x.source.gets)
	x.source.mu.Unlock()
	for i, config := range []prompart.S3ReadConfig{hybrid, x.mirrorRead} {
		reader, err := prompart.OpenS3Reader(t.Context(), config, prompart.ReaderOptions{})
		require(t, err)
		got := compactExpiryReplies(t, reader, i == 0)
		require(t, reader.Close())
		if !slices.Equal(got, [][]sealRetirementReply{afterOmission, afterCompact}[i]) {
			t.Fatalf("reader %d changed HTTP replies after physical expiry", i)
		}
	}
	require(t, p.Close())
	// The stale disk still has an expired archive. Replace its retained
	// archive and loose tail with bad local bytes to test authoritative repair.
	for _, dir := range []string{"archive", "parts"} {
		entry := promSequence("archive", 4)
		if dir == "parts" {
			entry = promSequence("seal", 5)
		}
		require(t, os.WriteFile(filepath.Join(x.stale, "prometheus", dir, entry, "seal.json"), []byte("stale"), 0600))
	}
	for i, path := range []string{x.stale, t.TempDir()} {
		x.advance(2 * time.Second)
		cfg := x.cfg
		cfg.Path, cfg.reclaim, cfg.RequireManagedCompact = path, nil, true
		writer := openJournalTestStore(t, cfg)
		if !slices.Equal(compactExpiryReplies(t, writer.Reader(), true), afterOmission) ||
			writer.journalLease.CheckpointFrontier() != rebound {
			t.Fatal("writer restored different replies, reintroduced history or changed its owner frontier")
		}
		if i == 1 {
			archiveTestWrite(t, writer, compactExpiryLiveMS+40, 0x4018000000000000)
			if got := writer.journalLease.CheckpointFrontier().Journal; got != rebound.Journal+1 {
				t.Fatalf("next acknowledged ordinal = %d, want %d", got, rebound.Journal+1)
			}
		}
		require(t, writer.Close())
	}
	x.source.mu.Lock()
	reads := slices.Clone(x.source.gets[firstRead:])
	x.source.mu.Unlock()
	for _, key := range reads {
		if _, expired := primary[key]; expired {
			t.Fatalf("recovery read a retired generation object: %s", key)
		}
	}
}

func TestPrometheusManagedCompactExpiryQuarantinesChangedGeneration(t *testing.T) {
	t.Parallel()
	x := makeCompactExpiryFixture(t, false, "", true, false)
	p := x.p
	before := p.journalLease.CheckpointFrontier().Base
	if before.Through != 4 || before.Catalog.Through != 4 {
		t.Fatalf("test requires its old image boundary slot to be retired: %+v", before)
	}
	plan := x.stage(t)
	require(t, p.publishCompactCheckpoint(t.Context()))
	x.copy(t, "expiry", true)
	for range 12 {
		require(t, p.sweepRemoteProofs(t.Context()))
		x.advance(reclaimTestGrace)
		if !bytes.Contains(x.source.snapshot()[compactLooseRegistry].data, []byte(`"Committed"`)) {
			break
		}
	}
	x.sweep(t)
	objects := x.source.snapshot()
	keys := expiryGenerationKeys(objects, compactTestPrefix, fmt.Sprintf("%x", p.id), plan.Generations[0].Manifest)
	var changed string
	for key, kind := range keys {
		if kind == "index" {
			changed = key
			break
		}
	}
	if changed == "" {
		t.Fatal("no expired index")
	}
	object := objects[changed]
	object.etag = `"changed-index"`
	objects[changed] = object
	x.source.replaceCatalogTestObject(changed, object)
	x.advance(reclaimTestGrace)
	if err := p.catalogExpiry.Sweep(t.Context(), p.verifyRemoteRecoveryBase); err == nil ||
		!strings.Contains(err.Error(), "object missing or replaced") {
		t.Fatalf("changed key was not quarantined: %v", err)
	}
	if got := looseDeletes(x.source, keys); len(got) != 0 {
		t.Fatalf("identity drift permitted deletion of %v", got)
	}
	requireLoosePresent(t, x.source, objects, keys)
	for key, object := range x.source.snapshot() {
		if strings.Contains(key, "/compact-expiry/") && strings.HasSuffix(key, "/cursor") {
			var cursor struct{ Abandoned bool }
			require(t, json.Unmarshal(object.data, &cursor))
			if cursor.Abandoned {
				x.sweep(t)
				x.sweep(t)
				if bytes.Contains(x.source.snapshot()[compactLooseRegistry].data, []byte(`"Expiry"`)) {
					t.Fatal("quarantine left the expiry batch stuck")
				}
				requireLoosePresent(t, x.source, objects, keys)
				oldRoot := fmt.Sprintf("prom-query-catalog-v1/%s/root/%x", compactTestPrefix, before.Catalog.Root)
				for range 28 {
					x.sweep(t)
					x.advance(reclaimTestGrace)
					if _, present := x.source.snapshot()[oldRoot]; !present {
						requireLoosePresent(t, x.source, objects, keys)
						return
					}
				}
				t.Fatal("obsolete root remained after its grace")
				return
			}
		}
	}
	t.Fatal("identity drift was not recorded durably")
}

// spec: Managed compact expiry replaces the compact root without absorbing 1 live checkpoint and 1 journal group.
func TestPerfPrometheusManagedCompactExpiryPreservesLiveSuffix(t *testing.T) {
	testPrometheusManagedCompactExpiryPreservesLiveSuffix(t, false)
}

func TestPrometheusManagedCompactExpiryRecoversReanchoredSuffix(t *testing.T) {
	t.Parallel()
	testPrometheusManagedCompactExpiryPreservesLiveSuffix(t, true)
}

func testPrometheusManagedCompactExpiryPreservesLiveSuffix(t *testing.T, retry bool) {
	t.Helper()
	x := makeCompactExpiryFixture(t, true, "", false, false)
	appendIncrementTestBatch(t, x.p, compactExpiryLiveMS+40, 0x4014000000000000)
	require(t, x.p.Close())
	x.advance(2 * time.Second)
	x.p = openJournalTestStore(t, x.cfg)
	x.p.remoteRetentionWindow = x.source.retentionTime().Sub(time.UnixMilli(compactExpiryCutoff))
	defer func() { require(t, x.p.Close()) }()
	archiveTestWrite(t, x.p, compactExpiryLiveMS+50, 0x4018000000000000)
	before := x.p.journalLease.CheckpointFrontier()
	if before.Base.Through != 5 || before.Base.Catalog.Through != 4 || before.Checkpoint != 6 ||
		before.Increment.Through != 6 || before.Journal != 7 {
		t.Fatalf("fixture has no live checkpoint and journal suffix: %+v", before)
	}
	if retry {
		x.stage(t)
		var refused atomic.Bool
		setCheckpointTestHook(x.source, func(w http.ResponseWriter, r *http.Request, body []byte, persist func()) {
			if strings.HasSuffix(r.URL.Path, "/"+compactLooseRegistry) && bytes.Contains(body, []byte(`"Predecessor"`)) && refused.CompareAndSwap(false, true) {
				journalObjectError(w, http.StatusForbidden, "AccessDenied")
				return
			}
			persist()
		})
		if err := x.p.publishCompactCheckpoint(t.Context()); err == nil || !refused.Load() {
			t.Fatalf("fixture did not cut the registry receipt after the owner reanchor: %v", err)
		}
		setCheckpointTestHook(x.source, nil)
		_ = x.p.expireManagedCompact(t.Context()) // This visit reports the conflict and reconciles the owner receipt.
	}
	require(t, x.p.expireManagedCompact(t.Context()))
	state := x.source.snapshot()[compactLooseRegistry].data
	if !bytes.Contains(state, []byte(`"Committed"`)) || bytes.Contains(state, []byte(`"Pending"`)) {
		t.Fatal("the replaced image did not acquire its durable retirement receipt")
	}
	after := x.p.journalLease.CheckpointFrontier()
	if after.Base.Through != before.Base.Through || after.Base.Link != before.Base.Link ||
		after.Base.Catalog.Through != before.Base.Catalog.Through || after.Base.Catalog.Root == before.Base.Catalog.Root ||
		after.Checkpoint != before.Checkpoint || after.Increment != before.Increment || after.Journal != before.Journal {
		t.Fatalf("expiry changed the live suffix: before %+v after %+v", before, after)
	}
	if retry {
		require(t, x.p.publishCompactCheckpoint(t.Context()))
		if got := x.p.journalLease.CheckpointFrontier(); got != after {
			t.Fatalf("expiry retry absorbed the live suffix: %+v", got)
		}
	}
}
