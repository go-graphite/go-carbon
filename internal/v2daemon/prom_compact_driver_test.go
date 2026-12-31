package v2daemon

import (
	"bytes"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
)

func compactDriverFixture(t *testing.T) (source, mirror *journalObjectTestServer, fixture, public PrometheusConfig) {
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
	source, fixture, _ = compactReclaimFixture(t, 2, false, compactReclaimTestOptions{
		wrap: wrapMirror, laterOffsetMS: compactExpiryLiveMS,
	})
	mirror = cloneCompactLooseMirror(source)
	destination.Store(mirror)
	read := fixture.BlockS3.Read
	read.Bucket, read.BlockUploadsPrefix, read.CatalogPrefix = "mirror", "", "mirror-compact"
	read.RequireManagedCompact = true
	fixture.reclaim.destination = &read

	public = fixture
	public.RemoteRetention = prompart.S3RetentionReclaim
	public.RequireManagedCompact = true
	public.CompactMirror, public.CompactStock = &read, &fixture.reclaim.budget
	public.reclaim = nil
	return source, mirror, fixture, public
}

func TestPrometheusManagedCompactPublicStartup(t *testing.T) {
	source, mirror, fixture, public := compactDriverFixture(t)
	advance := func() {
		source.advanceRetentionTime(2 * time.Second)
		mirror.advanceRetentionTime(2 * time.Second)
	}
	refuse := func(t *testing.T, reason string) {
		t.Helper()
		p, err := OpenPrometheusStore(t.Context(), public)
		if p != nil {
			require(t, p.Close())
		}
		if err == nil || !strings.Contains(err.Error(), reason) {
			t.Fatalf("managed retention startup = %v, want %q", err, reason)
		}
		advance()
	}

	before := source.catalogTestDeleteCalls() + mirror.catalogTestDeleteCalls()
	refuse(t, "requires a ready enrollment")
	if got := source.catalogTestDeleteCalls() + mirror.catalogTestDeleteCalls(); got != before {
		t.Fatal("unenrolled startup issued a delete")
	}

	p := openJournalTestStore(t, fixture)
	require(t, p.Close())
	advance()
	for _, tc := range []struct {
		name, reason string
		server       *journalObjectTestServer
		inject       func(*journalObjectTestServer, bool)
	}{
		{"primary versioning suspended", "never-versioned bucket", source, func(s *journalObjectTestServer, b bool) {
			s.versioning = ""
			if b {
				s.versioning = "Suspended"
			}
		}},
		{"mirror versioned", "never-versioned bucket", mirror, func(s *journalObjectTestServer, b bool) {
			s.versioning = ""
			if b {
				s.versioning = "Enabled"
			}
		}},
		{"primary lifecycle", "without lifecycle rules", source, func(s *journalObjectTestServer, b bool) {
			s.lifecycle = ""
			if b {
				s.lifecycle = "<LifecycleConfiguration><Rule><ID>retain</ID><Status>Enabled</Status><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>"
			}
		}},
		{"mirror object lock", "without Object Lock", mirror, func(s *journalObjectTestServer, b bool) { s.objectLock = b }},
		{"primary ignores batch ETags", "did not reject a wrong per-object delete ETag", source, func(s *journalObjectTestServer, b bool) {
			s.ignoreDeleteETags = b
		}},
		{"mirror ignores conditional copy", "did not enforce If-None-Match", mirror, func(s *journalObjectTestServer, b bool) {
			s.ignoreCopyCondition = b
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			set := func(value bool) {
				tc.server.mu.Lock()
				defer tc.server.mu.Unlock()
				tc.inject(tc.server, value)
			}
			set(true)
			defer set(false)
			refuse(t, tc.reason)
		})
	}
	if len(source.proofDeleteKeys()) != 0 || len(mirror.proofDeleteKeys()) != 0 {
		t.Fatal("refused startup deleted a non-probe object")
	}
	before = source.catalogTestDeleteCalls() + mirror.catalogTestDeleteCalls()
	paused := fixture
	paused.reclaim = nil
	p = openJournalTestStore(t, paused)
	if p.reclaim != nil || p.catalogExpiry != nil {
		t.Fatal("default retention initialized a reclaimer")
	}
	require(t, p.Close())
	if got := source.catalogTestDeleteCalls() + mirror.catalogTestDeleteCalls(); got != before {
		t.Fatal("default retention deleted objects in an enrolled scope")
	}
}

func TestPrometheusManagedCompactClosureRestart(t *testing.T) {
	source, mirror, fixture, public := compactDriverFixture(t)
	closeAndAdvance := func(p *PrometheusStore) {
		t.Helper()
		require(t, p.Close())
		source.advanceRetentionTime(2 * time.Second)
		mirror.advanceRetentionTime(2 * time.Second)
	}
	closeAndAdvance(openJournalTestStore(t, fixture))
	p := openJournalTestStore(t, public)
	p.blockPublication.stop()
	want := retirementReplies(t, p.Reader())
	closeAndAdvance(p)
	for _, name := range []string{"compact-primary-closure", "compact-mirror-closure"} {
		_, err := os.Stat(filepath.Join(p.checkpoints, name))
		require(t, err)
	}

	prefix := "prom-pub-v1/" + hex.EncodeToString([]byte("prom-query-catalog-v1/"+public.CompactMirror.CatalogPrefix+"/generation/"))
	mirror.mu.Lock()
	mirror.checksumHeadPrefix = prefix
	mirror.mu.Unlock()
	payload := func(key string) bool {
		suffix, ok := strings.CutPrefix(key, prefix)
		_, kind, hasKind := strings.Cut(suffix, "/")
		return ok && hasKind && (strings.HasPrefix(kind, "data/") || strings.HasPrefix(kind, "index/"))
	}
	var checked string
	for _, cold := range []bool{false, true, false} {
		if cold {
			for _, name := range []string{"compact-primary-closure", "compact-mirror-closure"} {
				require(t, os.Remove(filepath.Join(p.checkpoints, name)))
			}
		}
		mirror.mu.Lock()
		mirror.gets, mirror.checksumHeads = nil, nil
		mirror.mu.Unlock()
		p = openJournalTestStore(t, public)
		p.blockPublication.stop()
		if got := retirementReplies(t, p.Reader()); !slices.Equal(got, want) {
			t.Fatalf("startup with receipt loss=%t changed HTTP replies", cold)
		}
		closeAndAdvance(p)
		mirror.mu.Lock()
		gets, heads := slices.Clone(mirror.gets), slices.Clone(mirror.checksumHeads)
		mirror.mu.Unlock()
		metadataGET := slices.ContainsFunc(gets, func(key string) bool { return strings.HasPrefix(key, prefix) })
		i := slices.IndexFunc(heads, payload)
		if slices.ContainsFunc(gets, payload) || metadataGET != cold || i < 0 {
			t.Fatalf("startup with receipt loss=%t: GET %v, HEAD %v", cold, gets, heads)
		}
		checked = heads[i]
	}

	require(t, os.Remove(filepath.Join(p.checkpoints, "compact-mirror-closure")))
	mirror.mu.Lock()
	delete(mirror.objects, checked)
	mirror.mu.Unlock()
	p, err := OpenPrometheusStore(t.Context(), public)
	if p != nil {
		require(t, p.Close())
	}
	if !errors.Is(err, prompart.ErrS3Incomplete) {
		t.Fatalf("startup without a receipt accepted a missing mirror archive object: %v", err)
	}
}

func TestPrometheusManagedCompactPublicDriver(t *testing.T) {
	source, mirror, fixture, public := compactDriverFixture(t)
	advance := func(d time.Duration) {
		source.advanceRetentionTime(d)
		mirror.advanceRetentionTime(d)
	}
	p := openJournalTestStore(t, fixture)
	appendIncrementTestBatch(t, p, compactExpiryLiveMS+45, 0x4018000000000000)
	require(t, p.Close())
	advance(2 * time.Second)
	p = openJournalTestStore(t, fixture)
	publishCompactReclaimArchive(t, p, 3, 4)
	require(t, p.publishCompactCheckpoint(t.Context()))
	want := retirementReplies(t, p.Reader())
	require(t, p.Close())
	advance(2 * time.Second)

	initial := source.snapshot()
	owner := fmt.Sprintf("%x", p.id)
	covered := retirementSourceKeys(initial, owner, 4)
	tail := retirementSourceKeys(initial, owner, 5)
	for key := range covered {
		delete(tail, key)
	}
	var proofs []string
	for key := range initial {
		if fullTestPriorKey(key, 5) {
			proofs = append(proofs, key)
		}
	}
	if len(covered) == 0 || len(tail) == 0 || len(proofs) < 5 {
		t.Fatalf("fixture is missing retirement evidence: %d loose, %d tail, %d proof keys", len(covered), len(tail), len(proofs))
	}

	copied := make(chan struct{})
	var once sync.Once
	setCheckpointTestHook(source, func(_ http.ResponseWriter, r *http.Request, raw []byte, persist func()) {
		persist()
		if r.URL.Path != "/archive/"+compactLooseRegistry {
			return
		}
		var receipt struct {
			Compact struct {
				Mirror prompart.CompactCatalogCopyReceipt
			}
		}
		if json.Unmarshal(raw, &receipt) == nil && receipt.Compact.Mirror.Through == 4 {
			once.Do(func() { close(copied) })
		}
	})
	defer setCheckpointTestHook(source, nil)
	p = openJournalTestStore(t, public)
	select {
	case <-copied:
	case <-time.After(5 * time.Second):
		t.Fatal("scheduled retention did not copy and verify the new mirror root")
	}
	p.blockPublication.stop()
	requireLoosePresent(t, source, initial, covered)
	beforeGrace := source.snapshot()
	for _, key := range proofs {
		if _, ok := beforeGrace[key]; !ok {
			t.Fatalf("proof %q disappeared before grace", key)
		}
	}

	// Step the same maintenance tick with server time advancing between
	// visits, without waiting for the production cadence or grace.
	for range 64 {
		registry := source.snapshot()[compactLooseRegistry].data
		if bytes.Contains(registry, []byte(`"LooseComplete":4`)) && !bytes.Contains(registry, []byte(`"Committed"`)) {
			break
		}
		advance(reclaimTestGrace)
		require(t, p.reclaimRemoteProofs(t.Context()))
	}
	remaining := source.snapshot()
	if state := remaining[compactLooseRegistry].data; !bytes.Contains(state, []byte(`"LooseComplete":4`)) || bytes.Contains(state, []byte(`"Committed"`)) {
		t.Fatalf("proof and loose cohorts did not finish: %s", state)
	}
	for key := range covered {
		if _, exists := remaining[key]; exists {
			t.Fatalf("covered loose object %q survived", key)
		}
	}
	for _, key := range proofs {
		if _, exists := remaining[key]; exists {
			t.Fatalf("covered journal or proof object %q survived", key)
		}
	}
	requireLoosePresent(t, source, initial, tail)
	if p.remoteRetentionWindow != 0 || p.journalLease.CheckpointFrontier().RetainedBeforeMS != 0 {
		t.Fatal("compact generation expiry ran with the window unset")
	}
	if got := retirementReplies(t, p.Reader()); !slices.Equal(got, want) {
		t.Fatal("read responses changed after Phase I and II retirement")
	}
	require(t, p.Close())
	advance(2 * time.Second)
	public.Path = t.TempDir()
	cold := openJournalTestStore(t, public)
	if got := retirementReplies(t, cold.Reader()); !slices.Equal(got, want) {
		t.Fatal("cold recovery changed read responses after Phase I and II retirement")
	}
	const end = compactExpiryLiveMS + 50
	seriesBeforeExpiry, err := cold.Reader().Select(t.Context(), prom.SelectRequest{Tenant: "one", Start: 10, End: end})
	require(t, err)
	if len(seriesBeforeExpiry) != 65 {
		t.Fatalf("cold recovery read %d series, want 65", len(seriesBeforeExpiry))
	}
	samples := []archiveBitSample{
		{10, 1 << 63}, {40, archiveTestStale}, {compactExpiryLiveMS + 20, 0x7ff800000000003a},
		{compactExpiryLiveMS + 45, 0x4018000000000000}, {end, 0x4014000000000000},
	}
	for _, series := range seriesBeforeExpiry {
		if len(series.Samples) != len(samples) {
			t.Fatalf("cold recovery samples = %v, want %v", series.Samples, samples)
		}
		for i, sample := range series.Samples {
			if sample.Timestamp != samples[i].ts || math.Float64bits(sample.Value) != samples[i].bits {
				t.Fatalf("wrong sample at %d: timestamp %d, bits %016x", i, sample.Timestamp, math.Float64bits(sample.Value))
			}
		}
	}
	// The same public owner can explicitly expire the first compact
	// generation. Its live suffix still comes back from the new checkpoint.
	require(t, cold.Close())
	advance(2 * time.Second)
	const cutoff = compactExpiryCutoff
	public.CompactExpiryWindow = source.retentionTime().Sub(time.UnixMilli(cutoff))
	expiring := openJournalTestStore(t, public)
	expiring.blockPublication.stop()
	require(t, expiring.reclaimRemoteProofs(t.Context()))
	if got := expiring.journalLease.CheckpointFrontier().RetainedBeforeMS; got != cutoff {
		t.Fatalf("explicit compact expiry cutoff = %d, want %d", got, cutoff)
	}
	expired, err := expiring.Reader().Select(t.Context(), prom.SelectRequest{Tenant: "one", Start: 10, End: 10})
	require(t, err)
	if len(expired) != 0 {
		t.Fatal("explicit compact expiry still serves the omitted generation")
	}
	retained, err := expiring.Reader().Select(t.Context(), prom.SelectRequest{Tenant: "one", Start: cutoff, End: end})
	require(t, err)
	if len(retained) != len(seriesBeforeExpiry) {
		t.Fatalf("compact expiry kept %d series, want %d", len(retained), len(seriesBeforeExpiry))
	}
	for i, series := range retained {
		if !slices.EqualFunc(series.Samples, seriesBeforeExpiry[i].Samples[2:], func(a, b prom.SelectSample) bool {
			return a.Timestamp == b.Timestamp && math.Float64bits(a.Value) == math.Float64bits(b.Value)
		}) {
			t.Fatalf("compact expiry changed the live suffix: %v", series.Samples)
		}
	}
}

func TestPrometheusScheduledCompactCopyPreservesTier(t *testing.T) {
	source, mirror, fixture, _ := compactDriverFixture(t)
	fixture.CompactDataStorageClass = types.StorageClassGlacierIr
	p := openJournalTestStore(t, fixture)
	publishCompactReclaimArchive(t, p, 3, 4)
	require(t, p.publishCompactCheckpoint(t.Context()))

	type reads struct{ gets, heads []string }
	type bucket struct {
		server *journalObjectTestServer
		prefix string
	}
	buckets := []bucket{
		{source, compactTestPrefix},
		{mirror, fixture.reclaim.destination.CatalogPrefix},
	}
	for i := range buckets {
		b := &buckets[i]
		b.prefix = "prom-pub-v1/" + hex.EncodeToString([]byte("prom-query-catalog-v1/"+b.prefix+"/generation/"))
		b.server.mu.Lock()
		b.server.checksumHeadPrefix = b.prefix
		b.server.gets = nil
		b.server.checksumHeads = nil
		b.server.mu.Unlock()
	}
	isSample := func(key, prefix string) bool {
		shard, ok := strings.CutPrefix(key, prefix)
		_, kind, hasKind := strings.Cut(shard, "/")
		return ok && hasKind && strings.HasPrefix(kind, "data/")
	}
	mirrorBeforeCopy := mirror.snapshot()
	copied := make(chan []reads, 1)
	var once sync.Once
	setCheckpointTestHook(source, func(_ http.ResponseWriter, r *http.Request, raw []byte, persist func()) {
		persist()
		if r.URL.Path != "/archive/"+compactLooseRegistry {
			return
		}
		var receipt struct {
			Compact struct {
				Mirror prompart.CompactCatalogCopyReceipt
			}
		}
		if json.Unmarshal(raw, &receipt) == nil && receipt.Compact.Mirror.Through == 4 {
			once.Do(func() {
				var observed []reads
				for _, b := range buckets {
					b.server.mu.Lock()
					observed = append(observed, reads{slices.Clone(b.server.gets), slices.Clone(b.server.checksumHeads)})
					b.server.mu.Unlock()
				}
				copied <- observed
			})
		}
	})
	t.Cleanup(func() { setCheckpointTestHook(source, nil) })
	// Start the same maintenance worker after fixture recovery, so its
	// receipt brackets the copy independently of startup and later sweeps.
	p.copyCompact = true
	p.startRemoteRetention()
	var observed []reads
	select {
	case observed = <-copied:
	case <-time.After(5 * time.Second):
		t.Fatal("scheduled retention did not copy and verify the new mirror root")
	}
	p.blockPublication.stop()
	for i, b := range buckets {
		for _, key := range observed[i].gets {
			if isSample(key, b.prefix) {
				t.Errorf("mirror verification fetched sample body %s", key)
			}
		}
		found := false
		for key := range b.server.snapshot() {
			if isSample(key, b.prefix) {
				found = true
				if !slices.Contains(observed[i].heads, key) {
					t.Errorf("mirror verification missed checksum HEAD for %s", key)
				}
			}
		}
		if !found {
			t.Fatal("fixture has no compact sample objects")
		}
	}
	var copiedSamples int
	for key, object := range mirror.snapshot() {
		if _, exists := mirrorBeforeCopy[key]; exists {
			continue
		}
		want := ""
		if isSample(key, buckets[1].prefix) {
			want = string(types.StorageClassGlacierIr)
			copiedSamples++
		}
		if object.storageClass != want {
			t.Errorf("mirror object %s storage class = %q, want %q", key, object.storageClass, want)
		}
	}
	if copiedSamples == 0 {
		t.Fatal("scheduled copy did not create any mirror sample objects")
	}
}
