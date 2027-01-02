package v2daemon

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/s3store"
)

// spec: A checksummed compact mirror commit reads 0 sample bodies while checking retained sample identities.
func TestPerfPrometheusCompactCopySampleVerification(t *testing.T) {
	source, cfg, _ := compactReclaimFixture(t, 2, false, compactReclaimTestOptions{inProcess: true})
	mirror, mirrorRead := compactLooseMirror(t, source, &cfg)
	setChecksumHeads := func(s *journalObjectTestServer, enabled bool) {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.checksumHeadPrefix = ""
		if enabled {
			s.checksumHeadPrefix = "prom-pub-v1/"
		}
		s.gets = nil
	}
	isSampleKey := func(key string) bool {
		path := strings.SplitN(key, "/", 4)
		return len(path) == 4 && path[2] == "data"
	}
	sampleGets := func(s *journalObjectTestServer) int {
		s.mu.Lock()
		defer s.mu.Unlock()
		n := 0
		for _, key := range s.gets {
			if isSampleKey(key) {
				n++
			}
		}
		return n
	}
	setChecksumHeads(source, true)
	setChecksumHeads(mirror, true)
	p := openJournalTestStore(t, cfg)
	t.Cleanup(func() { require(t, p.Close()) })
	publishCompactReclaimArchive(t, p, 3, 4)

	setChecksumHeads(source, true)
	setChecksumHeads(mirror, true)
	const attempt = "append"
	plan, err := p.reclaim.BeginCompactCatalogCopy(t.Context(), attempt)
	require(t, err)
	if got := sampleGets(source); got != 0 {
		t.Fatalf("Begin made %d sample body GETs", got)
	}
	origin, target := source.snapshot(), mirror.snapshot()
	var retainedKey, newKey string
	for _, obj := range plan.Objects {
		if _, exists := target[obj.Destination]; exists {
			if isSampleKey(obj.Destination) {
				retainedKey = obj.Destination
			}
			continue
		}
		mirror.replaceCatalogTestObject(obj.Destination, origin[obj.Source])
		if isSampleKey(obj.Destination) {
			newKey = obj.Destination
		}
	}
	if retainedKey == "" || newKey == "" {
		t.Fatal("copy plan needs both retained and new sample objects")
	}

	before := mirror.snapshot()
	primaryHold := source.snapshot()[compactLooseRegistry].data
	refuse := func(t *testing.T, key string, replacement journalObject, wantErr error) {
		t.Helper()
		mirror.replaceCatalogTestObject(key, replacement)
		t.Cleanup(func() { mirror.replaceCatalogTestObject(key, before[key]) })
		receipt, err := p.reclaim.CommitCompactCatalogCopy(t.Context(), attempt)
		if !errors.Is(err, wantErr) || receipt.Root != "" {
			t.Fatalf("commit returned %+v, %v", receipt, err)
		}
		if mirror.snapshot()[compactMirrorCurrent].etag != before[compactMirrorCurrent].etag ||
			!bytes.Equal(source.snapshot()[compactLooseRegistry].data, primaryHold) {
			t.Fatal("failed commit moved the destination or changed the source hold")
		}
	}
	altered := func(object journalObject) journalObject {
		object.data = bytes.Clone(object.data)
		object.data[len(object.data)-1] ^= 1
		digest := sha256.Sum256(object.data)
		object.checksum = base64.StdEncoding.EncodeToString(digest[:])
		return object
	}
	t.Run("retained checksum mismatch", func(t *testing.T) {
		refuse(t, retainedKey, altered(before[retainedKey]), prompart.ErrS3Corrupt)
	})
	t.Run("missing", func(t *testing.T) {
		refuse(t, newKey, journalObject{}, prompart.ErrS3Incomplete)
	})
	t.Run("resized", func(t *testing.T) {
		short := before[newKey]
		short.data = short.data[:len(short.data)-1]
		refuse(t, newKey, short, prompart.ErrS3Corrupt)
	})
	t.Run("same length", func(t *testing.T) {
		refuse(t, newKey, altered(before[newKey]), prompart.ErrS3Corrupt)
	})
	if got := sampleGets(mirror); got != 0 {
		t.Fatalf("refused checksummed commits made %d sample body GETs", got)
	}

	t.Run("fallback rejects altered bytes", func(t *testing.T) {
		setChecksumHeads(mirror, false)
		bad := altered(before[newKey])
		bad.checksum = before[newKey].checksum
		refuse(t, newKey, bad, prompart.ErrS3Corrupt)
		if got := sampleGets(mirror); got == 0 {
			t.Fatal("missing checksum did not trigger a body GET")
		}
	})

	setChecksumHeads(mirror, true)
	receipt, err := p.reclaim.CommitCompactCatalogCopy(t.Context(), attempt)
	require(t, err)
	if receipt.Root != plan.Root || receipt.Through != 4 ||
		receipt.ETag == before[compactMirrorCurrent].etag {
		t.Fatalf("wrong successor receipt: %+v", receipt)
	}
	if got := sampleGets(mirror); got != 0 {
		t.Fatalf("checksummed Commit made %d sample body GETs", got)
	}

	setChecksumHeads(mirror, false)
	retry, err := p.reclaim.CommitCompactCatalogCopy(t.Context(), attempt)
	require(t, err)
	if retry != receipt || sampleGets(mirror) == 0 {
		t.Fatalf("fallback did not verify the committed receipt: %+v", retry)
	}

	primary := cfg.BlockS3.Read
	primary.CatalogPrefix, primary.RequireManagedCompact = compactTestPrefix, true
	left, err := prompart.OpenS3Reader(t.Context(), primary, prompart.ReaderOptions{})
	require(t, err)
	t.Cleanup(func() { require(t, left.Close()) })
	right, err := prompart.OpenS3Reader(t.Context(), mirrorRead, prompart.ReaderOptions{})
	require(t, err)
	t.Cleanup(func() { require(t, right.Close()) })
	if !slices.Equal(retirementReplies(t, left), retirementReplies(t, right)) {
		t.Fatal("primary and mirror Select statuses or bodies differ")
	}
}

type compactFixtureTransport struct{ endpoint *url.URL }

func (f compactFixtureTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Host != "s3.us-east-1.amazonaws.com" {
		return nil, fmt.Errorf("unexpected S3 fixture host %q", r.URL.Host)
	}
	call := r.Clone(r.Context())
	call.URL.Scheme, call.URL.Host = f.endpoint.Scheme, f.endpoint.Host
	return http.DefaultTransport.RoundTrip(call)
}

func TestPrometheusCompactWriteETagReceipts(t *testing.T) {
	localAWS := func(config *s3store.Config) {
		t.Helper()
		endpoint, err := url.Parse(config.Endpoint)
		require(t, err)
		config.Endpoint = ""
		config.HTTPClient = &http.Client{Transport: compactFixtureTransport{endpoint}}
	}
	source, cfg, _ := compactReclaimFixture(t, 2, false, compactReclaimTestOptions{configure: func(cfg *PrometheusConfig) {
		localAWS(&cfg.JournalS3.Client)
		localAWS(&cfg.BlockS3.Read.Client)
	}})
	mirror, mirrorRead := compactLooseMirror(t, source, &cfg)
	localAWS(&mirrorRead.Client)
	cfg.reclaim.destination = &mirrorRead

	parts := func(prefix string) string {
		return "prom-pub-v1/" + hex.EncodeToString([]byte("prom-query-catalog-v1/"+prefix+"/generation/"))
	}
	primaryParts, mirrorParts := parts(compactTestPrefix), parts(mirrorRead.CatalogPrefix)
	for store, prefix := range map[*journalObjectTestServer]string{source: primaryParts, mirror: mirrorParts} {
		store.mu.Lock()
		store.md5ETags, store.checksumHeadPrefix = true, prefix
		store.mu.Unlock()
	}
	p := openJournalTestStore(t, cfg)
	publishCompactReclaimArchive(t, p, 3, 4)
	ownerPath := hex.EncodeToString([]byte(hex.EncodeToString(p.id[:]) + "/"))
	primaryScope, mirrorScope := primaryParts+ownerPath, mirrorParts+ownerPath
	// Older objects predate content-tag receipts. They still need checksum
	// HEADs. The freshly published generation should use the owner LIST.
	type requests struct{ list, head, get int }
	count := func(store *journalObjectTestServer, prefix string) requests {
		store.mu.Lock()
		defer store.mu.Unlock()
		n := requests{head: len(store.checksumHeads)}
		for _, key := range store.gets {
			if strings.HasPrefix(key, prefix) {
				n.get++
			}
		}
		for _, key := range store.lists {
			if key == prefix {
				n.list++
			}
		}
		store.lists, store.checksumHeads, store.gets = nil, nil, nil
		return n
	}
	count(source, primaryScope)
	require(t, p.reclaim.SyncCompactCatalog(t.Context()))
	if got := count(source, primaryScope); got != (requests{list: 1, head: 4}) {
		t.Fatalf("primary Sync payload requests (LIST, HEAD, GET) = %+v", got)
	}
	count(mirror, mirrorScope)
	mirrored, err := p.reclaim.CommitCompactCatalogCopy(t.Context(), "owner-sync-a")
	require(t, err)
	if got := count(mirror, mirrorScope); mirrored.Through != 4 || got != (requests{list: 1, head: 4}) {
		t.Fatalf("mirror commit receipt = %+v, payload requests = %+v", mirrored, got)
	}

	primary := cfg.BlockS3.Read
	primary.CatalogPrefix, primary.RequireManagedCompact = compactTestPrefix, true
	left, err := prompart.OpenS3Reader(t.Context(), primary, prompart.ReaderOptions{})
	require(t, err)
	t.Cleanup(func() { require(t, left.Close()) })
	right, err := prompart.OpenS3Reader(t.Context(), mirrorRead, prompart.ReaderOptions{})
	require(t, err)
	t.Cleanup(func() { require(t, right.Close()) })
	if !slices.Equal(retirementReplies(t, left), retirementReplies(t, right)) {
		t.Fatal("primary and mirror Select statuses or bodies differ after verified COPY")
	}
}
