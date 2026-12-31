package v2daemon

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
)

func TestPrometheusCompactCheckpointIncrementalVerification(t *testing.T) {
	objects, cfg, _ := compactReclaimFixture(t, 2, false)
	prefix := "prom-pub-v1/" + hex.EncodeToString([]byte("prom-query-catalog-v1/"+compactTestPrefix+"/generation/"))
	objects.mu.Lock()
	objects.checksumHeadPrefix = prefix
	objects.mu.Unlock()

	p := openJournalTestStore(t, cfg)
	prior := make(map[string]journalObject)
	var indexKey string
	for key, object := range objects.snapshot() {
		if strings.HasPrefix(key, prefix) {
			prior[key] = object
			if strings.Contains(key, "/index/") {
				indexKey = key
			}
		}
	}
	if len(prior) != 4 || indexKey == "" {
		t.Fatalf("expected a single archive closure, got %d objects", len(prior))
	}
	resetReads := func() {
		objects.mu.Lock()
		defer objects.mu.Unlock()
		objects.gets, objects.checksumHeads = nil, nil
	}
	requests := func() (gets, heads []string) {
		objects.mu.Lock()
		defer objects.mu.Unlock()
		return slices.Clone(objects.gets), slices.Clone(objects.checksumHeads)
	}
	requireCheckedArchives := func() {
		t.Helper()
		gets, heads := requests()
		for key := range objects.snapshot() {
			if !strings.HasPrefix(key, prefix) {
				continue
			}
			if slices.Contains(gets, key) || !slices.Contains(heads, key) {
				t.Fatalf("checkpoint did not use a live checksum check for %s", key)
			}
		}
	}
	resetReads()
	require(t, p.publishCompactCheckpoint(t.Context()))
	requireCheckedArchives()

	// Reclaim still verifies the actual bytes, including corruption behind
	// unchanged checksum metadata, before it dispatches a DELETE.
	require(t, p.sweepRemoteProofs(t.Context()))
	objects.advanceRetentionTime(reclaimTestGrace)
	original := prior[indexKey]
	damaged := original
	damaged.data = bytes.Clone(original.data)
	damaged.data[len(damaged.data)-1] ^= 1
	calls := objects.catalogTestDeleteCalls()
	objects.replaceCatalogTestObject(indexKey, damaged)
	if err := p.sweepRemoteProofs(t.Context()); !errors.Is(err, prompart.ErrS3Corrupt) {
		t.Fatalf("reclaim did not detect corrupt archive bytes: %v", err)
	}
	if objects.catalogTestDeleteCalls() != calls {
		t.Fatal("reclaim dispatched a DELETE with a corrupt archive")
	}
	objects.replaceCatalogTestObject(indexKey, original)

	publishCompactReclaimArchive(t, p, 3, 4)
	frontier := p.journalLease.CheckpointFrontier()
	replaced := damaged
	digest := sha256.Sum256(replaced.data)
	replaced.checksum = base64.StdEncoding.EncodeToString(digest[:])
	for _, fault := range []struct {
		name   string
		object journalObject
		want   error
	}{
		{"missing", journalObject{}, prompart.ErrS3Incomplete},
		{"same-length replacement", replaced, prompart.ErrS3Corrupt},
	} {
		t.Run(fault.name, func(t *testing.T) {
			objects.replaceCatalogTestObject(indexKey, fault.object)
			defer objects.replaceCatalogTestObject(indexKey, original)
			if err := p.publishCompactCheckpoint(t.Context()); !errors.Is(err, fault.want) {
				t.Fatalf("checkpoint accepted %s archive index: %v", fault.name, err)
			}
			if got := p.journalLease.CheckpointFrontier(); got != frontier {
				t.Fatalf("failed verification advanced the owner: before %+v, after %+v", frontier, got)
			}
		})
	}
	resetReads()
	require(t, p.publishCompactCheckpoint(t.Context()))
	if got := p.journalLease.CheckpointFrontier().Base; got.Catalog.Through != 4 || got == frontier.Base {
		t.Fatalf("incremental checkpoint did not commit: %+v", got)
	}
	// The new archive was parsed before publishing its root. The rebase
	// must check both generations, without opening their bodies again.
	requireCheckedArchives()

	for _, cold := range []bool{false, true} {
		require(t, p.Close())
		objects.advanceRetentionTime(2 * time.Second)
		if cold {
			cfg.Path = t.TempDir()
		}
		resetReads()
		p = openJournalTestStore(t, cfg)
		gets, heads := requests()
		for key := range prior {
			_, object, _ := strings.Cut(strings.TrimPrefix(key, prefix), "/")
			isPayload := strings.HasPrefix(object, "index/") || strings.HasPrefix(object, "data/")
			gotBody, gotChecksum := slices.Contains(gets, key), slices.Contains(heads, key)
			// A new store still downloads the archive it materializes.
			if cold && !gotBody || isPayload && (!gotChecksum || gotBody != cold) {
				t.Fatalf("restart with an empty store=%t: GET %v, checksum HEAD %v for %s", cold, gotBody, gotChecksum, key)
			}
		}
	}
}
