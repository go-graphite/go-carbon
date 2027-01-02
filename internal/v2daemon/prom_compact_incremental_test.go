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

// spec: A repeated compact checkpoint verifies all 4 retained archive objects by checksum with 0 archive body GETs.
func TestPerfPrometheusCompactCheckpointIncrementalVerification(t *testing.T) {
	objects, cfg, _ := compactReclaimFixture(t, 2, false, compactReclaimTestOptions{inProcess: true})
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

func TestPrometheusCompactProofCaptureRestart(t *testing.T) {
	objects, cfg, _ := compactReclaimFixture(t, 2, false)
	objects.mu.Lock()
	objects.checksumHeadPrefix = "prom-"
	objects.mu.Unlock()

	writeIncrementTestSeal(t, cfg, 60, 0x4018000000000000)
	objects.advanceRetentionTime(2 * time.Second)
	writeIncrementTestSeal(t, cfg, 70, 0x401c000000000000)
	objects.advanceRetentionTime(2 * time.Second)
	p := openJournalTestStore(t, cfg)
	p.blockPublication.stop()
	frontier := p.journalLease.CheckpointFrontier()
	catalog := p.archive.compact
	require(t, p.advanceCompactPreparation(t.Context(), frontier, catalog.committed, nil))
	before := retirementReplies(t, p.Reader())

	// The first new group is not the independent base-boundary audit at 6.
	// An unrelated same-size rewrite can only be caught by its journal pin.
	key := reclaimTestJournal(5)
	original := objects.snapshot()[key]
	damaged := original
	damaged.data = bytes.Clone(original.data)
	damaged.data[len(damaged.data)-1] ^= 1
	digest := sha256.Sum256(damaged.data)
	damaged.etag = `"rewritten-journal"`
	damaged.checksum = base64.StdEncoding.EncodeToString(digest[:])
	objects.replaceCatalogTestObject(key, damaged)
	if err := p.publishCompactCheckpoint(t.Context()); !errors.Is(err, prompart.ErrS3Corrupt) {
		t.Fatalf("capture accepted a rewritten journal group: %v", err)
	}
	if got := p.journalLease.CheckpointFrontier(); got != frontier {
		t.Fatalf("failed capture changed the frontier: %+v", got)
	}
	objects.replaceCatalogTestObject(key, original)

	objects.mu.Lock()
	objects.gets, objects.checksumHeads = nil, nil
	objects.mu.Unlock()
	require(t, p.publishCompactCheckpoint(t.Context()))
	objects.mu.Lock()
	gets, heads := slices.Clone(objects.gets), slices.Clone(objects.checksumHeads)
	objects.mu.Unlock()

	count := func(keys []string, key string) int {
		n := 0
		for _, k := range keys {
			if k == key {
				n++
			}
		}
		return n
	}
	for i := uint64(1); i <= 6; i++ {
		key := reclaimTestJournal(i)
		wantHeads, wantGets := 0, 1 // Legacy checkpoints need a body to establish their first pin.
		if i >= 5 {
			wantHeads, wantGets = 1, 0
		}
		if i == 6 {
			wantGets = 1 // Independent base-boundary audit.
		}
		if h, g := count(heads, key), count(gets, key); h != wantHeads || g != wantGets {
			t.Fatalf("journal group %d requests: HEAD=%d GET=%d; want HEAD=%d GET=%d", i, h, g, wantHeads, wantGets)
		}
	}
	proofs := compactReclaimKeys(objects.snapshot(), 0, 6, prompart.IntakeCheckpointBase{})
	base := p.journalLease.CheckpointFrontier().Base
	for _, key := range proofs {
		if strings.HasPrefix(key, checkpointBaseKey) || strings.HasPrefix(key, checkpointIncrementKey) {
			if h, g := count(heads, key), count(gets, key); h != 1 || g != 0 {
				t.Fatalf("checkpoint link %s: HEAD=%d GET=%d; want HEAD=1 GET=0", key, h, g)
			}
		}
	}
	if base.Through != 6 || len(proofs) != 12 || len(objects.proofDeleteKeys()) != 0 {
		t.Fatalf("unexpected capture at base %d with %d proof keys, deletes %v", base.Through, len(proofs), objects.proofDeleteKeys())
	}
	require(t, p.Close())
	objects.advanceRetentionTime(2 * time.Second)
	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	p.blockPublication.stop()
	if got := retirementReplies(t, p.Reader()); !slices.Equal(got, before) {
		t.Fatal("restart after capture changed exact HTTP responses")
	}
	drainCompactReclaim(t, objects, p, reclaimTestGrace)
	deleted := objects.proofDeleteKeys()
	slices.Sort(deleted)
	if !slices.Equal(deleted, proofs) {
		t.Fatalf("restart deleted %v, want captured proofs %v", deleted, proofs)
	}
	if got := retirementReplies(t, p.Reader()); !slices.Equal(got, before) {
		t.Fatal("proof retirement changed exact HTTP responses")
	}
}
