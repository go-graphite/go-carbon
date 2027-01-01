package v2daemon

import (
	"bytes"
	"errors"
	"fmt"
	"math"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
)

func compactCheckpointTestConfig(t *testing.T, wraps ...func(http.Handler) http.Handler) (*journalObjectTestServer, PrometheusConfig) {
	t.Helper()
	return compactCheckpointFixture(t, false, wraps...)
}

func compactCheckpointFixture(t *testing.T, inProcess bool, wraps ...func(http.Handler) http.Handler) (*journalObjectTestServer, PrometheusConfig) {
	t.Helper()
	objects, cfg := checkpointStoreTest(t, inProcess)
	useCatalogJournalTestServer(t, objects, &cfg, wraps...)
	cfg.CompactCatalogPrefix = compactTestPrefix
	cfg.Archive = &PrometheusArchivePolicy{Interval: time.Hour}
	cfg.IntakeCheckpointIncrementalWrites = true
	cfg.OutOfOrderWindow = time.Minute
	return objects, cfg
}

func writeCompactTestSeal(t *testing.T, cfg PrometheusConfig, samples ...archiveBitSample) uint64 {
	t.Helper()
	p := openJournalTestStore(t, cfg)
	for _, sample := range samples {
		archiveTestWrite(t, p, sample.ts, sample.bits)
	}
	require(t, p.Close())
	return p.sealed
}

func waitCompactCheckpoint(t *testing.T, p *PrometheusStore, through uint64) prompart.IntakeCheckpointBase {
	t.Helper()
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		base := p.journalLease.CheckpointFrontier().Base
		if base.Compact && base.Catalog.Through == through {
			return base
		}
		select {
		case <-deadline.C:
			t.Fatalf("compact checkpoint through %d never committed: %+v", through, base)
		case <-ticker.C:
		}
	}
}

// Remove only this owner's canonical keys in the test emulator. Production
// compact publication never deletes loose objects or checkpoint history.
func removeCompactTestLoose(t *testing.T, objects *journalObjectTestServer, owner string, through uint64) map[string]string {
	t.Helper()
	keys := retirementSourceKeys(objects.snapshot(), owner, through)
	if _, ok := keys[fmt.Sprintf("prom-pub-v1/committed-seals/blocks/%s/%020d", owner, through)]; !ok {
		t.Fatal("fixture did not find the covered committed seal slot")
	}
	objects.mu.Lock()
	defer objects.mu.Unlock()
	for key := range keys {
		delete(objects.objects, key)
	}
	objects.gets = nil
	return keys
}

func TestPrometheusCompactCheckpointColdRecovery(t *testing.T) {
	t.Parallel()
	for _, remove := range []bool{false, true} {
		t.Run(fmt.Sprintf("remove-loose=%t", remove), func(t *testing.T) {
			objects, cfg := compactCheckpointTestConfig(t)
			first := archiveBitSample{10, 1 << 63}
			last := archiveBitSample{40, archiveTestStale}
			late := archiveBitSample{20, 0x7ff800000000003a}
			tail := archiveBitSample{50, math.Float64bits(5)}
			writeCompactTestSeal(t, cfg, first)
			frontier := writeCompactTestSeal(t, cfg, last)
			fast := cfg
			fast.Archive = &PrometheusArchivePolicy{Interval: time.Millisecond}
			p := openJournalTestStore(t, fast)
			base := waitCompactCheckpoint(t, p, frontier)
			if base.Through != frontier || base.FirstLoose != frontier+1 {
				t.Fatalf("unexpected full checkpoint: %+v", base)
			}
			// This seal comes after the archive but contributes to its time
			// range. Keep it loose and exercise a checkpoint link above P.
			archiveTestWrite(t, p, late.ts, late.bits)
			archiveTestWrite(t, p, tail.ts, tail.bits)
			owner := fmt.Sprintf("%x", p.id)
			require(t, p.Close())
			p = openJournalTestStore(t, cfg)
			before := retirementReplies(t, p.Reader())
			f := p.journalLease.CheckpointFrontier()
			if f.Checkpoint <= base.Through || f.Base != base {
				t.Fatalf("fixture has no checkpoint suffix: %+v", f)
			}
			require(t, p.Close())

			var removed map[string]string
			if remove {
				removed = removeCompactTestLoose(t, objects, owner, frontier)
				// Neither the old delta nor the journal prefix is needed.
				// Keep the full image and the checkpoint chain after it.
				objects.mu.Lock()
				for key := range objects.objects {
					if strings.HasPrefix(key, "prom-journal-v1/stream/request-") &&
						key <= "prom-journal-v1/stream/"+promSequence("request", frontier) {
						delete(objects.objects, key)
					}
				}
				objects.mu.Unlock()
			}
			cfg.Path = t.TempDir()
			p = openJournalTestStore(t, cfg)
			objects.mu.Lock()
			gets := slices.Clone(objects.gets)
			objects.mu.Unlock()
			for _, key := range gets {
				if _, deleted := removed[key]; deleted {
					t.Fatalf("requested a removed canonical key %q", key)
				}
			}
			if got := p.journalLease.CheckpointFrontier(); got.Checkpoint != f.Checkpoint || p.sequence != f.Checkpoint {
				t.Fatalf("cold recovery ended at %d with checkpoint %+v", p.sequence, got)
			}
			if got := retirementReplies(t, p.Reader()); !slices.Equal(got, before) {
				t.Fatal("cold owner changed historical HTTP statuses or wire bytes")
			}
			// The cold owner must also accept a new late point in the
			// already archived extent and keep it through another restart.
			archiveTestWrite(t, p, 30, math.Float64bits(3))
			withLate := retirementReplies(t, p.Reader())
			if withLate[0] == before[0] {
				t.Fatal("acknowledged late write was absent from the query")
			}
			// Block the final seal commit so the successor must replay this
			// acknowledged late point from the journal, above the checkpoint.
			setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, _ []byte, persist func()) {
				if strings.Contains(r.URL.Path, "/committed-seals/") {
					journalObjectError(w, 403, "AccessDenied")
					return
				}
				persist()
			})
			if err := p.Close(); err == nil {
				t.Fatal("late seal unexpectedly committed")
			}
			setCheckpointTestHook(objects, nil)
			cfg.Path = t.TempDir()
			p = openJournalTestStore(t, cfg)
			if p.sequence <= f.Checkpoint || p.journalLease.CheckpointFrontier().Checkpoint != f.Checkpoint {
				t.Fatal("fixture did not replay the unsealed late journal group")
			}
			if got := retirementReplies(t, p.Reader()); !slices.Equal(got, withLate) {
				t.Fatal("cold restart changed the late sample read")
			}
			require(t, p.Close())
			_, err := VerifyPrometheusCheckpoint(t.Context(), cfg.Path)
			require(t, err)
		})
	}
}

func TestPrometheusCompactCheckpointInterruptedCAS(t *testing.T) {
	t.Parallel()
	objects, cfg := compactCheckpointTestConfig(t)
	writeCompactTestSeal(t, cfg, archiveBitSample{10, 1 << 63})
	through := writeCompactTestSeal(t, cfg, archiveBitSample{40, archiveTestStale})
	attempted := make(chan struct{}, 1)
	setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, body []byte, persist func()) {
		if strings.HasSuffix(r.URL.Path, "/owner") && bytes.Contains(body, []byte(" checkpoint-v7 ")) {
			select {
			case attempted <- struct{}{}:
			default:
			}
			journalObjectError(w, 403, "AccessDenied")
			return
		}
		persist()
	})
	fast := cfg
	fast.Archive = &PrometheusArchivePolicy{Interval: time.Millisecond}
	p := openJournalTestStore(t, fast)
	select {
	case <-attempted:
	case <-time.After(2 * time.Second):
		t.Fatal("compact base never attempted the owner CAS")
	}
	before := retirementReplies(t, p.Reader())
	current := objects.snapshot()[compactTestPointer]
	if len(current.data) == 0 || p.journalLease.CheckpointFrontier().Base.Compact {
		t.Fatal("fixture did not stop between catalog and owner commits")
	}
	require(t, p.Close())
	setCheckpointTestHook(objects, nil)
	const retention = "prom-query-catalog-v1/" + compactTestPrefix + "/retention"
	registry := objects.snapshot()[retention]

	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	waitCompactCheckpoint(t, p, through)
	if got := retirementReplies(t, p.Reader()); !slices.Equal(got, before) {
		t.Fatal("catalog-first restart changed historical reads")
	}
	if got := objects.snapshot()[compactTestPointer]; got.etag != current.etag || !bytes.Equal(got.data, current.data) {
		t.Fatal("recovery republished an already committed archive")
	}
	if got := objects.snapshot()[retention]; got.etag != registry.etag {
		t.Fatal("compact recovery changed the query reader hold registry")
	}
	require(t, p.Close())
}

func TestPrometheusCompactCheckpointRefusesCatalogMismatch(t *testing.T) {
	t.Parallel()
	objects, cfg := compactCheckpointTestConfig(t)
	writeCompactTestSeal(t, cfg, archiveBitSample{10, 1 << 63})
	through := writeCompactTestSeal(t, cfg, archiveBitSample{40, archiveTestStale})
	fast := cfg
	fast.Archive = &PrometheusArchivePolicy{Interval: time.Millisecond}
	p := openJournalTestStore(t, fast)
	waitCompactCheckpoint(t, p, through)
	require(t, p.Close())

	cfg.Path = t.TempDir()
	wrong := cfg
	wrong.CompactCatalogPrefix = "unrelated-catalog"
	opened, err := OpenPrometheusStore(t.Context(), wrong)
	if opened != nil {
		_ = opened.Close()
	}
	if !errors.Is(err, prompart.ErrS3Incomplete) && !errors.Is(err, prompart.ErrS3CatalogCoverage) {
		t.Fatalf("opening with an unrelated compact catalog: %v", err)
	}
	const ownerKey = "prom-journal-v1/stream/owner"
	owner := objects.snapshot()[ownerKey]
	fields := strings.Fields(string(owner.data))
	if len(fields) < 3 || !slices.Contains(fields, "checkpoint-v7") {
		t.Fatalf("unexpected compact owner record %q", owner.data)
	}
	// Keep a syntactically valid owner record but point its base at a
	// different archive frontier from the checksummed full image.
	fields[len(fields)-2], fields[len(fields)-1] = "1", "2"
	objects.replaceCatalogTestObject(ownerKey, fullTestObject([]byte(strings.Join(fields, " "))))
	cfg.Path = t.TempDir()
	opened, err = OpenPrometheusStore(t.Context(), cfg)
	if opened != nil {
		_ = opened.Close()
	}
	if !errors.Is(err, errPromCheckpoint) || !strings.Contains(err.Error(), "differs from owner anchor") {
		t.Fatalf("opening with a mismatched checkpoint frontier: %v", err)
	}
}

func TestPrometheusCompactCheckpointLegacyArchiveBackfill(t *testing.T) {
	t.Parallel()
	objects, cfg := compactCheckpointTestConfig(t)
	legacy := cfg
	legacy.CompactCatalogPrefix = ""
	writeCompactTestSeal(t, legacy, archiveBitSample{10, 1 << 63})
	through := writeCompactTestSeal(t, legacy, archiveBitSample{40, archiveTestStale})
	legacy.Archive = &PrometheusArchivePolicy{Interval: time.Millisecond}
	p := openJournalTestStore(t, legacy)
	archive := filepath.Join(p.archive.dir, promSequence("archive", through))
	waitArchiveTestFile(t, archive)
	require(t, p.Close())
	_, _, err := prompart.VerifiedFloatArchiveInputs(archive, p.id, through)
	if !errors.Is(err, prompart.ErrUnverifiedFloatArchive) {
		t.Fatalf("fixture did not create an old archive: %v", err)
	}

	p = openJournalTestStore(t, cfg)
	base := waitCompactCheckpoint(t, p, through)
	before := retirementReplies(t, p.Reader())
	require(t, p.Close())
	removeCompactTestLoose(t, objects, fmt.Sprintf("%x", p.id), base.Catalog.Through)
	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	if got := retirementReplies(t, p.Reader()); !slices.Equal(got, before) {
		t.Fatal("backfilled archive changed historical reads")
	}
	require(t, p.Close())
}

func TestPrometheusCompactCheckpointLaggingArchive(t *testing.T) {
	t.Parallel()
	objects, cfg := compactCheckpointTestConfig(t)
	now := time.Now().UnixMilli()
	writeCompactTestSeal(t, cfg, archiveBitSample{now - 2*60*60*1000, 1 << 63})
	archived := writeCompactTestSeal(t, cfg, archiveBitSample{now - 2*60*60*1000 + 1, archiveTestStale})
	newer := writeCompactTestSeal(t, cfg, archiveBitSample{now, math.Float64bits(5)})
	fast := cfg
	fast.Archive = &PrometheusArchivePolicy{Interval: time.Millisecond, MinAge: time.Hour}
	p := openJournalTestStore(t, fast)
	base := waitCompactCheckpoint(t, p, archived)
	if base.Through != newer || base.FirstLoose != archived+1 {
		t.Fatalf("archive and admission checkpoint lost their independent boundaries: %+v", base)
	}
	require(t, p.Close())
	removeCompactTestLoose(t, objects, fmt.Sprintf("%x", p.id), archived)
	cfg.Path = t.TempDir()
	p = openJournalTestStore(t, cfg)
	if got := p.journalLease.CheckpointFrontier(); got.Base != base || p.sequence != newer {
		t.Fatalf("recovered to %d with checkpoint %+v", p.sequence, got)
	}
	require(t, p.Close())
}
