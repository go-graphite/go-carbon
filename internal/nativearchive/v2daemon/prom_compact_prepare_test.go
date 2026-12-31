package v2daemon

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prompart"
	publicprom "github.com/go-graphite/go-carbon/prom"
)

func TestPrometheusCompactPreparationResumes(t *testing.T) {
	for _, managed := range []bool{false, true} {
		t.Run(fmt.Sprintf("managed=%t", managed), func(t *testing.T) {
			ctx := t.Context()
			var interrupt atomic.Pointer[context.CancelFunc]
			objects, cfg := compactCheckpointTestConfig(t, func(next http.Handler) http.Handler {
				return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					if r.Method == http.MethodGet && strings.Contains(r.URL.Path, "/"+checkpointIncrementKey) &&
						strings.Contains(r.URL.Path, "/"+fmt.Sprintf("%020d", 2)+"/") {
						if cancel := interrupt.Swap(nil); cancel != nil {
							(*cancel)()
							<-r.Context().Done()
							return
						}
					}
					next.ServeHTTP(w, r)
				})
			})
			objects.advanceRetentionTime(time.Second)
			cfg.SealMaxRows = 1
			cfg.WriterSealCacheBytes = 1
			cfg.MaxExemplars = 2
			p := openJournalTestStore(t, cfg)
			p.blockPublication.stop()

			for last := uint64(1); last <= 6; last++ {
				appendCompactPreparationSeal(t, p, last)
			}
			publishCompactPreparationArchive(t, p, 6)
			require(t, p.trimWriterCache(ctx))
			if managed {
				require(t, p.Close())
				objects.advanceRetentionTime(2 * time.Second)
				cfg.reclaim = &promRemoteReclaim{manual: true, budget: prompart.IntakeStockBudget{
					Bytes: 16 << 30, Keys: 1000, PublicationBytes: 1 << 30, PublicationKeys: 40,
					ReclamationBytes: 1 << 30, ReclamationKeys: 40,
				}}
				p = openJournalTestStore(t, cfg)
				p.blockPublication.stop()
				require(t, p.trimWriterCache(ctx))
			}
			catalog := p.archive.compact
			frontier := p.journalLease.CheckpointFrontier()
			if frontier.Base.Through != 0 || frontier.Checkpoint != 6 || frontier.Increment.Through != 6 || catalog.managed != managed {
				t.Fatalf("wrong backlog fixture: %+v, managed %t", frontier, catalog.managed)
			}
			for last := uint64(1); last < frontier.Checkpoint; last++ {
				if _, err := os.Stat(p.checkpointDir(last)); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("checkpoint %d survived trim: %v", last, err)
				}
			}

			// A locally checksummed state for the right owner and ordinal
			// still has to join the currently committed checkpoint digest.
			image, manifest, err := p.prepareFullCheckpoint(ctx, frontier, nil, prompart.IntakeCatalogAnchor{})
			require(t, err)
			defer image.close()
			full, err := parsePromFullCheckpoint(ctx, image, p.checkpointScope, p.id)
			require(t, err)
			fork := newCompactPreparation(frontier.Base)
			fork.state = p.newFullCheckpointState()
			require(t, fork.state.applyFullCheckpoint(ctx, full))
			fork.applied = checkpointCursor(frontier)
			fork.applied.Digest[0] ^= 1
			fork.state.checkpointChain = fork.applied.Digest
			fork.tip, fork.cursor, fork.manifest = fork.applied, fork.applied, manifest
			require(t, p.saveCompactPreparation(ctx, fork))
			catalog.preparation.close()
			catalog.preparation, catalog.committed = nil, nil
			progressPath := filepath.Join(p.checkpoints, promCompactPreparationName)
			resetCheckpointGets(objects)

			batch := func(limit int, advance func()) error {
				return p.publishCompactCheckpointBatch(ctx, func() error {
					if limit == 0 {
						return context.DeadlineExceeded
					}
					limit--
					if advance != nil {
						advance()
						advance = nil
					}
					return nil
				})
			}
			expectStopped := func(err error, cursor, applied uint64) {
				t.Helper()
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("batch returned %v, want deadline", err)
				}
				w := catalog.preparation
				if w == nil || w.cursor.Through != cursor || w.applied.Through != applied {
					t.Fatalf("unexpected preparation at cursor %d, applied %d: %+v", cursor, applied, w)
				}
				if got := p.journalLease.CheckpointFrontier().Base; got.Through != 0 {
					t.Fatalf("partial progress changed the owner base: %+v", got)
				}
			}
			expectStopped(batch(0, nil), 6, 0)
			if _, err := os.Stat(progressPath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("detached progress was retained: %v", err)
			}
			expectStopped(batch(2, nil), 4, 0)
			catalog.preparation.close()
			catalog.preparation = nil // Force the next call to read the saved backward cursor.
			expectStopped(batch(2, func() { appendCompactPreparationSeal(t, p, 7) }), 2, 0)
			appendCompactPreparationSeal(t, p, 8)
			expectStopped(batch(3, nil), 1, 1)
			catalog.preparation.close()
			catalog.preparation = nil // Restore the complete first link before applying more.
			call, cancel := context.WithCancel(ctx)
			interrupt.Store(&cancel)
			err = p.publishCompactCheckpoint(call)
			cancel()
			if !errors.Is(err, context.Canceled) || interrupt.Load() != nil {
				t.Fatalf("forward link GET did not observe cancellation: %v", err)
			}
			if got := catalog.preparation.applied.Through; got != 1 {
				t.Fatalf("interrupted payload advanced replay through %d, want 1", got)
			}
			expectStopped(batch(2, nil), 3, 3)
			expectStopped(batch(2, nil), 5, 5)
			first := p.journalLease.CheckpointFrontier()
			reads := checkpointGets(objects)
			want := compactPreparationReference(t, p, first)
			resetCheckpointGets(objects)
			require(t, batch(3, nil))
			for key, count := range checkpointGets(objects) {
				reads[key] += count
			}
			base := p.journalLease.CheckpointFrontier().Base
			if base.Through != 8 || base.Catalog.Through != 6 || base.Link != first.Digest {
				t.Fatalf("resumed preparation pinned the wrong base: %+v", base)
			}
			if _, err := os.Stat(progressPath); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("pinned base left an obsolete preparation: %v", err)
			}
			for key := range objects.snapshot() {
				if !strings.HasPrefix(key, checkpointBaseKey) && !strings.HasPrefix(key, checkpointIncrementKey) {
					continue
				}
				count := reads[key]
				maxGets := 2
				if managed {
					maxGets++ // Managed retirement captures the stored object identity.
				}
				if count > maxGets || count == 0 && fullTestPriorKey(key, 5) {
					t.Errorf("checkpoint link %s fetched %d times, want at most %d (and at least one for evicted links)", key, count, maxGets)
				}
			}
			requireCompactPreparationParity(t, p, base, want)
			resetCheckpointGets(objects)

			appendCompactPreparationSeal(t, p, 9)
			appendCompactPreparationSeal(t, p, 10)
			if got := catalog.preparation.applied.Through; got != 10 {
				t.Fatalf("checkpoint writer left preparation at %d, want 10 before trim", got)
			}
			publishCompactPreparationArchive(t, p, 10)
			require(t, p.trimWriterCache(ctx))
			second := p.journalLease.CheckpointFrontier()
			want = compactPreparationReference(t, p, second)
			resetCheckpointGets(objects)
			// No preparation link budget is needed. The ordinary writer
			// applied the two new links before their files could be pruned.
			var rejectedCAS atomic.Bool
			setCheckpointTestHook(objects, func(w http.ResponseWriter, r *http.Request, body []byte, persist func()) {
				if strings.HasSuffix(r.URL.Path, "/owner") && bytes.Contains(body, []byte(" checkpoint-v7 ")) {
					rejectedCAS.Store(true)
					journalObjectError(w, http.StatusForbidden, "AccessDenied")
					return
				}
				persist()
			})
			err = batch(0, nil)
			setCheckpointTestHook(objects, nil)
			if err == nil || !rejectedCAS.Load() || p.journalLease.CheckpointFrontier().Base != second.Base {
				t.Fatalf("failed owner CAS changed the base or was not reached: %v", err)
			}
			require(t, batch(0, nil))
			base = p.journalLease.CheckpointFrontier().Base
			if base.Through != 10 || base.Catalog.Through != 10 || base.Link != second.Digest {
				t.Fatalf("second archive pinned the wrong base: %+v", base)
			}
			for key, count := range checkpointGets(objects) {
				if fullTestPriorKey(key, 8) &&
					(strings.HasPrefix(key, checkpointBaseKey) || strings.HasPrefix(key, checkpointIncrementKey)) {
					t.Errorf("second archive fetched covered link %s %d times", key, count)
				}
			}
			requireCompactPreparationParity(t, p, base, want)
			objects.mu.Lock()
			deletedCheckpoint := slices.ContainsFunc(objects.deleteKeys, func(key string) bool {
				return strings.HasPrefix(key, checkpointBaseKey) || strings.HasPrefix(key, checkpointIncrementKey)
			})
			objects.mu.Unlock()
			if deletedCheckpoint {
				t.Fatal("preparation or CAS retry deleted a checkpoint link")
			}

			before := retirementReplies(t, p.Reader())
			require(t, p.Close())
			objects.advanceRetentionTime(2 * time.Second)
			cfg.Path, cfg.reclaim, cfg.RequireManagedCompact = t.TempDir(), nil, managed
			cold := openJournalTestStore(t, cfg)
			if got := retirementReplies(t, cold.Reader()); !slices.Equal(got, before) {
				t.Fatal("cold recovery changed Select statuses or wire bytes")
			}
			if got := cold.journalLease.CheckpointFrontier().Base; got != base {
				t.Fatalf("cold owner recovered the wrong base: %+v", got)
			}
		})
	}
}

func appendCompactPreparationSeal(t *testing.T, p *PrometheusStore, last uint64) {
	t.Helper()
	ctx := t.Context()
	p.checkpointIncrementalWrites = last%2 == 0
	bits := []uint64{1 << 63, 0x7ff800000000003a, archiveTestStale}[last%3]
	aux := publicprom.AuxiliaryBatch{Metadata: []publicprom.MetricMetadata{{MetricFamilyName: "metric", Help: "test"}}}
	rejected, err := p.AppendPrometheusTyped(ctx, "one", incrementTestBatch(6+int64(last)*4, bits), aux, time.Now())
	require(t, errors.Join(rejected, err))
	outbox := p.blockPublication
	deadline := time.NewTimer(2 * time.Second)
	defer deadline.Stop()
	ticker := time.NewTicker(time.Millisecond)
	defer ticker.Stop()
	for outbox.target.Load() < last {
		select {
		case <-deadline.C:
			t.Fatalf("seal %d did not finish", last)
		case <-ticker.C:
		}
	}
	require(t, p.publishSeals(ctx, outbox.publisher, outbox.through.Load(), last, outbox.through.Store))
	require(t, p.publishIntakeCheckpoints(ctx, last))
	if got := outbox.checkpoint.Load(); got != last {
		t.Fatalf("checkpoint publishing blocked during preparation: got %d, want %d", got, last)
	}
}

func publishCompactPreparationArchive(t *testing.T, p *PrometheusStore, last uint64) {
	t.Helper()
	dir := filepath.Join(p.archive.dir, promSequence("archive", last))
	inputs := p.archive.recent
	view, committed, err := p.buildCachedArchive(t.Context(), dir, inputs)
	require(t, err)
	if !committed {
		t.Fatal("did not commit archive")
	}
	var blocks int
	for _, input := range inputs {
		blocks += input.view.BlockCount()
	}
	require(t, p.Reader().InstallFloatArchive(view, blocks))
	p.archive.recent = nil
	p.noteCompactArchive(last)
	require(t, p.publishCompletedArchives(t.Context()))
}

func compactPreparationReference(t *testing.T, p *PrometheusStore, frontier prompart.IntakeCheckpointFrontier) []byte {
	t.Helper()
	anchor, err := p.blockPublication.publisher.CompactCheckpointAnchor(t.Context(), p.archive.compact.prefix, p.id)
	require(t, err)
	image, _, err := p.prepareFullCheckpoint(t.Context(), frontier, nil, anchor)
	require(t, err)
	defer image.close()
	raw, err := io.ReadAll(image.SectionReader)
	require(t, err)
	return raw
}

func requireCompactPreparationParity(t *testing.T, p *PrometheusStore, base prompart.IntakeCheckpointBase, want []byte) {
	t.Helper()
	got, err := p.readFullCheckpoint(t.Context(), base)
	require(t, err)
	defer got.image.close()
	gotRaw, err := io.ReadAll(got.image.SectionReader)
	require(t, err)
	if !bytes.Equal(gotRaw, want) {
		t.Fatal("resumed admission image differs from the one-shot reference")
	}
}

func resetCheckpointGets(objects *journalObjectTestServer) {
	objects.mu.Lock()
	defer objects.mu.Unlock()
	objects.gets = nil
}

func checkpointGets(objects *journalObjectTestServer) map[string]int {
	objects.mu.Lock()
	defer objects.mu.Unlock()
	counts := make(map[string]int)
	for _, key := range objects.gets {
		counts[key]++
	}
	return counts
}
