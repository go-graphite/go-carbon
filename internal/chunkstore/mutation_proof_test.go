package chunkstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

func proofTestStore(t *testing.T) *Store {
	t.Helper()
	return openProofTestStore(t, "/proof", vfs.NewMem())
}

func openProofTestStore(t *testing.T, dir string, fs vfs.FS) *Store {
	t.Helper()
	s, err := Open(dir, Options{fs: fs, MemTableSize: 1 << 20, ExactBlocks: true, Now: func() time.Time { return time.Unix(10000, 0) }})
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func windowProof(t *testing.T, s *Store) (string, string) {
	t.Helper()
	p, r, e := s.MutationProof(context.Background(), "proof", 9890, 9910)
	if e != nil || p == "" {
		t.Fatalf("proof=%q reason=%q err=%v", p, r, e)
	}
	return p, r
}
func seedProof(t *testing.T, s *Store) {
	t.Helper()
	ctx := context.Background()
	if _, err := s.Create(ctx, MetricConfig{Name: "proof", Retentions: []Retention{{Step: 10, Count: 1200}}, AggregationMethod: Average}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateMany(ctx, "proof", []Point{{Timestamp: 9900, Value: 1}}); err != nil {
		t.Fatal(err)
	}
}
func TestMutationProofExactWindowAndFutureAlias(t *testing.T) {
	s := proofTestStore(t)
	defer s.Close()
	seedProof(t, s)
	before, _ := windowProof(t, s)
	if err := s.UpdateMany(context.Background(), "proof", []Point{{Timestamp: 9920, Value: 2}}); err != nil {
		t.Fatal(err)
	}
	after, _ := windowProof(t, s)
	if before != after {
		t.Fatal("outside write reopened clean window")
	}
	if err := s.UpdateMany(context.Background(), "proof", []Point{{Timestamp: 21900, Value: 3}}); err != nil {
		t.Fatal(err)
	}
	alias, reason := windowProof(t, s)
	if alias == after || reason != "in-window mutation" {
		t.Fatalf("future circular alias lost old owner: %s", reason)
	}
}
func TestMutationProofCleanRepeatedRestart(t *testing.T) {
	dir := t.TempDir()
	fs := noSyncFS{vfs.Default}
	s := openProofTestStore(t, dir, fs)
	seedProof(t, s)
	before, _ := windowProof(t, s)
	for i := 0; i < 3; i++ {
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
		s = openProofTestStore(t, dir, fs)
		after, _ := windowProof(t, s)
		if before != after {
			t.Fatalf("clean restart %d reopened proof (%s)", i, s.proofLineage.Reason)
		}
	}
	defer s.Close()
}
func TestMutationProofBrokenLineageFailsClosed(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"unclean", "missing_link", "unknown_version", "rollback", "interrupted_publish", "storage_reset", "post_seal_change"} {
		t.Run(kind, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			fs := noSyncFS{vfs.Default}
			s := openProofTestStore(t, dir, fs)
			seedProof(t, s)
			before, _ := windowProof(t, s)
			old := s.proofLineage
			if kind == "unclean" {
				s.proofLineage.Process = ""
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			switch kind {
			case "missing_link":
				if err := os.Remove(filepath.Join(dir, "PROOF-"+old.Process)); err != nil {
					t.Fatal(err)
				}
			case "unknown_version":
				data, _ := json.Marshal(proofLineage{Version: 99})
				if err := os.WriteFile(filepath.Join(dir, proofLineageFile), data, 0600); err != nil {
					t.Fatal(err)
				}
			case "interrupted_publish":
				if err := os.WriteFile(filepath.Join(dir, proofLineageFile+".tmp"), []byte("partial"), 0600); err != nil {
					t.Fatal(err)
				}
				if err := os.Remove(filepath.Join(dir, proofLineageFile)); err != nil {
					t.Fatal(err)
				}
			case "post_seal_change":
				data, err := os.ReadFile(filepath.Join(dir, proofLineageFile))
				if err != nil {
					t.Fatal(err)
				}
				var sealed proofLineage
				if err = json.Unmarshal(data, &sealed); err != nil {
					t.Fatal(err)
				}
				sealed.Sequence-- // A nonparticipating writer changed the sequence after this seal.
				data, _ = json.Marshal(sealed)
				for _, name := range []string{proofLineageFile, "PROOF-" + sealed.Process} {
					if err = os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
						t.Fatal(err)
					}
				}
			case "storage_reset":
				if err := os.RemoveAll(dir); err != nil {
					t.Fatal(err)
				}
			}
			s = openProofTestStore(t, dir, fs)
			if kind == "storage_reset" {
				seedProof(t, s)
			}
			if kind == "rollback" {
				if err := s.Close(); err != nil {
					t.Fatal(err)
				}
				data, _ := json.Marshal(old)
				if err := os.WriteFile(filepath.Join(dir, proofLineageFile), data, 0600); err != nil {
					t.Fatal(err)
				}
				s = openProofTestStore(t, dir, fs)
			}
			defer s.Close()
			after, _ := windowProof(t, s)
			if before == after {
				t.Fatalf("%s reused stale proof", kind)
			}
		})
	}
}
func TestMutationProofUnknownPathAndHistoryBound(t *testing.T) {
	s := proofTestStore(t)
	defer s.Close()
	seedProof(t, s)
	before, _ := windowProof(t, s)
	m, err := s.Metadata(context.Background(), "proof")
	if err != nil {
		t.Fatal(err)
	}
	m.Revision++
	if err = s.db.Set(revisionKey(m), revisionBytes(m), s.writeOptions); err != nil {
		t.Fatal(err)
	}
	unknown, reason := windowProof(t, s)
	if unknown == before || reason != "unknown mutation path" {
		t.Fatal("unsupported mutation escaped revision fence")
	}
	for i := 0; i < mutationHistoryLimit+2; i++ {
		if err = s.UpdateMany(context.Background(), "proof", []Point{{Timestamp: 9920, Value: float64(i)}}); err != nil {
			t.Fatal(err)
		}
	}
	bounded, _ := windowProof(t, s)
	if bounded != unknown {
		t.Fatal("outside-window history churn reopened proof")
	}
	h, err := readMutationHistory(s.db, m)
	if err != nil || len(h.Entries) > mutationHistoryLimit {
		t.Fatalf("unbounded history: %v", err)
	}
}

func TestMutationProofDeleteRecreateAndNonfinite(t *testing.T) {
	s := proofTestStore(t)
	defer s.Close()
	seedProof(t, s)
	before, _ := windowProof(t, s)
	if err := s.UpdateMany(context.Background(), "proof", []Point{{Timestamp: 9900, Value: math.NaN()}}); err != nil {
		t.Fatal(err)
	}
	changed, _ := windowProof(t, s)
	if changed == before {
		t.Fatal("nonfinite replacement retained finite-point proof")
	}
	if err := s.Delete(context.Background(), "proof"); err != nil {
		t.Fatal(err)
	}
	absent, _ := windowProof(t, s)
	if absent == changed {
		t.Fatal("deletion retained proof")
	}
	seedProof(t, s)
	recreated, _ := windowProof(t, s)
	if recreated == before || recreated == absent {
		t.Fatal("recreated metric reused old identity")
	}
}

func TestMutationProofNewScopeAfterUnknownWrite(t *testing.T) {
	s := proofTestStore(t)
	defer s.Close()
	seedProof(t, s)
	old, _ := windowProof(t, s)
	m, e := s.Metadata(context.Background(), "proof")
	if e != nil {
		t.Fatal(e)
	}
	m.Revision++
	if e = s.db.Set(revisionKey(m), revisionBytes(m), s.writeOptions); e != nil {
		t.Fatal(e)
	}
	if _, _, e = s.MutationProof(context.Background(), "proof", 9800, 9820); e != nil {
		t.Fatal(e)
	}
	got, _ := windowProof(t, s)
	if got == old {
		t.Fatal("new scope hid unknown mutation")
	}
	if e = s.UpdateMany(context.Background(), "proof", []Point{{Timestamp: 9920, Value: 8}}); e != nil {
		t.Fatal(e)
	}
	if after, _ := windowProof(t, s); after != got {
		t.Fatal("outside write changed repaired scope")
	}
}

func TestMutationProofDeletionReclaimsScope(t *testing.T) {
	for _, batch := range []bool{false, true} {
		t.Run(fmt.Sprint(batch), func(t *testing.T) {
			s := proofTestStore(t)
			defer s.Close()
			seedProof(t, s)
			windowProof(t, s)
			m, e := s.Metadata(context.Background(), "proof")
			if e != nil {
				t.Fatal(e)
			}
			if batch {
				_, e = s.DeleteBatchIfUnchanged(context.Background(), []Metadata{m})
			} else {
				e = s.Delete(context.Background(), "proof")
			}
			if e != nil {
				t.Fatal(e)
			}
			_, closer, e := s.db.Get(mutationKey(m))
			if closer != nil {
				closer.Close()
			}
			if !errors.Is(e, pebble.ErrNotFound) {
				t.Fatalf("deleted mutation scope: %v", e)
			}
		})
	}
}

// A contained scope ignores a coarse rollup slot that spans its Until: writes
// after Until roll into that slot without moving the token. A changed slot
// wholly inside the scope still moves it. Intersecting scopes keep both fences.
func TestContainedMutationProofIgnoresRollupSpanningUntil(t *testing.T) {
	s := proofTestStore(t)
	defer s.Close()
	ctx := context.Background()
	if _, err := s.Create(ctx, MetricConfig{Name: "proof", Retentions: []Retention{{Step: 10, Count: 1200}, {Step: 1000, Count: 100}}, AggregationMethod: Average}); err != nil {
		t.Fatal(err)
	}
	if err := s.UpdateMany(ctx, "proof", []Point{{Timestamp: 9800, Value: 1}}); err != nil {
		t.Fatal(err)
	}
	proofs := func() (string, string) {
		t.Helper()
		contained, _, err := s.ContainedMutationProof(ctx, "proof", 1, 9905)
		if err != nil || contained == "" {
			t.Fatalf("contained=%q err=%v", contained, err)
		}
		bounded, _, err := s.MutationProof(ctx, "proof", 1, 9905)
		if err != nil || bounded == "" {
			t.Fatalf("bounded=%q err=%v", bounded, err)
		}
		if contained == bounded {
			t.Fatal("contained and intersecting scopes share a token")
		}
		return contained, bounded
	}
	contained, bounded := proofs()
	// 9950 is after Until; its 1000 s rollup slot starts at 9000 and spans 9905.
	if err := s.UpdateMany(ctx, "proof", []Point{{Timestamp: 9950, Value: 5}}); err != nil {
		t.Fatal(err)
	}
	afterLive, afterLiveBounded := proofs()
	if afterLive != contained {
		t.Fatal("write after Until moved the contained proof")
	}
	if afterLiveBounded == bounded {
		t.Fatal("spanning rollup change did not move the intersecting proof")
	}
	// 9810 is wholly inside the scope in the fine archive: a late point.
	if err := s.UpdateMany(ctx, "proof", []Point{{Timestamp: 9810, Value: 7}}); err != nil {
		t.Fatal(err)
	}
	if late, _ := proofs(); late == afterLive {
		t.Fatal("late point inside the scope kept the contained proof")
	}
}

func TestMutationScopeHitContained(t *testing.T) {
	retentions := []Retention{{Step: 10, Count: 10}, {Step: 1000, Count: 10}}
	scope := mutationScope{From: 1, Until: 9905, Contained: true}
	for _, tc := range []struct {
		r    MutationRange
		want bool
	}{
		{MutationRange{0, 9890, 9891}, true},  // fine slot ends at 9900
		{MutationRange{0, 9900, 9901}, false}, // fine slot spans Until
		{MutationRange{1, 9000, 9001}, false}, // rollup slot spans Until
		{MutationRange{1, 8000, 8001}, true},  // rollup slot ends at 9000
		{MutationRange{0, 9950, 9951}, false}, // after Until
		{MutationRange{5, 9900, 9901}, true},  // unknown archive counts
	} {
		if got := mutationScopeHit(scope, tc.r, retentions); got != tc.want {
			t.Fatalf("%+v hit=%v want %v", tc.r, got, tc.want)
		}
		scope.Contained = false
		if got := mutationScopeHit(scope, tc.r, retentions); got != (tc.r.From < 9905) {
			t.Fatalf("intersecting %+v hit=%v", tc.r, got)
		}
		scope.Contained = true
	}
}
