package v2read

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/sealrollup"
	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func TestCoverageMountReadsFirstReceivingWrite(t *testing.T) {
	const name, unrelated = "mounted.name", "unrelated.name"
	if v2part.Route(name) == v2part.Route(unrelated) {
		t.Fatal("fixture names must use different vshards")
	}
	policy := func(name v2part.ID) []byte {
		t.Helper()
		p, err := v2core.EncodeRollupPolicy(v2core.RollupPolicy{Name: name, Group: "test", Config: sealrollup.Config{
			Method: sealrollup.Sum, Archives: []sealrollup.Archive{{Step: 1, Count: 120}, {Step: 10, Count: 24}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	appendRows := func(e *v2core.Engine, p []byte, id, order, cursor uint64, start int64, values []float64, seal bool) {
		t.Helper()
		batch := v2core.Batch{ID: id, Order: order, Clock: 1010, Policy: p}
		for i, v := range values {
			batch.Points = append(batch.Points, v2core.Row{ID: id, Time: start + int64(i), Bits: math.Float64bits(v), Seq: uint64(i + 1)})
		}
		if err := e.AppendBatches(0, []v2core.Batch{batch}, cursor, seal); err != nil {
			t.Fatal(err)
		}
	}
	cfg := testConfig()
	cfg.DeferMerges = true
	donorDir := t.TempDir()
	donor, err := v2core.Open(donorDir, cfg, v2core.Hooks{})
	if err != nil {
		t.Fatal(err)
	}
	defer donor.Close()
	p := policy(name)
	appendRows(donor, p, 7, 9, 1, 1000, []float64{1, 2, 3, 4, 5}, true)
	pin := donor.DBs()[0].NewSnapshot()
	defer pin.Close()
	files, err := (v2core.SealedSnapshotReader{Snapshot: pin, Directory: filepath.Join(donorDir, "owner-000")}).ReadPartFiles(t.Context())
	if err != nil || len(files) != 2 {
		t.Fatalf("files=%d err=%v", len(files), err)
	}
	contents, err := os.ReadFile(files[1].Path)
	if err != nil {
		t.Fatal(err)
	}
	d, err := v2part.ParseDescriptor(contents)
	if err != nil {
		t.Fatal(err)
	}
	part := v2core.MovePart{Path: files[0].Path, Descriptor: d}
	if err := v2core.VerifyCoverageMovePart(t.Context(), part); err != nil {
		t.Fatal(err)
	}
	r, err := New(1, 16<<20, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	r.Identities = &v2core.PolicyCatalog{}
	target, err := v2core.Open(t.TempDir(), cfg, v2core.Hooks{Identities: r.Identities, PublishPending: r.PublishPending})
	if err != nil {
		r.Close()
		t.Fatal(err)
	}
	defer func() {
		r.Close()
		if err := target.Close(); err != nil {
			t.Error(err)
		}
	}()
	// The donor's ID 7 already belongs to another receiver metric. Its
	// order 9 also exceeds the receiver's first order 2 for the moved name.
	appendRows(target, policy(unrelated), 7, 1, 1, 1001, []float64{70}, true)
	if _, err := target.MountVerifiedMove(t.Context(), "transfer", []v2core.MovePart{part}); err != nil {
		t.Fatal(err)
	}
	appendRows(target, p, 8, 2, 2, 1005, []float64{6}, false)
	await(t, func() bool {
		g := r.owners[0].Load()
		return g != nil && g.view.Len() > 0
	})
	check := func() {
		t.Helper()
		err := r.FetchMany(t.Context(), []string{name, unrelated}, 999, 1006, 1010, func(n string, s *Series) error {
			want := []float64{1, 2, 3, 4, 5, 6}
			if n == unrelated {
				want = []float64{70}
			}
			var got []float64
			if s != nil {
				for i, v := range s.Values {
					if s.Occupied[i] {
						got = append(got, v)
					}
				}
			}
			if !slices.Equal(got, want) {
				return fmt.Errorf("%s: got %v, want %v", n, got, want)
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	check()
	if err := target.AppendBatches(0, nil, 2, true); err != nil {
		t.Fatal(err)
	}
	check()
}
