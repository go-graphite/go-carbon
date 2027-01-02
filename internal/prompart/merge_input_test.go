package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/value"
)

var archiveMergeTestID = v2part.PartID{49}

func archiveMergeFixture(t *testing.T, root string) []string {
	t.Helper()
	start := int64(dayMS)
	var paths []string
	for seq := uint64(1); seq <= 3; seq++ {
		batches := make(map[string][]prom.WriteSeries)
		for _, tenant := range []string{"team-a", "team-b"} {
			for i := range 60 {
				hash := sha256.Sum256(fmt.Appendf(nil, "%s/%d", tenant, i))
				tag := fmt.Sprintf("%04d-%x", i, hash)
				name := string(prom.AppendValidatedName(nil, tenant, "counter", []prom.Label{{Name: "tag", Value: tag}}))
				s := prom.WriteSeries{
					Name: name,
					Data: []points.Point{
						{Timestamp: start + 3, Value: float64(i) + float64(seq)},
						{Timestamp: start + 20*int64(seq), Value: math.Float64frombits(value.StaleNaN)},
					},
				}
				if i%4 == 0 && seq != 1 {
					s.Late = prom.NewLateSamples([]int64{start + 20*int64(seq), start + 3})
				}
				if i%3 == 0 {
					s.Data = append(s.Data, points.Point{Timestamp: start + ownerChunkRange + int64(seq), Value: 7})
				}
				batches[tenant] = append(batches[tenant], s)
			}
		}
		path := filepath.Join(root, fmt.Sprintf("seal-%d", seq))
		putMergeTestSeal(t, path, seq, batches)
		paths = append(paths, path)
	}
	return paths
}

func putMergeTestSeal(t *testing.T, path string, seq uint64, batches map[string][]prom.WriteSeries) {
	t.Helper()
	head, _, err := PrepareArchiveFloatHead(batches)
	if err != nil {
		t.Fatal(err)
	}
	seal, err := PublishFloatSeal(t.Context(), path, archiveMergeTestID, seq, seq, head, false)
	if err != nil {
		t.Fatal(err)
	}
	if err := seal.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestFloatArchiveStreamBytes(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	paths := archiveMergeFixture(t, root)
	var streamed, resident []FloatArchiveInput
	for i, path := range paths {
		n := uint64(i + 1)
		in, err := OpenFloatSealForMerge(t.Context(), path, archiveMergeTestID, n, n)
		if err != nil {
			t.Fatal(err)
		}
		streamed = append(streamed, in)

		view, err := OpenFloatSeal(t.Context(), path, archiveMergeTestID, n, n, false)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = view.Close() })
		var parts []archiveInputPart
		for _, b := range view.blocks {
			p := &b.parts[0]
			parts = append(parts, archiveInputPart{desc: &p.desc, resident: p, late: p.late})
		}
		resident = append(resident, FloatArchiveInput{parts: parts})
	}
	// Public master with its default budget and with an 8 KiB test budget.
	for _, tc := range []struct {
		size   uint64
		parts  int
		digest string
	}{
		{floatArchivePartBytes, 6, "9aa16a933f01dad83c5f70ffd6e75b252d76b57fe10a3f975f42b42b9fed6e42"},
		{8192, 8, "4d5a0fe34570423dc81db4eed3015615a6e1cf0d1f9c35a079d150ca540de179"},
	} {
		size := tc.size
		t.Run(fmt.Sprint(size), func(t *testing.T) {
			ctx := t.Context()
			eagerDir, streamDir := filepath.Join(root, fmt.Sprintf("eager-%d", size)), filepath.Join(root, fmt.Sprintf("stream-%d", size))
			eager, committed, err := publishFloatArchive(ctx, eagerDir, archiveMergeTestID, 1, 3, resident, false, size, nil, nil)
			if err != nil || !committed {
				t.Fatalf("eager committed=%v: %v", committed, err)
			}
			defer eager.Close()
			stream, committed, err := publishFloatArchive(ctx, streamDir, archiveMergeTestID, 1, 3, streamed, false, size, nil, nil)
			if err != nil || !committed {
				t.Fatalf("streamed committed=%v: %v", committed, err)
			}
			defer stream.Close()
			if digest := fmt.Sprintf("%x", stream.ManifestDigest()); stream.BlockCount() != tc.parts || digest != tc.digest {
				t.Fatalf("got %d parts with manifest %s, want %d parts with manifest %s", stream.BlockCount(), digest, tc.parts, tc.digest)
			}
			if stream.ManifestDigest() != eager.ManifestDigest() {
				t.Fatalf("manifest differs: %x vs %x", stream.ManifestDigest(), eager.ManifestDigest())
			}
			err = filepath.WalkDir(eagerDir, func(path string, entry os.DirEntry, err error) error {
				if err != nil || entry.IsDir() {
					return err
				}
				relative, err := filepath.Rel(eagerDir, path)
				if err != nil {
					return err
				}
				want, err := os.ReadFile(path)
				if err != nil {
					return err
				}
				got, err := os.ReadFile(filepath.Join(streamDir, relative))
				if err != nil {
					return err
				}
				if !bytes.Equal(got, want) {
					return fmt.Errorf("different bytes in %s", relative)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

// spec: Merging 3 Prometheus float seal inputs opens 0 of their deferred query indexes.
func TestPerfFloatArchiveStreamDeferred(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	root := t.TempDir()
	paths := archiveMergeFixture(t, root)
	var views []FloatSeal
	for i, path := range paths {
		n := uint64(i + 1)
		view, err := OpenCompactCheckpointFloatSeal(ctx, path, filepath.Join(root, "checkpoint"), archiveMergeTestID, n, n, true)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = view.Close() })
		views = append(views, view)
	}
	output := filepath.Join(root, "archive")
	archive, committed, err := PublishFloatArchive(ctx, output, archiveMergeTestID, 1, 3, views, true, nil)
	if err != nil || !committed {
		t.Fatalf("committed=%v: %v", committed, err)
	}
	defer archive.Close()
	if got := fmt.Sprintf("%x", archive.ManifestDigest()); got != "9aa16a933f01dad83c5f70ffd6e75b252d76b57fe10a3f975f42b42b9fed6e42" {
		t.Fatalf("archive manifest differs from public master: %s", got)
	}
	for _, view := range views {
		for _, block := range view.blocks {
			if block.parts[0].floatLazy.opened != nil {
				t.Fatal("merge populated a deferred query index")
			}
		}
	}
	in, err := OpenFloatArchiveForMerge(ctx, output, archiveMergeTestID, 1, 3)
	if err != nil || len(in.parts) != archive.BlockCount() {
		t.Fatalf("cannot reopen all archived parts for merge: %v", err)
	}
	merged, committed, err := PublishFloatArchiveInputs(ctx, filepath.Join(root, "tier"), archiveMergeTestID, 1, 3, []FloatArchiveInput{in}, true, nil)
	if err != nil || !committed || merged.BlockCount() == 0 {
		t.Fatalf("tier committed=%v with %d parts: %v", committed, merged.BlockCount(), err)
	}
	defer merged.Close()
}

func TestFloatArchiveStreamFailure(t *testing.T) {
	root := t.TempDir()
	paths := archiveMergeFixture(t, root)
	in, err := OpenFloatSealForMerge(t.Context(), paths[0], archiveMergeTestID, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, failure := range []string{"cancelled", "index-digest", "data-digest"} {
		t.Run(failure, func(t *testing.T) {
			dest := filepath.Join(root, failure)
			ctx := t.Context()
			input := FloatArchiveInput{parts: append([]archiveInputPart(nil), in.parts...)}
			d := *input.parts[0].desc
			input.parts[0].desc = &d
			switch failure {
			case "cancelled":
				cancelCtx, cancel := context.WithCancel(ctx)
				defer cancel()
				ctx = cancelArchiveBuild{cancelCtx, cancel, filepath.Join(dest+".tmp", "part", dataName)}
			case "index-digest":
				d.Files[1].SHA256[0] ^= 1
			case "data-digest":
				d.Files[0].SHA256[0] ^= 1
			}
			_, committed, err := PublishFloatArchiveInputs(ctx, dest, archiveMergeTestID, 1, 1, []FloatArchiveInput{input}, false, nil)
			if err == nil || committed || failure == "cancelled" && !errors.Is(err, context.Canceled) {
				t.Fatalf("committed=%v, error=%v", committed, err)
			}
			for _, path := range []string{dest, dest + ".tmp"} {
				if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("failed merge left %s: %v", path, err)
				}
			}
		})
	}
}

type cancelArchiveBuild struct {
	context.Context
	cancel func()
	path   string
}

func (c cancelArchiveBuild) Err() error {
	if _, err := os.Stat(c.path); err == nil {
		c.cancel()
	}
	return c.Context.Err()
}

func TestFloatArchiveStreamHeap(t *testing.T) {
	const rows = 2048
	const payload = 2048
	path := filepath.Join(t.TempDir(), "seal")
	func() {
		series := make([]prom.WriteSeries, rows)
		for i := range series {
			tag := fmt.Sprintf("%04d%s", i, strings.Repeat("x", payload))
			series[i] = prom.WriteSeries{
				Name: string(prom.AppendValidatedName(nil, "team-a", "wide", []prom.Label{{Name: "tag", Value: tag}})),
				Data: []points.Point{{Timestamp: 1, Value: float64(i)}},
			}
		}
		putMergeTestSeal(t, path, 1, map[string][]prom.WriteSeries{"team-a": series})
	}()

	heap := func() int64 {
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	initial := heap()
	input, err := OpenFloatSealForMerge(t.Context(), path, archiveMergeTestID, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	cur := archiveRowCursor{input: &input.parts[0]}
	if err := cur.open(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer cur.close()
	for range rows / 2 {
		ok, err := cur.advance(t.Context(), sourceWindow{start: 0, end: 100})
		if err != nil || !ok {
			t.Fatalf("streamed row available=%v: %v", ok, err)
		}
	}
	const budget = rows * payload / 2
	streamed := heap() - initial
	runtime.KeepAlive(&cur)
	if streamed > budget {
		t.Fatalf("one cursor retained %d bytes, want at most %d", streamed, budget)
	}
	initial = heap()
	eager, err := OpenFloatSeal(t.Context(), path, archiveMergeTestID, 1, 1, false)
	if err != nil {
		t.Fatal(err)
	}
	defer eager.Close()
	if live := heap() - initial; live <= budget {
		t.Fatalf("eager control retained %d bytes, want more than %d", live, budget)
	}
}
