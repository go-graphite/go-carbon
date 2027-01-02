package prompart

import (
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
	wire "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

func TestFloatArchiveCompactionRefusals(t *testing.T) {
	ctx := t.Context()
	root := t.TempDir()
	start := int64(dayMS)
	name := string(prom.AppendValidatedName(nil, testTenant, "counter", nil))
	write := func(seq uint64, ts int64, kind string) (FloatArchiveInput, FloatArchiveInput) {
		t.Helper()
		w := prom.WriteSeries{Name: name, Data: []points.Point{{Timestamp: ts, Value: 1}}}
		switch kind {
		case "late":
			w.Late = prom.NewLateSamples([]int64{ts})
		case "typed":
			w.Data = nil
			w.Samples = []sample{{Timestamp: ts, Histogram: &histogramwire.Histogram{Timestamp: ts, Int: &histogram.Histogram{}}}}
		}
		dir := filepath.Join(root, fmt.Sprintf("seal-%d-%d-%s", seq, ts, kind))
		putMergeTestSeal(t, dir, seq, map[string][]prom.WriteSeries{testTenant: {w}})
		seal, err := OpenFloatSealForMerge(ctx, dir, archiveMergeTestID, seq, seq)
		require.NoError(t, err)
		dir += "-archive"
		view, committed, err := PublishFloatArchiveInputs(ctx, dir, archiveMergeTestID, seq, seq, []FloatArchiveInput{seal}, false, nil)
		require.NoError(t, err)
		require.True(t, committed)
		require.NoError(t, view.Close())
		in, err := OpenFloatArchiveForMerge(ctx, dir, archiveMergeTestID, seq, seq)
		require.NoError(t, err)
		return in, seal
	}
	a, _ := write(1, start+1, "")
	b, _ := write(2, start+2, "")
	duplicate, _ := write(2, start+1, "")
	late, _ := write(2, start+2, "late")
	typed, _ := write(2, start+2, "typed")
	outside, writable := write(3, start+3, "")
	nextBlock, _ := write(2, start+ownerChunkRange, "")
	broken, _ := write(3, start+2, "")

	for _, tc := range []struct {
		name      string
		children  []FloatArchiveInput
		other     []FloatArchiveInput
		watermark int64
	}{
		{"duplicate timestamp", []FloatArchiveInput{a, duplicate}, nil, math.MaxInt64},
		{"late", []FloatArchiveInput{a, late}, nil, math.MaxInt64},
		{"ordinal gap", []FloatArchiveInput{a, broken}, nil, math.MaxInt64},
		{"open block", []FloatArchiveInput{a, b}, nil, start + ownerChunkRange - 1},
		{"crosses block", []FloatArchiveInput{a, nextBlock}, nil, math.MaxInt64},
		{"unselected fragment", []FloatArchiveInput{a, b}, []FloatArchiveInput{outside}, math.MaxInt64},
		{"writable overlap", []FloatArchiveInput{a, b}, []FloatArchiveInput{writable}, math.MaxInt64},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := PlanFloatArchiveCompaction(tc.children, tc.other, tc.watermark)
			var refusal FloatArchiveCompactionRefusal
			require.ErrorAs(t, err, &refusal)
		})
	}

	plan, err := PlanFloatArchiveCompaction([]FloatArchiveInput{a, typed}, nil, math.MaxInt64)
	require.NoError(t, err)
	dir := filepath.Join(root, "refused")
	view, committed, err := plan.Write(ctx, dir, false)
	var refusal FloatArchiveCompactionRefusal
	require.ErrorAs(t, err, &refusal)
	require.False(t, committed)
	require.Equal(t, v2part.Digest{}, view.ManifestDigest())
	for _, name := range []string{dir, dir + ".tmp"} {
		_, err := os.Stat(name)
		require.ErrorIs(t, err, os.ErrNotExist)
	}
	for i, in := range []FloatArchiveInput{a, typed} {
		seq := uint64(i + 1)
		view, err := OpenFloatArchive(ctx, filepath.Dir(in.parts[0].dir), archiveMergeTestID, seq, seq, true)
		require.NoError(t, err)
		require.NoError(t, view.Close())
	}
}

// spec: Compacting 2 closed Prometheus fragments for one block produces 1 replacement part.
func TestPerfClosedFragmentCompaction(t *testing.T) {
	root := t.TempDir()
	name := string(prom.AppendValidatedName(nil, testTenant, "counter", nil))
	var inputs []FloatArchiveInput
	for index, stamp := range []int64{1, 21} {
		seq := uint64(index + 1)
		path := filepath.Join(root, fmt.Sprintf("seal-%d", seq))
		putMergeTestSeal(t, path, seq, map[string][]prom.WriteSeries{
			testTenant: {{Name: name, Data: []points.Point{{Timestamp: stamp, Value: 1}}}},
		})
		seal, err := OpenFloatSealForMerge(t.Context(), path, archiveMergeTestID, seq, seq)
		require.NoError(t, err)
		archive, committed, err := PublishFloatArchiveInputs(t.Context(), path+"-archive", archiveMergeTestID, seq, seq, []FloatArchiveInput{seal}, false, nil)
		require.NoError(t, err)
		require.True(t, committed)
		require.NoError(t, archive.Close())
		input, err := OpenFloatArchiveForMerge(t.Context(), path+"-archive", archiveMergeTestID, seq, seq)
		require.NoError(t, err)
		inputs = append(inputs, input)
	}
	plan, err := PlanFloatArchiveCompaction(inputs, nil, ownerChunkRange)
	require.NoError(t, err)
	require.Len(t, plan.Children(), 2)
	merged, committed, err := plan.Write(t.Context(), filepath.Join(root, "merged"), false)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, merged.Close()) })
	require.True(t, committed)
	require.Len(t, merged.blocks, 1)
	require.Len(t, merged.blocks[0].parts, 1)
	require.EqualValues(t, 2, merged.blocks[0].parts[0].desc.Samples)
}

func TestFloatArchiveReplacementKeepsPinnedReadAndWritableTail(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	root, owner := t.TempDir(), archiveMergeTestID
	reader := NewFloatReader(ReaderOptions{BlocksCacheBytes: 1 << 20})
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	name := string(prom.AppendValidatedName(nil, testTenant, "counter", nil))
	batch := func(ts int64) map[string][]prom.WriteSeries {
		return map[string][]prom.WriteSeries{testTenant: {{Name: name, Data: []points.Point{{Timestamp: ts, Value: 1}}}}}
	}
	var inputs []FloatArchiveInput
	for i, ts := range []int64{1, 21, ownerChunkRange + 1} {
		seq := uint64(i + 1)
		path := filepath.Join(root, fmt.Sprintf("seal-%d", seq))
		putMergeTestSeal(t, path, seq, batch(ts))
		seal, err := OpenFloatSeal(ctx, path, owner, seq, seq, true)
		require.NoError(t, err)
		if i == 2 {
			reader.InstallFloatSeal(seal, 0)
			break
		}
		dir := path + "-archive"
		view, _, err := PublishFloatArchive(ctx, dir, owner, seq, seq, []FloatSeal{seal}, true, nil)
		require.NoError(t, seal.Close())
		require.NoError(t, err)
		require.NoError(t, reader.InstallFloatArchive(view, 0))
		in, err := OpenFloatArchiveForMerge(ctx, dir, owner, seq, seq)
		require.NoError(t, err)
		inputs = append(inputs, in)
	}
	head, _, err := PrepareArchiveFloatHead(batch(ownerChunkRange + 2))
	require.NoError(t, err)
	reader.AppendFloatHead(head)
	plan, err := PlanFloatArchiveCompaction(inputs, nil, ownerChunkRange)
	require.NoError(t, err)
	dir := filepath.Join(root, "merged")
	merged, _, err := plan.Write(ctx, dir, true)
	require.NoError(t, err)
	require.NoError(t, merged.Close())
	id := CompactArchiveIdentity{1, 2, merged.ManifestDigest()}
	bad := plan.Children()
	bad[0].Manifest[0] ^= 1
	require.ErrorIs(t, reader.ReplaceFloatArchives(ctx, dir, owner, id, bad, true), ErrS3CatalogCoverage)

	req := prom.SelectRequest{Tenant: testTenant, Start: 0, End: ownerChunkRange + 3}
	before, err := reader.Select(ctx, req)
	require.NoError(t, err)
	require.Len(t, before, 1)
	require.Len(t, before[0].Samples, 4)
	swapped := make(chan error, 1)
	err = reader.visitSelect(ctx, req, &queryAccounting{}, func(sets []storage.SeriesSet, _ selectPlan, windows *wire.ReadWindows) error {
		go func() { swapped <- reader.ReplaceFloatArchives(ctx, dir, owner, id, plan.Children(), true) }()
		// Once a writer is queued, a new reader cannot acquire a pin.
		// The current reader must still be able to finish using its parts.
		for reader.mu.TryRLock() {
			reader.mu.RUnlock()
			select {
			case err := <-swapped:
				t.Fatalf("swap returned before the read released its pin: %v", err)
			case <-ctx.Done():
				return ctx.Err()
			default:
				runtime.Gosched()
			}
		}
		during, err := collectSelectRows(ctx, sets, req, false, windows)
		require.NoError(t, err)
		require.Equal(t, before, during)
		return nil
	})
	require.NoError(t, err)
	require.NoError(t, <-swapped)
	require.NoError(t, reader.ReplaceFloatArchives(ctx, dir, owner, id, plan.Children(), true))
	after, err := reader.Select(ctx, req)
	require.NoError(t, err)
	require.Equal(t, before, after)
	require.Equal(t, 1, reader.floatArchived)
	require.Equal(t, 2, reader.floatSealed)
}
