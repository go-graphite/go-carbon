package prompart

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"testing"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/histogram"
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
