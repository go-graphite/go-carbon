package prompart

import (
	"bytes"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/histogramwire"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
	publicprom "github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/histogram"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/stretchr/testify/require"
)

func TestPublishedFloatSealHeadBytes(t *testing.T) {
	t.Parallel()
	for _, overlaps := range []bool{false, true} {
		t.Run(fmt.Sprintf("archive=%t", overlaps), func(t *testing.T) {
			ctx := t.Context()
			root := t.TempDir()
			id := v2part.PartID{1}
			const width = 100_000
			tenants := []string{"fast.雪", "fallback#tenant"}
			legacy, merged, reopened := NewFloatReader(ReaderOptions{}), NewFloatReader(ReaderOptions{}), NewFloatReader(ReaderOptions{})
			t.Cleanup(func() {
				for _, r := range []*Reader{legacy, merged, reopened} {
					require.NoError(t, r.Close())
				}
			})
			rng := rand.New(rand.NewPCG(17, 26))
			group := func(generation, commit int) map[string][]prom.WriteSeries {
				batch := make(map[string][]prom.WriteSeries)
				for _, tenant := range tenants {
					for row := range 12 {
						label := fmt.Sprintf("a.#:%%雪/%d", row)
						repeated := row == 0 && (!overlaps || tenant == tenants[1])
						if !repeated {
							label += fmt.Sprintf("/%d/%d/%d", generation, commit, rng.Uint64())
						}
						name := prom.Name(tenant, []prom.Label{{Name: "label", Value: label}, {Name: "__name__", Value: "metric"}})
						ts := int64(generation*width + (4-commit)*1000 + row + 1)
						s := prom.WriteSeries{Name: name, Data: []points.Point{{Timestamp: ts, Value: rng.Float64()}}}
						if row == 1 || repeated && tenant == tenants[1] && !overlaps && commit == 2 {
							h := &histogramwire.Histogram{Timestamp: ts, Int: &histogram.Histogram{Count: 1, ZeroCount: 1}}
							s.Data = nil
							s.Samples = []prom.SelectSample{{Timestamp: ts, Histogram: h}}
						}
						if row == 2 || repeated && tenant == tenants[0] {
							for n := 1; n <= floatPartChunkRows; n++ {
								s.Data = append(s.Data, points.Point{Timestamp: ts + int64(n), Value: rng.Float64()})
							}
							s.Late = prom.NewLateSamples([]int64{ts + 3, ts})
						}
						if repeated && overlaps && commit == 2 {
							// Same timestamp as the previous commit.
							s.Data = append(s.Data, points.Point{Timestamp: ts + 1000, Value: 7})
						}
						batch[tenant] = append(batch[tenant], s)
					}
					rng.Shuffle(len(batch[tenant]), func(i, j int) {
						batch[tenant][i], batch[tenant][j] = batch[tenant][j], batch[tenant][i]
					})
				}
				return batch
			}
			appendHead := func(batch map[string][]prom.WriteSeries) int {
				t.Helper()
				head, count, err := prepareFloatHead(batch, overlaps)
				require.NoError(t, err)
				merged.AppendFloatHead(head)
				return count
			}
			next := group(0, 0)
			preserve := appendHead(next)
			for generation := range 3 {
				pending, count := next, preserve
				for commit := 1; commit < 5; commit++ {
					batch := group(generation, commit)
					count += appendHead(batch)
					for tenant, rows := range batch {
						pending[tenant] = append(pending[tenant], rows...)
					}
				}
				// Publish newer rows before the snapshot. They must survive
				// installation and belong only to the next generation.
				next = group(generation+1, 0)
				preserve = appendHead(next)
				want, _, err := prepareFloatHead(pending, overlaps)
				require.NoError(t, err)
				got, err := merged.PrepareFloatSealHead(count, pending, overlaps)
				require.NoError(t, err)
				seq := uint64(generation + 1)
				oldDir := filepath.Join(root, fmt.Sprintf("old-%d", seq))
				newDir := filepath.Join(root, fmt.Sprintf("new-%d", seq))
				for _, arm := range []struct {
					dir      string
					reader   *Reader
					head     FloatHead
					preserve int
				}{{oldDir, legacy, want, 0}, {newDir, merged, got, preserve}} {
					seal, err := PublishFloatSeal(ctx, arm.dir, id, seq, seq, arm.reader.WithFloatSealLabelBounds(arm.head), true)
					require.NoError(t, err)
					arm.reader.InstallFloatSeal(seal, arm.preserve)
					indexDir := arm.dir + "-index"
					require.NoError(t, os.Mkdir(indexDir, 0700))
					require.NoError(t, WriteFloatSealIndexes(ctx, indexDir, seal, false))
				}
				require.Equal(t, floatSealFiles(t, oldDir), floatSealFiles(t, newDir))
				require.Equal(t, floatSealFiles(t, oldDir+"-index"), floatSealFiles(t, newDir+"-index"))
				seal, err := OpenFloatSeal(ctx, newDir, id, seq, seq, true)
				require.NoError(t, err)
				reopened.InstallFloatSeal(seal, 0)
				for _, tenant := range tenants {
					req := prom.SelectRequest{Tenant: tenant, Start: 0, End: int64((generation+1)*width - 1)}
					answer := func(reader *Reader) []byte {
						t.Helper()
						rows, err := reader.Select(ctx, req)
						require.NoError(t, err)
						require.NotEmpty(t, rows)
						version, err := prom.ValidateSelectEncoding(ctx, rows, true)
						require.NoError(t, err)
						var body bytes.Buffer
						require.NoError(t, prom.WriteSelectEncoding(ctx, &body, rows, version))
						return body.Bytes()
					}
					expected := answer(legacy)
					require.Equal(t, expected, answer(merged))
					require.Equal(t, expected, answer(reopened))
				}
			}
		})
	}
}

func floatSealFiles(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	root := os.DirFS(dir)
	files := make(map[string][]byte)
	require.NoError(t, fs.WalkDir(root, ".", func(path string, entry fs.DirEntry, err error) error {
		if err != nil || entry.IsDir() {
			return err
		}
		files[path], err = fs.ReadFile(root, path)
		return err
	}))
	return files
}

func TestPublishedFloatSealHeadKeepsEncodedIdentity(t *testing.T) {
	const tenant = "tenant"
	canonical := prom.WriteSeries{Name: "tenant.metric.label:%2F", Data: []points.Point{{Timestamp: 1, Value: 1}}}
	alias := prom.WriteSeries{Name: "tenant.metric.label:%2f", Data: []points.Point{{Timestamp: 2, Value: 2}}}
	var parts []*sealedPart
	for _, series := range []prom.WriteSeries{canonical, alias} {
		head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{tenant: {series}})
		require.NoError(t, err)
		parts = append(parts, &head.blocks[0].part)
	}
	for _, overlaps := range []bool{false, true} {
		_, ok := mergeFloatHeadRows(tenant, parts, []prom.WriteSeries{canonical, alias}, overlaps)
		require.False(t, ok)
	}
}

// spec: Sealing 1 published writable head reuses its label-key array instead of building a second array from the batch.
func TestPerfSealReusesPublishedHeadKeys(t *testing.T) {
	const tenant = "one"
	batch := map[string][]prom.WriteSeries{tenant: {{
		Name: "one.metric.zone:west", Data: []points.Point{{Timestamp: 10, Value: 1}},
	}}}
	head, _, err := PrepareFloatHead(batch)
	require.NoError(t, err)
	reader := NewFloatReader(ReaderOptions{})
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	reader.AppendFloatHead(head)
	seal, err := reader.PrepareFloatSealHead(1, batch, false)
	require.NoError(t, err)
	require.Len(t, seal.blocks, 1)
	got, want := seal.blocks[0].part.keys, head.blocks[0].part.keys
	if len(got) != 1 || &got[0] != &want[0] {
		t.Fatal("sealing rebuilt the published head's label keys")
	}
}

// spec: Building 1 float head row from validated labels performs 0 canonical label decodes.
func TestPerfFloatHeadSkipsCanonicalLabelDecode(t *testing.T) {
	const tenant = "one"
	batch := map[string][]prom.WriteSeries{tenant: {{
		Name: "placeholder", Data: []points.Point{{Timestamp: 10, Value: 1}},
		HeadLabels: prom.NewWriteLabels(labels.FromStrings("__name__", "metric", "zone", "west"), 2),
	}}}
	head, _, err := PrepareFloatHead(batch)
	require.NoError(t, err)
	require.Len(t, head.blocks, 1)
	require.Len(t, head.blocks[0].part.keys, 1)
	require.Equal(t, "west", head.blocks[0].part.keys[0].Get("zone"))
}

// spec: Sealing 3 published batches with a repeated scalar series reuses the sample buffers of nonoverlapping series and preserves the merged samples.
func TestPerfArchiveSealReusesRepeatedScalarRows(t *testing.T) {
	const tenant = "tenant"
	const name = "tenant.metric.label:%2F"
	batches := [][]points.Point{
		{{Timestamp: 4, Value: 1}, {Timestamp: 7, Value: 5}},
		{{Timestamp: 2, Value: 6}, {Timestamp: 4, Value: math.NaN()}, {Timestamp: 7, Value: -1}},
		{{Timestamp: 3, Value: 8}, {Timestamp: 4, Value: 2}, {Timestamp: 7, Value: 9}},
	}
	var pending []prom.WriteSeries
	var parts []*sealedPart
	reader := NewFloatReader(ReaderOptions{})
	t.Cleanup(func() { require.NoError(t, reader.Close()) })
	var published []*points.Point
	for index, data := range batches {
		onlyHere := prom.Name(tenant, []prom.Label{{Name: prom.NameLabel, Value: fmt.Sprintf("unique_%d", index)}})
		series := []prom.WriteSeries{
			{Name: name, Data: data, Late: prom.NewLateSamples([]int64{4, 7})},
			{Name: onlyHere, Data: []points.Point{{Timestamp: int64(index + 1), Value: 20}}},
		}
		pending = append(pending, series...)
		head, _, err := PrepareArchiveFloatHead(map[string][]prom.WriteSeries{tenant: series})
		require.NoError(t, err)
		part := &head.blocks[0].part
		parts = append(parts, part)
		for _, row := range part.live {
			if len(row) == 1 {
				published = append(published, &row[0])
			}
		}
		reader.AppendFloatHead(head)
	}

	sealed, err := reader.PrepareFloatSealHead(len(batches), map[string][]prom.WriteSeries{tenant: pending}, true)
	require.NoError(t, err)
	require.Len(t, sealed.blocks, 1)
	merged := sealed.blocks[0].part
	expected, _, err := PrepareArchiveFloatHead(map[string][]prom.WriteSeries{tenant: pending})
	require.NoError(t, err)
	want := expected.blocks[0].part
	require.Equal(t, want.live, merged.live)
	require.Equal(t, want.runs, merged.runs)
	require.Equal(t, want.late, merged.late)
	require.Equal(t, want.headLabelCount, merged.headLabelCount)
	require.Len(t, published, len(batches))
	for _, sample := range published {
		if !slices.ContainsFunc(merged.live, func(row []points.Point) bool { return len(row) == 1 && &row[0] == sample }) {
			t.Fatalf("sealing copied the published sample buffer at timestamp %d", sample.Timestamp)
		}
	}

	// A head with an internal conflict has already discarded raw values.
	// In this case sealing must rebuild from the pending requests.
	pending[2].Data = append(slices.Clone(batches[1]), points.Point{Timestamp: 4, Value: 10})
	head, _, err := PrepareArchiveFloatHead(map[string][]prom.WriteSeries{tenant: pending[2:4]})
	require.NoError(t, err)
	parts[1] = &head.blocks[0].part
	_, ok := mergeFloatHeadRows(tenant, parts, pending, true)
	require.False(t, ok)
}

// spec: One pinned Prometheus Select does not block publication of the next writable head or see its new sample.
func TestPerfAppendFloatHeadWhileSelectPinned(t *testing.T) {
	ctx := t.Context()
	reader := NewFloatReader(ReaderOptions{})
	t.Cleanup(func() { require.NoError(t, reader.Close()) })

	const tenant = "tenant"
	headAt := func(timestamp int64) FloatHead {
		head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{
			tenant: {{Name: prom.Name(tenant, []prom.Label{{Name: "__name__", Value: "metric"}}), Data: []points.Point{{Timestamp: timestamp, Value: 1}}}},
		})
		require.NoError(t, err)
		return head
	}
	reader.AppendFloatHead(headAt(1))
	next := headAt(2)
	req := prom.SelectRequest{Tenant: tenant, Start: 0, End: 3}

	err := func() error {
		blocks, plan, err := reader.pinSelect(ctx, req)
		if err != nil {
			return err
		}
		defer reader.mu.RUnlock()

		published := make(chan struct{})
		go func() {
			reader.AppendFloatHead(next)
			close(published)
		}()
		select {
		case <-published:
		case <-time.After(500 * time.Millisecond):
			return errors.New("head publication waited for the pinned Select")
		}
		var accounting queryAccounting
		return reader.visitPinnedSelect(ctx, req, blocks, plan, &accounting, func(sets []storage.SeriesSet, _ selectPlan, windows *publicprom.ReadWindows) error {
			rows, err := collectSelectRows(ctx, sets, req, false, windows)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			require.Len(t, rows[0].Samples, 1)
			require.EqualValues(t, 1, rows[0].Samples[0].Timestamp)
			return nil
		})
	}()
	require.NoError(t, err)

	rows, err := reader.Select(ctx, req)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.Len(t, rows[0].Samples, 2)
	require.EqualValues(t, 2, rows[0].Samples[1].Timestamp)
}
