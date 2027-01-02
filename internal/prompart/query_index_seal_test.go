package prompart

import (
	"bytes"
	"context"
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/labels"
)

// Reference the pre-sizing builder's symbol order, row offsets and postings.
func referenceSealIndex(keys []labels.Labels) queryIndex {
	q := queryIndex{offsets: []uint32{0}, metrics: make(map[string][]rowRange)}
	ids := make(map[string]uint32)
	symbol := func(text string) uint32 {
		if id, ok := ids[text]; ok {
			return id
		}
		id := uint32(len(q.symbols))
		ids[text] = id
		q.symbols = append(q.symbols, strings.Clone(text))
		return id
	}
	for i, key := range keys {
		var metric string
		key.Range(func(l labels.Label) {
			q.pairs = append(q.pairs, symbol(l.Name), symbol(l.Value))
			if l.Name == prom.NameLabel {
				metric = l.Value
			}
		})
		q.offsets = append(q.offsets, uint32(len(q.pairs)))
		ranges := q.metrics[metric]
		row := uint32(i)
		if last := len(ranges) - 1; last >= 0 && ranges[last].end == row {
			ranges[last].end++
		} else {
			q.metrics[metric] = append(ranges, rowRange{row, row + 1})
		}
	}
	return q
}

func buildSealTestIndex(ctx context.Context, keys []labels.Labels) *queryIndex {
	b, err := newSealQueryIndexBuilder(ctx, keys)
	if err != nil {
		panic(err)
	}
	var row []byte
	for _, key := range keys {
		row = b.appendSealRowKey(row[:0], key)
	}
	return b.finishSeal()
}

func sealIndexKeys(rows int) []labels.Labels {
	keys := make([]labels.Labels, rows)
	for i := range keys {
		keys[i] = labels.FromStrings("__name__", "metric", "instance", strconv.Itoa(i), "zone", "")
	}
	return keys
}

func TestSealRowKeyMatchesSourceEncoding(t *testing.T) {
	builder := labels.NewScratchBuilder(130)
	var original []prom.Label
	for i := range 130 {
		name, value := fmt.Sprintf("label_%03d", i), strings.Repeat("ø", i)
		builder.Add(name, value)
		original = append(original, prom.Label{Name: name, Value: value})
	}
	key := builder.Labels()
	index, err := newSealQueryIndexBuilder(t.Context(), []labels.Labels{key})
	if err != nil {
		t.Fatal(err)
	}
	want := appendSourceRowKey([]byte("prefix"), original)
	for _, b := range []*queryIndexBuilder{nil, &index} {
		got := b.appendSealRowKey([]byte("prefix"), key)
		if !bytes.Equal(got, want) {
			t.Fatal("seal row key differs from the source key")
		}
	}
}

func TestSizedSealQueryIndex(t *testing.T) {
	t.Parallel()
	wide := labels.NewScratchBuilder(130)
	wide.Add(prom.NameLabel, "wide")
	for i := 1; i < 130; i++ {
		wide.Add("name"+strconv.Itoa(i), "value"+strconv.Itoa(i))
	}
	wide.Sort()
	repeated := []labels.Labels{
		labels.FromStrings("__name__", "a", "empty", ""),
		labels.FromStrings("__name__", "a", "empty", "", "third", "a"),
		labels.FromStrings("__name__", "b", "empty", ""),
		labels.FromStrings("__name__", "a", "empty", ""),
		labels.FromStrings("empty", ""), // metric absent
		labels.FromStrings("__name__", "", "empty", "another"),
	}
	for _, tc := range []struct {
		name string
		keys []labels.Labels
	}{
		{"single", repeated[:1]},
		{"repeated and disjoint", repeated},
		{"wide label count", []labels.Labels{wide.Labels()}},
		{"full seal", sealIndexKeys(131072)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := referenceSealIndex(tc.keys)
			got := buildSealTestIndex(t.Context(), tc.keys)
			if !slices.Equal(got.offsets, want.offsets) || !slices.Equal(got.pairs, want.pairs) ||
				!slices.Equal(got.symbols, want.symbols) || !maps.EqualFunc(got.metrics, want.metrics, slices.Equal) {
				t.Fatal("index offsets, pairs, symbols or postings differ from the reference")
			}
			if cap(got.offsets) != len(got.offsets) || cap(got.pairs) != len(got.pairs) ||
				cap(got.symbols) != len(got.symbols) {
				t.Fatal("index retained unused row or symbol capacity")
			}
			compact := compactFloatIndex(got)
			builder := labels.NewScratchBuilder(130)
			for i, key := range tc.keys {
				if !labels.Equal(key, got.labelsAt(i, &builder)) || !labels.Equal(key, compact.labelsAt(i, &builder)) {
					t.Fatalf("row %d differs from its source labels", i)
				}
			}
		})
	}
}

// spec: Building and compacting an 8,192-row Prometheus seal index takes at most 1,024 heap allocations.
func TestPerfSizedSealIndexAllocations(t *testing.T) {
	keys := sealIndexKeys(8192)
	context := t.Context()
	allocs := testing.AllocsPerRun(3, func() {
		compactFloatIndex(buildSealTestIndex(context, keys))
	})
	if allocs > float64(len(keys))/8 {
		t.Fatalf("allocated %.0f times for %d rows", allocs, len(keys))
	}
}

func TestSizedSealBytesAndRestart(t *testing.T) {
	const tenant = "tenant"
	name := func(value string) string {
		return prom.Name(tenant, []prom.Label{{Name: prom.NameLabel, Value: "metric"}, {Name: "label", Value: value}})
	}
	data := []points.Point{{Timestamp: 4, Value: 4}, {Timestamp: 8, Value: 8}, {Timestamp: 99, Value: 99}}
	head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{tenant: {
		{Name: name("first"), Data: data[:2]},
		{Name: name("second"), Data: []points.Point{{Timestamp: 5, Value: 5}}},
		{Name: name("first"), Data: []points.Point{{Timestamp: 7, Value: 7}}},
		{Name: name("first"), Data: []points.Point{{Timestamp: 9, Value: 9}}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if data[2].Timestamp != 99 || data[0].Timestamp != 4 || data[1].Timestamp != 8 {
		t.Fatalf("head wrote into receiver storage: %v", data)
	}

	selectRows := func(r *Reader) []prom.SelectSeries {
		rows, err := r.Select(t.Context(), prom.SelectRequest{Tenant: tenant, Start: 0, End: 10,
			Matchers: []prom.Matcher{{Name: prom.NameLabel, Value: "metric", Type: "="}}})
		if err != nil {
			t.Fatal(err)
		}
		return rows
	}
	live := NewFloatReader(ReaderOptions{})
	t.Cleanup(func() { _ = live.Close() })
	live.AppendFloatHead(head)
	want := selectRows(live)
	if len(want) != 2 || len(want[0].Samples) != 4 {
		t.Fatalf("unexpected head rows: %v", want)
	}

	parent := t.TempDir()
	id := v2part.PartID{1}
	dense, indexed := filepath.Join(parent, "full"), filepath.Join(parent, "compact")
	var checkpoints []string
	for _, instance := range []struct {
		dir     string
		indexed bool
	}{{dense, false}, {indexed, true}} {
		seal, err := PublishFloatSeal(t.Context(), instance.dir, id, 1, 2, head, instance.indexed)
		if err != nil {
			t.Fatal(err)
		}
		r := NewFloatReader(ReaderOptions{})
		t.Cleanup(func() { _ = r.Close() })
		r.InstallFloatSeal(seal, 0)
		if got := selectRows(r); !reflect.DeepEqual(got, want) {
			t.Fatalf("sealed rows differ: %v != %v", got, want)
		}
		checkpoint := t.TempDir()
		if err := WriteFloatSealIndexes(t.Context(), checkpoint, seal, false); err != nil {
			t.Fatal(err)
		}
		checkpoints = append(checkpoints, checkpoint)
		reopened, err := OpenCheckpointFloatSeal(t.Context(), instance.dir, checkpoint, id, 1, 2, true)
		if err != nil {
			t.Fatal(err)
		}
		restart := NewFloatReader(ReaderOptions{})
		t.Cleanup(func() { _ = restart.Close() })
		restart.InstallFloatSeal(reopened, 0)
		if got := selectRows(restart); !reflect.DeepEqual(got, want) {
			t.Fatalf("restart rows differ: %v != %v", got, want)
		}
	}

	checkFiles := func(left, right string) {
		files := func(dir string) map[string][]byte {
			out := make(map[string][]byte)
			err := fs.WalkDir(os.DirFS(dir), ".", func(path string, entry fs.DirEntry, err error) error {
				if err != nil || entry.IsDir() {
					return err
				}
				out[path], err = os.ReadFile(filepath.Join(dir, path))
				return err
			})
			if err != nil {
				t.Fatal(err)
			}
			return out
		}
		first, second := files(left), files(right)
		if len(first) != len(second) {
			t.Fatalf("file counts differ for %s and %s", left, right)
		}
		for name, contents := range first {
			if other, ok := second[name]; !ok || !bytes.Equal(contents, other) {
				t.Fatalf("file %s differs", name)
			}
		}
	}
	checkFiles(dense, indexed)
	checkFiles(checkpoints[0], checkpoints[1])
}
