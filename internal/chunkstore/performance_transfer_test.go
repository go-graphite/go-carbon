package chunkstore

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"path/filepath"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
	whisper "github.com/go-graphite/go-whisper"
)

// spec: Decoding a merged transfer archive with 64 ordered stored points and 64 sidecar points uses at most 20 allocations.
func TestPerfTransferOverlayMerge(t *testing.T) {
	const now = 1000
	path := filepath.Join(t.TempDir(), "metric.wsp")
	retention := whisper.MustParseRetentionDefs("1s:1024s")
	clock := func() time.Time { return time.Unix(now, 0) }
	main, err := whisper.CreateWithOptions(path, retention, whisper.Average, 0.5,
		&whisper.Options{Compressed: true, OutOfOrder: true, PointsPerBlock: 64, Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	defer main.Close()
	stored := make([]*whisper.TimeSeriesPoint, 64)
	late := make([]whisper.TimeSeriesPoint, 64)
	for index := range stored {
		stored[index] = &whisper.TimeSeriesPoint{Time: now - 128 + index*2, Value: float64(index * 2)}
		late[index] = whisper.TimeSeriesPoint{Time: stored[index].Time + 1, Value: float64(index*2 + 1)}
	}
	if err := main.UpdateMany(stored); err != nil {
		t.Fatal(err)
	}
	sidecar, err := whisper.CreateWithOptions(whisper.OutOfOrderSidecarPath(path), retention, whisper.Average, 0.5,
		&whisper.Options{Now: clock})
	if err != nil {
		t.Fatal(err)
	}
	writeErr := sidecar.ReplaceArchivePoints(0, late)
	if err := errors.Join(writeErr, sidecar.Close()); err != nil {
		t.Fatal(err)
	}
	decode := func() {
		got, err := main.ArchivePointsWithRollups(0)
		if err != nil || len(got) != 128 {
			t.Fatalf("archive returned %d points: %v", len(got), err)
		}
		for index, point := range got {
			if point.Time != now-128+index || point.Value != float64(index) {
				t.Fatalf("point %d: %+v", index, point)
			}
		}
	}
	if allocations := testing.AllocsPerRun(20, decode); allocations > 20 {
		t.Fatalf("archive merge allocations = %.0f, want at most 20", allocations)
	}
}

type perfTransferReader struct {
	pebble.Reader
	reads int
}

func (reader *perfTransferReader) Get(key []byte) ([]byte, io.Closer, error) {
	reader.reads++
	return reader.Reader.Get(key)
}

type perfTransferCodec struct {
	ContinuationCodec
	reader *perfTransferReader
	target uint64
	reads  int
	stop   error
}

func (*perfTransferCodec) Create(_ context.Context, kv ContinuationIO, _ Metadata, _ func() time.Time) error {
	return errors.Join(kv.Set([]byte("archive/first"), []byte{1}), kv.Set([]byte("archive/second"), []byte{2}))
}

func (codec *perfTransferCodec) Snapshot(_ context.Context, kv ContinuationIO, meta Metadata, _ func() time.Time) (Snapshot, error) {
	for index, key := range []string{"archive/first", "archive/second"} {
		before := codec.reader.reads
		value, err := kv.Get([]byte(key))
		if err != nil || len(value) != 1 || value[0] != byte(index+1) {
			return Snapshot{}, errors.Join(ErrFormat, err)
		}
		if index == 1 && meta.ID == codec.target {
			codec.reads = codec.reader.reads - before
			return Snapshot{}, codec.stop
		}
	}
	return Snapshot{}, nil
}

// spec: Decoding a second archive from an immutable transfer record issues 0 extra store reads.
func TestPerfTransferImmutableReads(t *testing.T) {
	codec := &perfTransferCodec{stop: errors.New("target decoded")}
	store, err := Open("/store", Options{fs: vfs.NewMem(), ExactBlocks: true, Continuation: codec})
	if err != nil {
		t.Fatal(err)
	}
	defer closeTestStore(t, store)
	meta, err := store.Create(t.Context(), MetricConfig{Name: "metric", Retentions: []Retention{{Step: 1, Count: 64}, {Step: 4, Count: 64}}, AggregationMethod: Average})
	if err != nil {
		t.Fatal(err)
	}
	view := store.db.NewSnapshot()
	defer view.Close()
	codec.target, codec.reader = meta.ID, &perfTransferReader{Reader: view}
	walk := &transferReader{reader: view, native: true}
	defer walk.close()
	record, err := store.transferFromLimit(t.Context(), view, meta, 4096, walk)
	if err != nil {
		t.Fatal(err)
	}
	reserved := meta
	reserved.ID++
	_, err = store.prepareTransfer(t.Context(), []TransferMetric{record}, []Metadata{reserved}, codec.reader)
	if !errors.Is(err, codec.stop) || codec.reads != 0 {
		t.Fatalf("target decode made %d extra store reads: %v", codec.reads, err)
	}
}

// spec: Merging sorted histories of 64 points each allocates at most 1 output buffer.
func TestPerfTransferSortedUnion(t *testing.T) {
	file, err := parser.ParseFile(token.NewFileSet(), "transfer.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	usesSortedUnion := false
	for _, declaration := range file.Decls {
		method, ok := declaration.(*ast.FuncDecl)
		if !ok || method.Name.Name != "prepareTransfer" {
			continue
		}
		ast.Inspect(method.Body, func(node ast.Node) bool {
			if call, ok := node.(*ast.CallExpr); ok {
				if callee, ok := call.Fun.(*ast.Ident); ok {
					usesSortedUnion = usesSortedUnion || callee.Name == "nativeArchiveUnionInto" || callee.Name == "nativeArchiveUnion"
					if callee.Name == "fillArchive" {
						t.Error("transfer uses the map-backed archive union")
					}
				}
			}
			return true
		})
	}
	if !usesSortedUnion {
		t.Fatal("transfer does not use the sorted archive union")
	}

	retention := Retention{Step: 1, Count: 256}
	source := Archive{Retention: retention, Points: make([]Point, 64)}
	target := Archive{Retention: retention, Points: make([]Point, 64)}
	for index := range source.Points {
		source.Points[index] = Point{Timestamp: int64(2*index + 1), Value: float64(index)}
		target.Points[index] = Point{Timestamp: int64(2*index + 2), Value: float64(index)}
	}
	scratch := make([]Point, 0, 128)
	check := func(buffer []Point) {
		merged, _, _, err := nativeArchiveUnionInto(source, target, buffer, false)
		if err != nil || len(merged) != 128 {
			t.Fatalf("merged %d points: %v", len(merged), err)
		}
		for index, point := range merged {
			if point.Timestamp != int64(index+1) || point.Value != float64(index/2) {
				t.Fatalf("point %d: %+v", index, point)
			}
		}
	}
	if cold, warm := testing.AllocsPerRun(20, func() { check(nil) }), testing.AllocsPerRun(20, func() { check(scratch) }); cold > 1 || warm != 0 {
		t.Fatalf("sorted union allocated %.0f cold and %.0f with a buffer", cold, warm)
	}
}
