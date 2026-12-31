package v2convert_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2convert"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

var (
	february = time.Date(2025, 2, 1, 0, 0, 0, 0, time.UTC).Unix()
	january  = time.Date(2025, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func checkpointFiles(t *testing.T, dir string) []v2convert.File {
	t.Helper()
	entries, err := os.ReadDir(dir)
	check(t, err)
	var result []v2convert.File
	for _, entry := range entries {
		data, err := os.ReadFile(filepath.Join(dir, entry.Name()))
		check(t, err)
		result = append(result, v2convert.File{
			Name: entry.Name(), SHA256: fmt.Sprintf("%x", sha256.Sum256(data)), Bytes: uint64(len(data)),
		})
	}
	return result
}

func makeCheckpoint(t *testing.T) (string, v2convert.Plan, []chunkstore.Snapshot) {
	t.Helper()
	now := time.Unix(february+60, 321)
	base := t.TempDir()
	store, err := chunkstore.Open(filepath.Join(base, "writer"), chunkstore.Options{
		ExactBlocks: true, Now: func() time.Time { return now },
	})
	check(t, err)
	t.Cleanup(func() { check(t, store.Close()) })
	var snapshots []chunkstore.Snapshot
	for i, name := range []string{"test.archive", "test.empty"} {
		cfg := chunkstore.MetricConfig{
			Name: name, Retentions: []chunkstore.Retention{{Step: 10, Count: 1200}, {Step: 60, Count: 3000}},
			AggregationMethod: chunkstore.First, XFilesFactor: 0.375,
		}
		s := chunkstore.Snapshot{
			Metadata: chunkstore.Metadata{MetricConfig: cfg},
			Archives: []chunkstore.Archive{{Retention: cfg.Retentions[0]}, {Retention: cfg.Retentions[1]}},
		}
		if i == 0 {
			s.Archives[0].Points = []chunkstore.Point{
				{Timestamp: february - 10, Value: math.Float64frombits(0x8000000000000000)},
				{Timestamp: february, Value: math.Float64frombits(0x7ff80000000000a1)},
				{Timestamp: february + 10, Value: math.Inf(1)},
				{Timestamp: february + 20, Value: math.Inf(-1)},
				{Timestamp: february + 30, Value: math.Float64frombits(0xfff00000000000b2)},
			}
			s.Archives[1].Points = []chunkstore.Point{{Timestamp: february - 60, Value: 13.25}}
		}
		created, err := store.CreateFromSnapshot(t.Context(), s)
		check(t, err)
		s.Metadata = created
		snapshots = append(snapshots, s)
	}
	check(t, store.Flush())
	dir := filepath.Join(base, "checkpoint")
	check(t, store.Checkpoint(dir))
	plan := v2convert.Plan{
		Version: 1, Group: "example/group", Incarnation: v2part.PartID{1}, Part: v2part.PartID{2},
		Stream: "example-stream", Order: 41, Now: now.Unix(),
		Names: []string{"test.empty", "test.archive"}, Files: checkpointFiles(t, dir),
	}
	return dir, plan, snapshots
}

func TestConvertCheckpointRowsAndPolicies(t *testing.T) {
	checkpoint, plan, snapshots := makeCheckpoint(t)
	dest := t.TempDir()
	receipt, err := v2convert.Convert(t.Context(), checkpoint, dest, plan, 1<<20)
	check(t, err)
	if receipt.Records != 9 || len(receipt.Files) != 6 || !slices.Equal(receipt.Names, []string{"test.archive", "test.empty"}) {
		t.Fatalf("unexpected receipt: %+v", receipt)
	}
	if after := checkpointFiles(t, checkpoint); !reflect.DeepEqual(after, plan.Files) {
		t.Fatal("the converter modified checkpoint files")
	}
	root, err := os.OpenRoot(dest)
	check(t, err)
	t.Cleanup(func() { check(t, root.Close()) })
	canonicalConfig := []byte(`{"Archives":[{"Step":10,"Count":1200},{"Step":60,"Count":3000}],"Method":6,"XFilesFactor":0.375}`)
	policies := []v2part.ArchivePolicy{
		{Archive: 0, Digest: sha256.Sum256(canonicalConfig), Definition: canonicalConfig},
		{Archive: 1, Digest: sha256.Sum256(canonicalConfig), Definition: canonicalConfig},
	}
	want := make(map[v2part.Key][]byte)
	for _, snapshot := range snapshots {
		name := snapshot.Metadata.Name
		key := v2part.Key{Group: plan.Group, Part: plan.Part, Metric: v2part.ID(name), VShard: partsformat.Route(v2part.ID(name))}
		months := []int64{0}
		newest := int64(0)
		if name == "test.archive" {
			months = []int64{january, february}
			newest = february + 30
		}
		for i, archive := range snapshot.Archives {
			for _, point := range archive.Points {
				key.Partition = february
				if point.Timestamp < february {
					key.Partition = january
				}
				key.Archive = uint32(i)
				key.BlockStart = point.Timestamp / int64(archive.Retention.Step) % int64(archive.Retention.Count)
				buf := bytes.NewBuffer([]byte{1, 0})
				check(t, binary.Write(buf, binary.BigEndian, []uint64{uint64(point.Timestamp), math.Float64bits(point.Value), 41}))
				want[key] = buf.Bytes()
			}
		}
		for _, month := range months {
			key.Partition, key.Archive, key.BlockStart = month, v2part.MetadataArchive, 0
			policy := []byte(fmt.Sprintf(`{"Name":%q,"Group":"example/group","Config":%s}`, name, canonicalConfig))
			frontier := bytes.NewBufferString("sealed-archive-policy-v1")
			check(t, binary.Write(frontier, binary.BigEndian, []uint32{6, math.Float32bits(0.375)}))
			check(t, binary.Write(frontier, binary.BigEndian, []uint64{10, 1200, 60, 3000}))
			digest := sha256.Sum256(frontier.Bytes())
			buf := bytes.NewBuffer([]byte{'R', 'U', 'M', 3, 3, 0})
			check(t, binary.Write(buf, binary.BigEndian, []uint64{
				snapshot.Metadata.ID, 41, uint64(newest), uint64(snapshot.Metadata.LastUpdate.UnixNano()),
				snapshot.Metadata.Revision, 0, 0, 0,
			}))
			buf.Write(digest[:])
			check(t, binary.Write(buf, binary.BigEndian, uint32(len(policy))))
			buf.Write(policy)
			want[key] = buf.Bytes()
		}
	}
	for _, file := range receipt.Files {
		data, err := root.ReadFile(file.Name)
		check(t, err)
		if sum := sha256.Sum256(data); file.SHA256 != hex.EncodeToString(sum[:]) || uint64(len(data)) != file.Bytes {
			t.Fatalf("receipt fingerprint differs for %s", file.Name)
		}
		if !strings.HasSuffix(file.Name, ".descriptor") {
			continue
		}
		d, err := v2part.ParseDescriptor(data)
		check(t, err)
		if d.Encoding != "core-rollup-v1" || d.Source != receipt.Source || !reflect.DeepEqual(d.Coverage.Policies, policies) {
			t.Fatalf("descriptor policy or provenance differs: %+v", d)
		}
		sst := strings.TrimSuffix(file.Name, ".descriptor")
		header, err := v2part.Inspect(t.Context(), root, sst, &d)
		check(t, err)
		if header.SHA256 != d.SHA256 || header.Records != d.Coverage.Records {
			t.Fatalf("inventory did not verify %s: %+v", sst, header)
		}
		_, err = v2part.Scan(t.Context(), root, sst, d, func(row v2part.Row) error {
			key, err := partsformat.Decode(row.Key)
			if err != nil {
				return err
			}
			expected, ok := want[key]
			if !ok || !bytes.Equal(row.Value, expected) {
				return fmt.Errorf("unexpected key/value %v: got %x want %x", key, row.Value, expected)
			}
			delete(want, key)
			return nil
		})
		check(t, err)
	}
	if len(want) != 0 {
		t.Fatalf("%d expected rows missing", len(want))
	}
	report, err := root.ReadFile("receipt.json")
	check(t, err)
	var parsed v2convert.Receipt
	check(t, json.Unmarshal(report, &parsed))
	if !reflect.DeepEqual(parsed, receipt) {
		t.Fatal("receipt differs on disk")
	}
	retry := filepath.Join(t.TempDir(), "retry")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := v2convert.Convert(ctx, checkpoint, retry, plan, 1<<20); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled conversion returned %v", err)
	}
	if _, err := os.Stat(retry); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("canceled conversion created a destination: %v", err)
	}
	slices.Reverse(plan.Names)
	slices.Reverse(plan.Files)
	again, err := v2convert.Convert(t.Context(), checkpoint, retry, plan, 1<<20)
	check(t, err)
	if !reflect.DeepEqual(again, receipt) {
		t.Fatal("retry with reordered input changed the receipt or part bytes")
	}
}

func TestConvertFailureKeepsDestination(t *testing.T) {
	checkpoint, plan, _ := makeCheckpoint(t)
	base := t.TempDir()
	dest := filepath.Join(base, "out")
	check(t, os.Mkdir(dest, 0700))
	keep := filepath.Join(dest, "keep")
	check(t, os.WriteFile(keep, []byte("keep"), 0600))
	try := func(input, output, message string, plan v2convert.Plan, maxBytes int64) {
		t.Helper()
		_, err := v2convert.Convert(t.Context(), input, output, plan, maxBytes)
		if err == nil || !strings.Contains(err.Error(), message) {
			t.Fatalf("expected %q, got %v", message, err)
		}
	}
	try(checkpoint, dest, "not empty", plan, 1<<20)
	data, err := os.ReadFile(keep)
	check(t, err)
	if string(data) != "keep" {
		t.Fatal("converter overwrote an unrelated file")
	}
	check(t, os.Remove(keep))
	try(checkpoint, filepath.Join(checkpoint, "out"), "disjoint", plan, 1<<20)
	try(filepath.Join(base, "missing"), dest, "no such file", plan, 1<<20)
	try(checkpoint, dest, "materialized row byte limit", plan, 1)
	bad := plan
	bad.Names = []string{"test.missing"}
	try(checkpoint, dest, "test.missing", bad, 1<<20)
	bad.Names = []string{"test.archive", "test.archive"}
	try(checkpoint, dest, "duplicate metric", bad, 1<<20)
	bad = plan
	bad.Files = slices.Clone(plan.Files)
	bad.Files[0].SHA256 = strings.Repeat("0", 64)
	try(checkpoint, dest, "checksum mismatch", bad, 1<<20)
	var manifest string
	for _, file := range plan.Files {
		if strings.HasPrefix(file.Name, "MANIFEST-") {
			manifest = file.Name
			break
		}
	}
	check(t, os.Remove(filepath.Join(checkpoint, manifest)))
	try(checkpoint, dest, "checkpoint entry", plan, 1<<20)
	bad = plan
	bad.Files = checkpointFiles(t, checkpoint)
	if _, err := v2convert.Convert(t.Context(), checkpoint, dest, bad, 1<<20); err == nil {
		t.Fatal("an inventory of a torn checkpoint passed the native reader")
	}
	entries, err := os.ReadDir(base)
	check(t, err)
	if len(entries) != 1 || entries[0].Name() != "out" {
		t.Fatalf("failed conversion left staging files: %v", entries)
	}
	entries, err = os.ReadDir(dest)
	check(t, err)
	if len(entries) != 0 {
		t.Fatalf("failed conversion published %v", entries)
	}
	if _, err := os.Stat(filepath.Join(checkpoint, "LOCK")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("conversion created a source lock: %v", err)
	}
}

func TestConvertClassicClosed(t *testing.T) {
	checkpoint, plan, _ := makeCheckpoint(t)
	plan.RollupPolicy = v2convert.ClassicClosed
	dest := filepath.Join(t.TempDir(), "seal")
	receipt, err := v2convert.Convert(t.Context(), checkpoint, dest, plan, 1<<20)
	check(t, err)
	if receipt.RollupPolicy != plan.RollupPolicy || receipt.Records != 10 {
		t.Fatalf("unexpected rollup receipt: %+v", receipt)
	}
	coarse := func(dir string, receipt v2convert.Receipt) map[int64]uint64 {
		t.Helper()
		root, err := os.OpenRoot(dir)
		check(t, err)
		defer root.Close()
		seen := map[int64]uint64{}
		for _, file := range receipt.Files {
			if !strings.HasSuffix(file.Name, ".descriptor") {
				continue
			}
			raw, err := root.ReadFile(file.Name)
			check(t, err)
			d, err := v2part.ParseDescriptor(raw)
			check(t, err)
			_, err = v2part.Scan(t.Context(), root, strings.TrimSuffix(file.Name, ".descriptor"), d, func(row v2part.Row) error {
				k, err := partsformat.Decode(row.Key)
				if err != nil {
					return err
				}
				if k.Archive != 1 {
					return nil
				}
				if k.Metric != "test.archive" || len(row.Value) != 26 || row.Value[0] != 1 ||
					row.Value[1] != 0 || binary.BigEndian.Uint64(row.Value[18:]) != plan.Order {
					return fmt.Errorf("invalid singleton %v: %x", k, row.Value)
				}
				ts := int64(binary.BigEndian.Uint64(row.Value[2:10]))
				if k.BlockStart != ts/60%3000 {
					return fmt.Errorf("invalid physical slot for timestamp %d: %v", ts, k)
				}
				if _, exists := seen[ts]; exists {
					return fmt.Errorf("duplicate coarse timestamp %d", ts)
				}
				seen[ts] = binary.BigEndian.Uint64(row.Value[10:])
				return nil
			})
			check(t, err)
		}
		return seen
	}
	want := map[int64]uint64{february - 60: math.Float64bits(13.25), february: 0x7ff80000000000a1}
	if got := coarse(dest, receipt); !reflect.DeepEqual(got, want) {
		t.Fatalf("coarse cells = %x, want %x", got, want)
	}
	slices.Reverse(plan.Files)
	slices.Reverse(plan.Names)
	again, err := v2convert.Convert(t.Context(), checkpoint, filepath.Join(t.TempDir(), "again"), plan, 1<<20)
	check(t, err)
	if !reflect.DeepEqual(again, receipt) {
		t.Fatal("retry changed the archive fingerprints or receipt")
	}
	plan.Now--
	dest = filepath.Join(t.TempDir(), "before-close")
	before, err := v2convert.Convert(t.Context(), checkpoint, dest, plan, 1<<20)
	check(t, err)
	delete(want, february)
	if got := coarse(dest, before); !reflect.DeepEqual(got, want) {
		t.Fatalf("sealed an open window: %x, want %x", got, want)
	}
	if after := checkpointFiles(t, checkpoint); !slices.Equal(after, slices.SortedFunc(slices.Values(plan.Files), func(a, b v2convert.File) int {
		return strings.Compare(a.Name, b.Name)
	})) {
		t.Fatal("the converter modified checkpoint files")
	}
}

func TestConvertRejectsInvalidRollupPolicy(t *testing.T) {
	checkpoint, plan, _ := makeCheckpoint(t)
	dest := filepath.Join(t.TempDir(), "out")
	plan.RollupPolicy = "unknown"
	if _, err := v2convert.Convert(t.Context(), checkpoint, dest, plan, 1<<20); err == nil ||
		!strings.Contains(err.Error(), "unknown converter rollup policy") {
		t.Fatalf("unknown rollup policy: %v", err)
	}
	plan.RollupPolicy = v2convert.ClassicClosed
	plan.Now = math.MaxUint32 + 1
	if _, err := v2convert.Convert(t.Context(), checkpoint, dest, plan, 1<<20); err == nil ||
		!strings.Contains(err.Error(), "outside the archive timestamp range") {
		t.Fatalf("invalid rollup clock: %v", err)
	}
	if _, err := os.Stat(dest); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("invalid policy created a destination: %v", err)
	}
}

func TestConvertDenseMatchesSingleton(t *testing.T) {
	checkpoint, plan, _ := makeCheckpoint(t)
	base := t.TempDir()
	plain, dense, dict := filepath.Join(base, "plain"), filepath.Join(base, "dense"), filepath.Join(base, "dictionary")
	singleton, err := v2convert.ConvertWithDictionary(t.Context(), checkpoint, plain, dict, plan, 1<<20)
	check(t, err)
	packed, err := v2convert.ConvertWithLayout(t.Context(), checkpoint, dense, dict, v2convert.DenseLayout, plan, 1<<20)
	check(t, err)
	if packed.PartLayout != v2convert.DenseLayout || singleton.PartLayout != "" || packed.Records != singleton.Records ||
		packed.CheckpointSHA256 != singleton.CheckpointSHA256 || !slices.Equal(packed.Dictionary, singleton.Dictionary) {
		t.Fatalf("dense export changed the logical receipt: %+v", packed)
	}
	straight, err := os.OpenRoot(plain)
	check(t, err)
	defer straight.Close()
	compact, err := os.OpenRoot(dense)
	check(t, err)
	defer compact.Close()
	readDescriptor := func(root *os.Root, name string) v2part.Descriptor {
		t.Helper()
		b, err := root.ReadFile(name)
		check(t, err)
		d, err := v2part.ParseDescriptor(b)
		check(t, err)
		return d
	}
	for _, f := range singleton.Files {
		if !strings.HasSuffix(f.Name, ".descriptor") {
			continue
		}
		name := strings.TrimSuffix(f.Name, ".descriptor")
		d := readDescriptor(compact, f.Name)
		sd := readDescriptor(straight, f.Name)
		if d.Scope != sd.Scope || d.Source != sd.Source || !reflect.DeepEqual(d.Coverage.Policies, sd.Coverage.Policies) {
			t.Fatal("dense part changed scope, source or policy")
		}
		var reference []v2part.Row
		_, err := v2part.Scan(t.Context(), straight, name, sd, func(row v2part.Row) error {
			reference = append(reference, v2part.Row{Key: bytes.Clone(row.Key), Value: bytes.Clone(row.Value)})
			return nil
		})
		check(t, err)
		index := 0
		_, err = v2part.ScanDense(t.Context(), compact, name, d, v2part.ReadPortable, func(row v2part.Row) error {
			if index >= len(reference) || !bytes.Equal(row.Key, reference[index].Key) || !bytes.Equal(row.Value, reference[index].Value) {
				return fmt.Errorf("row %d differs", index)
			}
			index++
			return nil
		})
		check(t, err)
		if index != len(reference) {
			t.Fatalf("dense part is missing %d rows", len(reference)-index)
		}
	}
}
