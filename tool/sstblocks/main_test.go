package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/objstorage/objstorageprovider"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/cockroachdb/pebble/vfs"
)

func TestInspectGeneratedSST(t *testing.T) {
	for _, compression := range []sstable.Compression{sstable.NoCompression, sstable.SnappyCompression, sstable.ZstdCompression} {
		for _, indexSize := range []int{128, 1 << 20} {
			t.Run(fmt.Sprintf("%s/index%d", compression, indexSize), func(t *testing.T) {
				dir := t.TempDir()
				path := filepath.Join(dir, "000001.sst")
				f, err := vfs.Default.Create(path)
				if err != nil {
					t.Fatal(err)
				}
				w := sstable.NewWriter(objstorageprovider.NewFileWritable(f), sstable.WriterOptions{
					Compression: compression, BlockSize: 128, IndexBlockSize: indexSize,
					FilterPolicy: bloom.FilterPolicy(10), FilterType: sstable.TableFilter,
					MergerName: "go-carbon.chunks.exact.v1",
				})
				for i := range 4000 {
					if err = w.Set([]byte(fmt.Sprintf("metric.long.repeated.prefix.%08d", i)), []byte("stored value")); err != nil {
						t.Fatal(err)
					}
				}
				if err = w.Close(); err != nil {
					t.Fatal(err)
				}
				before, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				r, err := inspect(path, "")
				if err != nil {
					t.Fatal(err)
				}
				if r.Size != uint64(len(before)) || r.NumDataBlocks == 0 || r.Decoded.Filter == 0 || r.Decoded.Properties == 0 || r.Decoded.IndexPartition == 0 {
					t.Fatalf("missing sizes: %+v", r)
				}
				if (indexSize == 128) != (r.IndexPartitions > 0) {
					t.Fatalf("unexpected partitions: %+v", r)
				}
				// Use Pebble's full Layout implementation as an independent oracle.
				rf, err := os.Open(path)
				if err != nil {
					t.Fatal(err)
				}
				readable, err := sstable.NewSimpleReadable(rf)
				if err != nil {
					t.Fatal(err)
				}
				reader, err := sstable.NewReader(readable, sstable.ReaderOptions{MergerName: "go-carbon.chunks.exact.v1", Filters: map[string]sstable.FilterPolicy{"rocksdb.BuiltinBloomFilter": bloom.FilterPolicy(10)}})
				if err != nil {
					t.Fatal(err)
				}
				layout, err := reader.Layout()
				if err != nil {
					t.Fatal(err)
				}
				var largest uint64
				for _, h := range layout.Index {
					largest = max(largest, h.Length)
				}
				if r.Disk.TopIndex != layout.TopIndex.Length || r.Disk.IndexPartition != largest || r.Disk.Filter != layout.Filter.Length || r.Disk.Properties != layout.Properties.Length {
					t.Fatalf("layout mismatch: %+v vs top=%d partition=%d filter=%d properties=%d", r.Disk, layout.TopIndex.Length, largest, layout.Filter.Length, layout.Properties.Length)
				}
				if compression == sstable.SnappyCompression && r.IndexPartitions > 0 && r.Decoded.TopIndex <= r.Disk.TopIndex {
					t.Fatal("expected compressed index to expand")
				}
				if err = reader.Close(); err != nil {
					t.Fatal(err)
				}
				var out bytes.Buffer
				if err = run(&out, dir, ""); err != nil {
					t.Fatal(err)
				}
				dec := json.NewDecoder(&out)
				var emitted fileReport
				var s summary
				if err = dec.Decode(&emitted); err != nil {
					t.Fatal(err)
				}
				if err = dec.Decode(&s); err != nil {
					t.Fatal(err)
				}
				if s.Count != 1 || s.Errors != 0 || s.Max.Decoded != r.Decoded {
					t.Fatalf("bad summary: %+v", s)
				}
				after, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				entries, err := os.ReadDir(dir)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(before, after) || len(entries) != 1 {
					t.Fatal("inspection modified the directory or SST")
				}
			})
		}
	}
}

func TestSummaryUsesSingleDecodedBlocks(t *testing.T) {
	s := summary{OverMiB: map[int]int{}}
	s.add(fileReport{IndexSize: 900 * mib, Decoded: blocks{TopIndex: 285 * mib, IndexPartition: 1025 * mib}})
	s.add(fileReport{IndexSize: 900 * mib, Decoded: blocks{TopIndex: 128 * mib}})
	if s.OverMiB[128] != 1 || s.OverMiB[1024] != 1 || s.Max.IndexSize != 900*mib {
		t.Fatalf("bad thresholds: %+v", s)
	}
}

func TestMalformedBlock(t *testing.T) {
	for _, b := range [][]byte{nil, {0, 0, 0, 255}, {255, 0, 0, 0, 0}} {
		if err := walkBlock(b, true, func(_, _ []byte) error { return nil }); err == nil {
			t.Fatalf("accepted %x", b)
		}
	}
}
