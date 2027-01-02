package v2part

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	"github.com/go-graphite/go-carbon/internal/partsformat"
)

func pinnedMetricFixture(t *testing.T) (func(string, uint64) (*PinnedPart, []Row), func(*PinnedPart, []Row), func(string, string) error) {
	t.Helper()
	ctx := t.Context()
	root := openTestRoot(t, t.TempDir())
	scope := Scope{Group: "example", VShard: 7, Part: PartID{1}}
	metric := PackedMetric{VShard: scope.VShard, Local: 42}
	template := Descriptor{
		Version: IDFileVersion, KeyVersion: IDKeyVersion, Encoding: DenseEncoding,
		Scope: scope, Source: Provenance{Incarnation: PartID{2}, Stream: "fixture"},
		DictionarySHA256: strings.Repeat("a", 64),
	}
	makePart := func(path string, nan uint64) (*PinnedPart, []Row) {
		t.Helper()
		var rows []Row
		for i, bits := range []uint64{1, 0, 1 << 63, nan, 2} {
			slot := int64(i) * 2
			key, err := partsformat.Encode(Key{
				Group: scope.Group, VShard: metric.VShard, Part: scope.Part,
				ByID: true, Local: metric.Local, Archive: 1, BlockStart: slot,
			})
			if err != nil {
				t.Fatal(err)
			}
			value := binary.BigEndian.AppendUint64([]byte{1, 0}, uint64(3600+slot*60))
			value = binary.BigEndian.AppendUint64(value, bits)
			value = binary.BigEndian.AppendUint64(value, uint64(i+1))
			rows = append(rows, Row{Key: key, Value: value})
		}
		desc, err := StageDense(ctx, root, path, template, rows)
		if err != nil {
			t.Fatal(err)
		}
		pin, err := Pin(ctx, root, path, desc)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := pin.Close(); err != nil {
				t.Error(err)
			}
		})
		return pin, rows[1:4]
	}
	scan := func(pin *PinnedPart, want []Row) {
		t.Helper()
		i := 0
		err := pin.ScanPackedMetricArchive(ctx, metric, 1, SlotRange{From: 1, Until: 8}, func(row ArchiveRow) error {
			if i >= len(want) || !bytes.Equal(row.Key, want[i].Key) || !bytes.Equal(row.Value, want[i].Value) || row.Replayed {
				return fmt.Errorf("archive row %d differs: %x %x", i, row.Key, row.Value)
			}
			i++
			return nil
		})
		if err != nil || i != len(want) {
			t.Fatalf("scan visited %d/%d rows: %v", i, len(want), err)
		}
	}

	return makePart, scan, root.Rename
}

// spec: Repeated scans of a pinned metric reuse cached blocks within a shared 1 MiB cache.
func TestPerfPinnedMetricCachePreservesArchiveRows(t *testing.T) {
	makePart, scan, rename := pinnedMetricFixture(t)
	const path = "rollup.sst"
	old, oldRows := makePart(path, 0x7ff8000000000042)
	scan(old, oldRows)
	cache := metricTableCache()
	if got := cache.MaxSize(); got != 1<<20 {
		t.Fatalf("metric table cache target: got %d bytes, want 1 MiB", got)
	}
	before := cache.Metrics().Hits
	scan(old, oldRows)
	if cache.Metrics().Hits <= before {
		t.Fatal("repeated scan did not reuse cached blocks")
	}

	// The old pin remains valid while the name points at a different SST.
	if err := rename(path, "retired.sst"); err != nil {
		t.Fatal(err)
	}
	current, currentRows := makePart(path, 0x7ff8000000000081)
	scan(current, currentRows)
	scan(old, oldRows)
	scan(current, currentRows)
}

// spec: Two scans of the same pinned metric use 1 table reader.
func TestPerfPinnedMetricReaderReuse(t *testing.T) {
	makePart, scan, _ := pinnedMetricFixture(t)
	pin, rows := makePart("rollup.sst", 0x7ff8000000000042)
	scan(pin, rows)
	opened := pin.metricTable
	if opened == nil {
		t.Fatal("first scan did not retain its table reader")
	}
	scan(pin, rows)
	if pin.metricTable != opened {
		t.Fatal("second scan replaced the table reader")
	}
}
