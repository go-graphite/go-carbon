package carbon

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/vfs"
	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/restartcpu"
)

// spec: Default shared-store table writing issues between 2 and 8 incremental syncs for 256 MiB of output.
func TestPerfSharedStoreTableSyncs(t *testing.T) {
	sink := &tableSyncCounter{}
	bytesPerSync := NewConfig().Whisper.StoreBytesPerSync
	if bytesPerSync == 0 {
		bytesPerSync = (&pebble.Options{}).EnsureDefaults().BytesPerSync
	}
	file := vfs.NewSyncingFile(sink, vfs.SyncingFileOptions{BytesPerSync: bytesPerSync})
	chunk := make([]byte, 1<<20)
	for range 256 {
		if _, err := file.Write(chunk); err != nil {
			t.Fatal(err)
		}
	}
	if sink.syncs < 2 || sink.syncs > 8 {
		t.Fatalf("256 MiB of table output issued %d incremental syncs, budget [2, 8]", sink.syncs)
	}
}

type tableSyncCounter struct {
	vfs.File
	syncs int
}

func (sink *tableSyncCounter) Fd() uintptr                    { return 1 }
func (sink *tableSyncCounter) Write(data []byte) (int, error) { return len(data), nil }
func (sink *tableSyncCounter) SyncTo(int64) (bool, error) {
	sink.syncs++
	return false, nil
}

// spec: Default shared-store table filters reject at least 98% of absent keys in the point-lookup fixture and never reject a present key.
func TestPerfSharedStoreTableFilters(t *testing.T) {
	const names = 8192
	bits := NewConfig().Whisper.StoreBloomFilterBits
	if bits <= 0 {
		t.Fatal("no table filter: all absent keys would probe the SST")
	}
	policy := bloom.FilterPolicy(bits)
	writer := policy.NewWriter(pebble.TableFilter)
	key := make([]byte, 8)
	for index := range names {
		binary.LittleEndian.PutUint64(key, uint64(index))
		writer.AddKey(key)
	}
	filter := writer.Finish(nil)
	falsePositives := 0
	for index := range names {
		binary.LittleEndian.PutUint64(key, uint64(index))
		if !policy.MayContain(pebble.TableFilter, filter, key) {
			t.Fatalf("table filter rejected present key %d", index)
		}
		binary.LittleEndian.PutUint64(key, uint64(names+index))
		if policy.MayContain(pebble.TableFilter, filter, key) {
			falsePositives++
		}
	}
	if falsePositives*100 > 2*names {
		t.Fatalf("table filter passed %d of %d absent keys, budget 2%%", falsePositives, names)
	}
}

// spec: The default shared-store metadata cache uses at least 25% less resident record space than raw storage for a compressible continuation tail.
func TestPerfSharedStoreMetadataResidency(t *testing.T) {
	t.Cleanup(func() { chunkstore.SetStatePacking(true) })
	measure := func(packed bool) int64 {
		t.Helper()
		chunkstore.SetStatePacking(packed)
		store, err := chunkstore.Open("/store", chunkstore.Options{ExactBlocks: true, Continuation: perfTailCodec{}, MetadataCacheSize: 32 << 20, MemTableSize: 1 << 20}.WithFS(vfs.NewMem()))
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := store.Close(); err != nil {
				t.Error(err)
			}
		}()
		_, err = store.Create(t.Context(), chunkstore.MetricConfig{Name: "tail", Retentions: []chunkstore.Retention{{Step: 60, Count: 128}}, AggregationMethod: chunkstore.Average})
		if err != nil {
			t.Fatal(err)
		}
		stats := store.Stats().StateCache
		if stats.Entries != 1 || stats.Bytes <= 0 {
			t.Fatalf("metadata tail is not resident: %+v", stats)
		}
		return stats.Bytes
	}
	raw := measure(false)
	if got := measure(NewConfig().Whisper.StoreMetadataCachePack); got*4 > raw*3 {
		t.Fatalf("default resident tail uses %d bytes versus %d raw; need at least 25%% savings", got, raw)
	}
}

type perfTailCodec struct{ chunkstore.ContinuationCodec }

func (perfTailCodec) Create(_ context.Context, output chunkstore.ContinuationIO, _ chunkstore.Metadata, _ func() time.Time) error {
	return output.Set([]byte("tail"), make([]byte, 4096))
}

func (perfTailCodec) StateKey([]byte) bool    { return true }
func (perfTailCodec) StatePrefix([]byte) bool { return true }

// spec: By default, restarting a shared store with CPU history leaves at least 20% more CPU than the previous steady load and does not reserve more than twice that load.
func TestPerfSharedStoreRestartHeadroom(t *testing.T) {
	const steady = 8.0
	host, err := os.Hostname()
	if err != nil {
		t.Fatal(err)
	}
	history, err := json.Marshal(map[string]any{"Host": host, "Steady": map[string]any{"At": time.Now().Add(-time.Minute), "Cores": steady}})
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "cpu.json")
	if err := os.WriteFile(path, history, 0600); err != nil {
		t.Fatal(err)
	}
	budget := restartcpu.Start(t.Context(), path, 0, NewConfig().Whisper.StoreRestartCPUHeadroom)
	defer func() {
		if err := budget.Stop(); err != nil {
			t.Error(err)
		}
	}()
	if got := budget.Cores(); budget.Source() != "history" || !(got >= 1.2*steady && got <= 2*steady) {
		t.Fatalf("restart allowance %.2f cores from %s for %.2f steady cores, want 20%%–100%% headroom", got, budget.Source(), steady)
	}
}
