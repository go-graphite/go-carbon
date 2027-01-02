package recovery

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/go-graphite/go-carbon/points"
)

// spec: A closed recovery writer retains 0 checkpoint builders.
func TestPerfClosedWriterReleasesBuilder(t *testing.T) {
	t.Parallel()
	writer, err := NewWriter(filepath.Join(t.TempDir(), "recovery"), 0, 4096, NewBuilder(nil))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if writer.builder != nil {
		t.Fatal("closed writer retained the checkpoint builder")
	}
}

// spec: Opening a saved arrival file for 4096 names allocates less than 256 KiB beyond the mapping.
func TestPerfMappedArrivalHeap(t *testing.T) {
	path := arrivalFixture(t, 4096)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	arrivals, err := openArrivalIndex(path)
	runtime.ReadMemStats(&after)
	if err != nil || arrivals == nil {
		t.Fatal(err)
	}
	defer arrivals.data.Unmap()
	if bytes := after.TotalAlloc - before.TotalAlloc; bytes >= 256<<10 {
		t.Fatalf("arrival index allocated %d bytes, want less than 256 KiB", bytes)
	}
	if len(arrivals.slots) != 8192 {
		t.Fatalf("index has %d slots for 4096 names", len(arrivals.slots))
	}
}

// spec: Ordered capture replay prepares 1 frame ahead without preparing a third frame while the first append is blocked.
func TestPerfCaptureReplayLookahead(t *testing.T) {
	t.Parallel()
	encoded, _ := pipelineFixture(t)
	synctest.Test(t, func(t *testing.T) {
		prepared := make(chan struct{}, 40)
		entered := make(chan struct{}, 40)
		release := make(chan struct{})
		done := make(chan error, 1)
		go func() {
			_, err := ReadCaptureFramesPipeline(bytes.NewReader(encoded), 4096, func([]byte, int, <-chan struct{}) (int64, error) {
				prepared <- struct{}{}
				return 0, nil
			}, func([]byte, int, int64, int64) error {
				entered <- struct{}{}
				<-release
				return nil
			})
			done <- err
		}()
		synctest.Wait()
		if len(prepared) != 2 || len(entered) != 1 {
			t.Errorf("prepared=%d, started=%d; want 2, 1", len(prepared), len(entered))
		}
		close(release)
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}

type perfWriteAt func([]byte, int64) (int, error)

func (write perfWriteAt) WriteAt(data []byte, offset int64) (int, error) {
	return write(data, offset)
}

// spec: A recovery sink starts exactly 2 writes while the first write at offset 0 is blocked.
func TestPerfCheckpointSinkWriters(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		entered := make(chan int64, 8)
		release := make(chan struct{})
		writer := newSink(perfWriteAt(func(data []byte, offset int64) (int, error) {
			entered <- offset
			<-release
			return len(data), nil
		}), 64)
		for range 8 {
			if err := writer.Submit([]byte{1}, nil); err != nil {
				t.Error(err)
			}
		}
		synctest.Wait()
		if got := len(entered); got != 2 {
			t.Errorf("pending writes=%d, want 2", got)
		}
		close(release)
		if err := writer.Flush(); err != nil {
			t.Fatal(err)
		}
	})
}

// spec: A recovery sink covering 2 checksum chunks emits 0 redundant whole-file digests.
func TestPerfCheckpointSinkChunkDigests(t *testing.T) {
	t.Parallel()
	writer := newSink(perfWriteAt(func(data []byte, _ int64) (int, error) { return len(data), nil }), 4096)
	data := make([]byte, 16<<20+1)
	data[len(data)-1] = 1
	if err := writer.Submit(data, nil); err != nil {
		t.Fatal(err)
	}
	if err := writer.Flush(); err != nil {
		t.Fatal(err)
	}
	file := writer.descriptor("checkpoint", int64(len(data)))
	if len(file.Chunks) != 2 || file.SHA256 != ([sha256.Size]byte{}) {
		t.Fatalf("descriptor has %d chunks and whole digest %x", len(file.Chunks), file.SHA256)
	}
}

// spec: Checkpoint verification covers a 16 MiB file plus 1 byte with 2 independent checksum chunks.
func TestPerfCheckpointChecksumChunks(t *testing.T) {
	t.Parallel()
	const boundary = 16 << 20
	data := make([]byte, boundary+1)
	file := File{Size: int64(len(data)), ChunkSize: boundary, Chunks: [][sha256.Size]byte{sha256.Sum256(data[:boundary]), sha256.Sum256(data[boundary:])}}
	if !verifyFileChecksum(data, file) {
		t.Fatal("rejected checkpoint with two independently verified chunks")
	}
	data[boundary] = 1
	if verifyFileChecksum(data, file) {
		t.Fatal("second chunk was not verified")
	}
}

// spec: Checkpoint construction starts 2 independent lookup readers before either finishes and classifies 8192 names once.
func TestPerfCheckpointClassificationReaders(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		var readers, lookups atomic.Int64
		release := make(chan struct{})
		done := make(chan struct{})
		builder := NewConcurrentBuilder(func() func(string) bool {
			readers.Add(1)
			<-release
			return func(string) bool { lookups.Add(1); return true }
		}, 2)
		names := make([]string, 8192)
		for index := range names {
			names[index] = "metric"
		}
		go func() {
			builder.classify(names)
			close(done)
		}()
		synctest.Wait()
		if got := readers.Load(); got != 2 {
			t.Errorf("concurrent readers=%d, want 2", got)
		}
		close(release)
		<-done
		if got := lookups.Load(); got != 8192 {
			t.Errorf("lookups=%d, want 8192", got)
		}
	})
}

// spec: Checkpoint finalization classifies only the 1 newly registered metric after preparing a snapshot of 8 names.
func TestPerfCheckpointPrepareOnce(t *testing.T) {
	t.Parallel()
	var lookups atomic.Int64
	builder := NewBuilder(func(string) bool { lookups.Add(1); return true })
	add := func(index int) {
		t.Helper()
		point := points.OnePoint(fmt.Sprintf("metric.%d", index), 1, 1)
		if err := builder.Add(0, point, len(point.AppendBinary(nil))); err != nil {
			t.Fatal(err)
		}
	}
	for index := range 8 {
		add(index)
	}
	builder.Prepare()
	if got := lookups.Swap(0); got != 8 {
		t.Fatalf("preparation classified %d names, want 8", got)
	}
	add(8)
	if err := builder.Write(io.Discard); err != nil {
		t.Fatal(err)
	}
	if got := lookups.Load(); got != 1 {
		t.Fatalf("finalization classified %d names, want 1", got)
	}
}

// spec: When registering 4096 distinct checkpoint names, no single registration lock owns more than one sixty-fourth of the names.
func TestPerfCheckpointIDShards(t *testing.T) {
	t.Parallel()
	builder := NewBuilder(nil)
	const names = 4096
	for index := range names {
		if _, err := builder.ID(fmt.Sprintf("metric.%04d", index)); err != nil {
			t.Fatal(err)
		}
	}
	var registered uint32
	for index := range builder.shards {
		count := builder.shards[index].count
		registered += count
		if count > names/64 {
			t.Errorf("registration shard %d owns %d names, budget %d", index, count, names/64)
		}
	}
	if registered != names {
		t.Fatalf("registered %d names, want %d", registered, names)
	}
}

// spec: Pending-name preparation with 4 execution threads inspects at most 2048 names before publishing its first result.
func TestPerfPendingNamePreparationWave(t *testing.T) {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(4))
	index, _, _ := filteredNamesFixture(t)
	var inspected atomic.Int64
	stop := fmt.Errorf("stop after first output")
	err := index.FilterNewNames(func([]byte) bool { inspected.Add(1); return true }, func(string) error { return stop })
	if !errors.Is(err, stop) || inspected.Load() != 2048 {
		t.Fatalf("inspection wave=%d, err=%v; want 2048 and early stop", inspected.Load(), err)
	}
}

// spec: Reading 1 metric for write leaves space for 17 live points without a second data allocation.
func TestPerfRestoreWriteCapacity(t *testing.T) {
	t.Parallel()
	builder := NewBuilder(nil)
	point := points.OnePoint("metric", 1, 1)
	raw := point.AppendBinary(nil)
	if err := builder.Add(0, point, len(raw)); err != nil {
		t.Fatal(err)
	}
	var encoded bytes.Buffer
	if err := builder.Write(&encoded); err != nil {
		t.Fatal(err)
	}
	index, err := Open(encoded.Bytes(), raw, nil)
	if err != nil {
		t.Fatal(err)
	}
	slot, found, err := index.Find("metric")
	if err != nil || !found {
		t.Fatal(found, err)
	}
	metric, err := index.ReadForWrite(slot, 17)
	if err != nil {
		t.Fatal(err)
	}
	if cap(metric.Data) != 18 {
		t.Fatalf("write capacity=%d, want 18", cap(metric.Data))
	}
}
