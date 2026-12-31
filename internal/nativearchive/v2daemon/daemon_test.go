package v2daemon

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/nativearchive/partsformat"
	"github.com/go-graphite/go-carbon/internal/nativearchive/sealrollup"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2convert"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

func require(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func createArchive(t *testing.T) (string, v2part.Row) {
	t.Helper()
	base := t.TempDir()
	path, checkpoint := filepath.Join(base, "writer"), filepath.Join(base, "checkpoint")
	now := time.Unix(1_740_000_060, 0)
	store, err := chunkstore.Open(path, chunkstore.Options{
		ExactBlocks: true, Now: func() time.Time { return now },
	})
	require(t, err)
	const name = "fixture.daemon"
	retention := chunkstore.Retention{Step: 10, Count: 12}
	meta := chunkstore.Metadata{MetricConfig: chunkstore.MetricConfig{
		Name: name, Retentions: []chunkstore.Retention{retention},
		AggregationMethod: chunkstore.Last, XFilesFactor: 0.5,
	}}
	_, err = store.CreateFromSnapshot(t.Context(), chunkstore.Snapshot{
		Metadata: meta, Archives: []chunkstore.Archive{{Retention: retention, Points: []chunkstore.Point{
			{Timestamp: now.Unix() - 10, Value: 1},
		}}},
	})
	require(t, err)
	require(t, store.Flush())
	require(t, store.Checkpoint(checkpoint))
	require(t, store.Close())

	plan := v2convert.Plan{
		Version: 1, Group: "example/archive", Part: v2part.PartID{1}, Incarnation: v2part.PartID{2},
		Stream: "fixture", Order: 7, Now: now.Unix(), Names: []string{name},
	}
	files, err := os.ReadDir(checkpoint)
	require(t, err)
	for _, f := range files {
		raw, err := os.ReadFile(filepath.Join(checkpoint, f.Name()))
		require(t, err)
		plan.Files = append(plan.Files, v2convert.File{
			Name: f.Name(), SHA256: fmt.Sprintf("%x", sha256.Sum256(raw)), Bytes: uint64(len(raw)),
		})
	}
	export, dict, root := filepath.Join(base, "export"), filepath.Join(base, "dict"), filepath.Join(base, "native")
	_, err = v2convert.ConvertWithKeyPolicy(t.Context(), checkpoint, export, dict, v2convert.DenseLayout, v2convert.PackedKeys, plan, 1<<20)
	require(t, err)
	require(t, v2core.BootstrapWithKeyPolicy(t.Context(), root, export, dict, v2convert.PackedKeys))
	stamp := now.Unix() - 20
	key, err := partsformat.Encode(v2part.Key{
		Group: plan.Group, Metric: name, VShard: partsformat.Route(name),
		Partition: v2part.MonthPartition(stamp), Part: plan.Part, BlockStart: stamp / 10 % 12,
	})
	require(t, err)
	var value [26]byte
	sealrollup.PutRecord(&value, sealrollup.Sample{Time: stamp, Bits: 0x8000000000000000}, 8, false)
	return root, v2part.Row{Key: key, Value: value[:]}
}

func TestCloseDrainsApplication(t *testing.T) {
	root, row := createArchive(t)
	store, err := Open(t.Context(), root)
	require(t, err)
	entered, release := make(chan struct{}), make(chan struct{})
	applied, closed := make(chan error, 1), make(chan error, 1)
	defer func() {
		if release != nil {
			close(release)
		}
		require(t, store.Close())
	}()
	unblock := release
	go func() {
		_, err := store.Apply(t.Context(), func(yield func(v2part.Row, error) bool) {
			close(entered)
			<-unblock
			yield(row, nil)
		})
		applied <- err
	}()
	<-entered
	go func() { closed <- store.Close() }()
	deadline := time.Now().Add(time.Second)
	for !store.closing.Load() {
		if time.Now().After(deadline) {
			t.Fatal("close did not stop admission")
		}
		runtime.Gosched()
	}
	select {
	case err := <-closed:
		t.Fatalf("close returned while the application was in progress: %v", err)
	default:
	}
	if other, err := Open(t.Context(), root); !errors.Is(err, syscall.EWOULDBLOCK) {
		if other != nil {
			require(t, other.Close())
		}
		t.Fatalf("root lock was released during drain: %v", err)
	}
	close(release)
	release = nil
	require(t, <-applied)
	require(t, <-closed)
	if _, err := store.Apply(t.Context(), nil); !errors.Is(err, os.ErrClosed) {
		t.Fatalf("application after close: %v", err)
	}
	owner, err := v2core.OpenReadOnly(t.Context(), root)
	require(t, err)
	defer func() { require(t, owner.Close()) }()
	snap, err := owner.Snapshot()
	require(t, err)
	defer func() { require(t, snap.Close()) }()
	if stats, err := snap.L0(); err != nil || stats.Segments != 1 || stats.Rows != 1 {
		t.Fatalf("close lost the drained application: %+v, %v", stats, err)
	}
}
