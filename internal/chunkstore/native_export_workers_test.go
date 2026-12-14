package chunkstore_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"runtime/pprof"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/whisperio"
)

const exportFixtureStart = 3_900_000
const exportReorderBytes = 64 << 20

func exportFixtureClock() time.Time { return time.Unix(exportFixtureStart+20_000, 0) }

type nativeExportFixtureCodec struct {
	whisperio.ContinuationCodec
	beforeWindow func(context.Context, string) error
}

func (c *nativeExportFixtureCodec) NativeWindowSnapshot(ctx context.Context, kv store.ContinuationIO, m store.Metadata, clock func() time.Time, window store.NativeWindow) (store.Snapshot, []store.NativeWindowSkip, error) {
	if c.beforeWindow != nil {
		if err := c.beforeWindow(ctx, m.Name); err != nil {
			return store.Snapshot{}, nil, err
		}
	}
	return c.ContinuationCodec.NativeWindowSnapshot(ctx, kv, m, clock, window)
}

func openNativeExportFixture(t testing.TB, workers int, codec *nativeExportFixtureCodec) *store.Store {
	t.Helper()
	options := store.Options{NativeExportWorkers: workers, ExactBlocks: true, TimeBuckets: true,
		Now: exportFixtureClock, Continuation: codec, CacheSize: 32 << 20, MemTableSize: 8 << 20}
	s, err := store.Open("/export", options.WithFS(vfs.NewMem()))
	if err != nil {
		t.Fatal(err)
	}
	s.StopBackground()
	t.Cleanup(func() {
		if err := s.Close(); err != nil {
			t.Error(err)
		}
	})
	return s
}

func seedNativeExportFixture(t testing.TB, s *store.Store, name string, first, count int) {
	t.Helper()
	ctx := context.Background()
	config := store.MetricConfig{Name: name, AggregationMethod: store.Sum, Retentions: []store.Retention{
		{Step: 1, Count: 32_768}, {Step: 60, Count: 8_192},
	}}
	if _, err := s.Create(ctx, config); err != nil {
		t.Fatal(err)
	}
	points := make([]store.Point, count)
	rng := rand.New(rand.NewPCG(uint64(first), 42))
	for i := range points {
		points[i] = store.Point{Timestamp: int64(first + i), Value: rng.Float64()}
	}
	if err := s.UpdateMany(ctx, name, points); err != nil {
		t.Fatal(err)
	}
}

func pinNativeExportFixture(t testing.TB, s *store.Store, committedWindow bool) *store.NativeSource {
	t.Helper()
	pinStore := s.PinNativeSource
	if committedWindow {
		pinStore = s.PinNativeWindowSource
	}
	pin, err := pinStore()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := pin.Close(); err != nil {
			t.Error(err)
		}
	})
	return pin
}

func TestNativeExportWorkersDifferential(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	codec := &nativeExportFixtureCodec{}
	source := openNativeExportFixture(t, 0, codec)
	window := &store.NativeWindow{From: exportFixtureStart + 1, Until: exportFixtureStart + 8_191}
	var names []string
	// Deliberately create names in reverse lexical order. The wire sorts by
	// pinned ID after handling the omissions found during the catalog walk.
	for i := 7; i >= 0; i-- {
		name := fmt.Sprintf("history.%d", i)
		seedNativeExportFixture(t, source, name, exportFixtureStart, 8_192)
		names = append(names, name)
	}
	seedNativeExportFixture(t, source, "history.old", exportFixtureStart-3600, 60)
	seedNativeExportFixture(t, source, "history.deleted", exportFixtureStart, 60)
	if err := source.Delete(ctx, "history.deleted"); err != nil {
		t.Fatal(err)
	}
	seedNativeExportFixture(t, source, "history.expired", exportFixtureStart-200_000, 60)
	expired, err := source.Metadata(ctx, "history.expired")
	if err != nil {
		t.Fatal(err)
	}
	if results, err := source.DeleteBatchIfUnchanged(ctx, []store.Metadata{expired}); err != nil || len(results) != 1 || results[0] != nil {
		t.Fatal("expire fixture", results, err)
	}
	names = append(names, "history.old", "history.expired", "history.deleted")
	ordered := append([]string{"history.deleted", "history.expired"}, names[:9]...)
	slices.Reverse(names)
	pin := pinNativeExportFixture(t, source, false)
	windowPin := pinNativeExportFixture(t, source, true)
	// Later data must not replace the pinned history during preparation.
	if err := source.Delete(ctx, "history.7"); err != nil {
		t.Fatal(err)
	}
	firstErr, laterErr := errors.New("first history error"), errors.New("later history error")
	check := func(t *testing.T, pin *store.NativeSource, window *store.NativeWindow, wantErr error) {
		t.Helper()
		var serial bytes.Buffer
		if err := pin.WriteWindow(ctx, names, &serial, window); !errors.Is(err, wantErr) {
			t.Fatalf("serial: %v, want %v", err, wantErr)
		}
		if serial.Len() == 0 {
			t.Fatal("fixture did not flush any stream data")
		}
		if wantErr == nil {
			stream, err := store.NewTransferStream(bytes.NewReader(serial.Bytes()))
			if err != nil || stream.Count != len(ordered) || !store.SameNativeWindow(stream.Window, window) {
				t.Fatalf("unexpected stream header: %v, %v", stream, err)
			}
			for i, name := range ordered {
				r, err := stream.Next()
				if err != nil || r.Config.Name != name || (r.Version.ID == 0) != (i < 2) {
					t.Fatalf("ordinal %d: name %q ID %d error %v, want %q", i, r.Config.Name, r.Version.ID, err, name)
				}
				if i >= 2 && (!r.Continuation || len(r.Keys) == 0 || len(r.Config.Retentions) != 2) {
					t.Fatalf("%q is missing continuation archives", name)
				}
			}
			if _, _, err := stream.Finish(); err != nil {
				t.Fatal("serial checksum", err)
			}
		}
		for _, workers := range []int{2, 3, 8} {
			if wantErr != nil {
				laterFailed := make(chan struct{})
				codec.beforeWindow = func(ctx context.Context, name string) error {
					switch name {
					case "history.4":
						select {
						case <-laterFailed:
							return firstErr
						case <-ctx.Done():
							return ctx.Err()
						}
					case "history.3":
						close(laterFailed)
						return laterErr
					}
					return nil
				}
			}
			var parallel bytes.Buffer
			err := store.WriteNativeWindowWithWorkersForTest(pin, ctx, names, &parallel, window, workers, exportReorderBytes)
			if !errors.Is(err, wantErr) || !bytes.Equal(serial.Bytes(), parallel.Bytes()) {
				t.Fatalf("%d workers: differ from serial (%d vs %d bytes, error %v vs %v)", workers, parallel.Len(), serial.Len(), err, wantErr)
			}
		}
	}
	t.Run("full", func(t *testing.T) { check(t, pin, nil, nil) })
	t.Run("window", func(t *testing.T) { check(t, windowPin, window, nil) })
	t.Run("mid-stream error", func(t *testing.T) {
		codec.beforeWindow = func(_ context.Context, name string) error {
			switch name {
			case "history.4":
				return firstErr
			case "history.3":
				return laterErr
			}
			return nil
		}
		check(t, windowPin, window, firstErr)
	})
}

type nativeExportWriterFunc func([]byte) (int, error)

func (f nativeExportWriterFunc) Write(p []byte) (int, error) { return f(p) }

func TestNativeExportWorkersCancel(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	codec := &nativeExportFixtureCodec{}
	source := openNativeExportFixture(t, 3, codec)
	names := []string{"first", "second", "third", "fourth"}
	for _, name := range names {
		seedNativeExportFixture(t, source, name, exportFixtureStart, 16_384)
	}
	pin := pinNativeExportFixture(t, source, true)
	started := make(chan struct{}, 2)
	var active atomic.Int32
	codec.beforeWindow = func(ctx context.Context, name string) error {
		if name == "first" {
			return nil
		}
		active.Add(1)
		defer active.Add(-1)
		select {
		case started <- struct{}{}:
		case <-ctx.Done():
		}
		<-ctx.Done()
		return ctx.Err()
	}
	writing := make(chan struct{})
	writer := nativeExportWriterFunc(func([]byte) (int, error) {
		close(writing)
		<-ctx.Done()
		return 0, ctx.Err()
	})
	window := &store.NativeWindow{From: exportFixtureStart, Until: exportFixtureStart + 16_384}
	done := make(chan error, 1)
	go func() { done <- pin.WriteWindow(ctx, names, writer, window) }()
	for _, event := range []<-chan struct{}{started, started, writing} {
		select {
		case <-event:
		case <-ctx.Done():
			t.Fatal("export did not reach blocked writer with active preparations")
		}
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("client cancellation left the writer waiting for workers")
	}
	var stacks bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&stacks, 2); err != nil {
		t.Fatal(err)
	}
	if active.Load() != 0 || bytes.Contains(stacks.Bytes(), []byte(".writeParallelExport.func")) {
		t.Fatal("export worker survived cancellation")
	}
	if err := pin.Close(); err != nil {
		t.Fatal("close canceled pin", err)
	}
}

func TestNativeExportWorkersMemoryCap(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	codec := &nativeExportFixtureCodec{}
	source := openNativeExportFixture(t, 1, codec)
	names := []string{"over-budget", "fits-budget", "after-window"}
	seedNativeExportFixture(t, source, names[0], exportFixtureStart, 16_384)
	for _, name := range names[1:] {
		seedNativeExportFixture(t, source, name, exportFixtureStart, 192)
	}
	window := &store.NativeWindow{From: exportFixtureStart, Until: exportFixtureStart + 16_384}
	pin := pinNativeExportFixture(t, source, true)
	var serial, parallel bytes.Buffer
	if err := pin.WriteWindow(ctx, names, &serial, window); err != nil {
		t.Fatal(err)
	}
	var calls [3]atomic.Int32
	var thirdStartedEarly atomic.Bool
	var firstWritten atomic.Bool
	codec.beforeWindow = func(_ context.Context, name string) error {
		i := slices.Index(names, name)
		calls[i].Add(1)
		if i == 2 && !firstWritten.Load() {
			thirdStartedEarly.Store(true)
		}
		return nil
	}
	writer := nativeExportWriterFunc(func(p []byte) (int, error) {
		firstWritten.Store(true)
		return parallel.Write(p)
	})
	// The large name exceeds its 2 MiB share. The writer must retry it
	// once at its own ordinal, and the next names should fit in their slots.
	if err := store.WriteNativeWindowWithWorkersForTest(pin, ctx, names, writer, window, 2, 4<<20); err != nil {
		t.Fatal(err)
	}
	if calls[0].Load() != 2 || calls[1].Load() != 1 || calls[2].Load() != 1 || thirdStartedEarly.Load() {
		t.Fatalf("byte or lookahead cap missed: prep calls %d %d %d, third early %t", calls[0].Load(), calls[1].Load(), calls[2].Load(), thirdStartedEarly.Load())
	}
	if !bytes.Equal(serial.Bytes(), parallel.Bytes()) {
		t.Fatal("budget fallback changed output")
	}
}

func BenchmarkNativeExportWorkers(b *testing.B) {
	const namesPerExport, pointsPerName = 96, 8_192
	ctx := context.Background()
	source := openNativeExportFixture(b, 1, &nativeExportFixtureCodec{})
	names := make([]string, namesPerExport)
	for i := range names {
		names[i] = fmt.Sprintf("bench.export.%03d", i)
		seedNativeExportFixture(b, source, names[i], exportFixtureStart, pointsPerName)
	}
	if err := source.Flush(); err != nil {
		b.Fatal(err)
	}
	pin := pinNativeExportFixture(b, source, true)
	window := &store.NativeWindow{From: exportFixtureStart + 1, Until: exportFixtureStart + pointsPerName - 1}
	for _, workers := range []int{1, 2, 3} {
		b.Run(fmt.Sprintf("workers=%d", workers), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := store.WriteNativeWindowWithWorkersForTest(pin, ctx, names, io.Discard, window, workers, exportReorderBytes); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(namesPerExport*b.N)/b.Elapsed().Seconds(), "names/s")
		})
	}
}
