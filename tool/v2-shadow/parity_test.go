package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2convert"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2recv"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-whisper"
)

const fixtureName = "example.metric"
const fixtureNow = 1740000060

func makeParityFixture(t *testing.T) (native, classic string) {
	t.Helper()
	dir := t.TempDir()
	clock := func() time.Time { return time.Unix(fixtureNow, 0) }
	archive := chunkstore.Retention{Step: 10, Count: 12}
	meta := chunkstore.Metadata{MetricConfig: chunkstore.MetricConfig{
		Name: fixtureName, AggregationMethod: chunkstore.Last,
		XFilesFactor: 0.5, Retentions: []chunkstore.Retention{archive},
	}}
	store, err := chunkstore.Open(filepath.Join(dir, "writer"), chunkstore.Options{ExactBlocks: true, Now: clock})
	must(t, err)
	t.Cleanup(func() {
		if store != nil {
			_ = store.Close()
		}
	})
	_, err = store.CreateFromSnapshot(t.Context(), chunkstore.Snapshot{
		Metadata: meta, Archives: []chunkstore.Archive{{Retention: archive, Points: []chunkstore.Point{
			{Timestamp: fixtureNow - 10, Value: 1},
		}}},
	})
	must(t, err)
	must(t, store.Flush())
	checkpoint := filepath.Join(dir, "checkpoint")
	must(t, store.Checkpoint(checkpoint))
	closeErr := store.Close()
	store = nil
	must(t, closeErr)
	plan := v2convert.Plan{Version: 1, Group: "example/archive", Part: v2part.PartID{1}, Incarnation: v2part.PartID{2},
		Stream: "fixture", Order: 7, Now: fixtureNow, Names: []string{fixtureName}}
	files, err := os.ReadDir(checkpoint)
	must(t, err)
	for _, f := range files {
		raw, err := os.ReadFile(filepath.Join(checkpoint, f.Name()))
		must(t, err)
		plan.Files = append(plan.Files, v2convert.File{Name: f.Name(), SHA256: fmt.Sprintf("%x", sha256.Sum256(raw)), Bytes: uint64(len(raw))})
	}
	export, dict := filepath.Join(dir, "export"), filepath.Join(dir, "dict")
	native, classic = filepath.Join(dir, "native"), filepath.Join(dir, "classic")
	_, err = v2convert.ConvertWithKeyPolicy(t.Context(), checkpoint, export, dict, v2convert.DenseLayout, v2convert.PackedKeys, plan, 1<<20)
	must(t, err)
	must(t, v2core.BootstrapWithKeyPolicy(t.Context(), native, export, dict, v2convert.PackedKeys))
	writeFixtureWhisper(t, filepath.Join(classic, "example", "metric.wsp"), 1)
	return native, classic
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func writeFixtureWhisper(t *testing.T, path string, value float64) {
	t.Helper()
	must(t, os.MkdirAll(filepath.Dir(path), 0700))
	w, err := whisper.Open(path)
	if os.IsNotExist(err) {
		w, err = whisper.Create(path, whisper.NewRetentionsNoPointer([]whisper.Retention{whisper.NewRetention(10, 12)}), whisper.Last, 0.5)
	}
	must(t, err)
	writeErr := w.ReplaceArchivePoints(0, []whisper.TimeSeriesPoint{{Time: fixtureNow - 10, Value: value}})
	must(t, w.Close())
	must(t, writeErr)
}

func TestParityReportsValueAndMissingName(t *testing.T) {
	native, classic := makeParityFixture(t)
	var out, stderr bytes.Buffer
	args := []string{"-root", native, "-whisper", classic, "-now", fmt.Sprint(fixtureNow)}
	must(t, runNative(t.Context(), args, &out, &stderr))
	var result parityResult
	must(t, json.Unmarshal(out.Bytes(), &result))
	if result.ComparedNames != 1 || result.Slots != 12 || result.Occupied != 1 || result.SlotDiffs != 0 {
		t.Fatalf("baseline receipt: %s", &out)
	}

	writeFixtureWhisper(t, filepath.Join(classic, "example", "metric.wsp"), math.Copysign(0, -1))
	writeFixtureWhisper(t, filepath.Join(classic, "only", "classic.wsp"), 2)
	out.Reset()
	if err := runNative(t.Context(), args, &out, &stderr); err == nil {
		t.Fatal("parity accepted a changed value and an absent native name")
	}
	must(t, json.Unmarshal(out.Bytes(), &result))
	if result.MissingNative != 1 || result.SlotDiffs != 1 || len(result.Examples) != 2 ||
		result.Examples[0].Classic != "8000000000000000" || result.Examples[0].Native != "3ff0000000000000" {
		t.Fatalf("difference receipt: %s", &out)
	}
}

func TestCatchUpVerifiesAndSkipsDurablePrefix(t *testing.T) {
	native, _ := makeParityFixture(t)
	m, err := v2daemon.OpenMirror(t.Context(), native)
	must(t, err)
	t.Cleanup(func() { must(t, m.Close()) })
	must(t, m.ClaimLive())
	first := v2recv.Point{Name: fixtureName, Point: points.Point{Value: 3, Timestamp: fixtureNow - 20}}
	must(t, m.Apply([]v2recv.Point{first}))
	anchor := fmt.Sprintf("{\"points\":0,\"sha256\":\"%064d\"}\n", 0)
	line := func(value float64, stamp int64) string {
		return fmt.Sprintf("{\"name\":%q,\"bits\":\"%016x\",\"timestamp\":%d}\n", fixtureName, math.Float64bits(value), stamp)
	}
	if err := replay(t.Context(), m, strings.NewReader(anchor+line(99, first.Timestamp))); err == nil || m.Checkpoint().Points != 1 {
		t.Fatalf("incorrect replay prefix changed checkpoint: %v", err)
	}
	if err := m.ClaimLive(); err == nil {
		t.Fatal("failed replay rearmed mirroring")
	}
	replayFile := anchor + line(3, first.Timestamp) + line(7, fixtureNow-30)
	must(t, replay(t.Context(), m, strings.NewReader(replayFile)))
	var want v2daemon.MirrorCheckpoint
	want.Add(first)
	want.Add(v2recv.Point{Name: fixtureName, Point: points.Point{Value: 7, Timestamp: fixtureNow - 30}})
	if got := m.Checkpoint(); got != want {
		t.Fatalf("caught up to %+v, want %+v", got, want)
	}
	must(t, replay(t.Context(), m, strings.NewReader(replayFile)))
	if got := m.Checkpoint(); got != want {
		t.Fatalf("replayed durable points again: %+v", got)
	}
	must(t, m.ClaimLive())
}
