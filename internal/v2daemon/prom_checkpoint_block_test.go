package v2daemon

import (
	"math"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
	"google.golang.org/protobuf/encoding/protowire"
)

// Set GO_CARBON_TEST_PROM_BLOCK to a real TSDB block with enough distinct
// float series to cross the previous aggregate checkpoint limit.
func TestPrometheusS3FullCheckpointRealBlock(t *testing.T) {
	block := os.Getenv("GO_CARBON_TEST_PROM_BLOCK")
	if block == "" {
		t.Skip("set GO_CARBON_TEST_PROM_BLOCK to a TSDB block")
	}
	state := checkpointBlockState(t, block, 256<<20)

	_, cfg := checkpointStoreTest(t)
	writeIncrementTestSeal(t, cfg, 10, math.Float64bits(1))
	p := openJournalTestStore(t, cfg)
	t.Cleanup(func() { require(t, p.Close()) })
	frontier := p.journalLease.CheckpointFrontier()
	prior, manifest, err := p.prepareFullCheckpoint(t.Context(), frontier, nil, prompart.IntakeCatalogAnchor{})
	require(t, err)
	prior.close()

	state.id, state.checkpointChain = p.id, frontier.Digest
	anchor := prompart.IntakeCatalogAnchor{Scope: v2part.Digest{1}, Root: v2part.Digest{2}, Through: frontier.Checkpoint}
	image, err := state.encodeFullCheckpoint(t.Context(), p.checkpointScope, frontier.Checkpoint, manifest, anchor)
	require(t, err)
	defer image.close()
	if image.Size() <= 256<<20 {
		t.Fatalf("image size %d did not cross the previous limit", image.Size())
	}
	base := prompart.IntakeCheckpointBase{
		Through: frontier.Checkpoint, Link: frontier.Digest, Digest: image.digest,
		Catalog: anchor, FirstLoose: anchor.Through + 1, Compact: true,
	}
	require(t, p.blockPublication.publisher.PutIntakeCheckpointBase(t.Context(), p.checkpointPrefix, p.id, base, manifest, image.SectionReader))
	full, err := p.readFullCheckpoint(t.Context(), base)
	require(t, err)
	defer full.image.close()
	restored := checkpointBlockStore(t.TempDir())
	require(t, restored.applyFullCheckpoint(t.Context(), full))
	if !slices.Equal(restored.latest.names, state.latest.names) || !slices.Equal(restored.latest.keys, state.latest.keys) ||
		restored.tenantMax["tenant"] != state.tenantMax["tenant"] || restored.checkpointChain != state.checkpointChain {
		t.Fatal("restored dictionary, series order, tenant watermark or checkpoint link differs")
	}
	for i, key := range state.latest.keys {
		want, got := state.latest.points[key], restored.latest.points[key]
		if want.ref != got.ref || want.Timestamp != got.Timestamp || math.Float64bits(want.Value) != math.Float64bits(got.Value) {
			t.Fatalf("restored point differs at series %d", i)
		}
	}
	t.Logf("published and restored %d bytes, %d distinct series and %d dictionary entries", image.Size(), len(state.latest.keys), len(state.latest.names))
}

func checkpointBlockStore(dir string) *PrometheusStore {
	return &PrometheusStore{
		checkpoints: dir,
		latest:      promLatest{tokens: make(map[string]uint64), points: make(map[string]promLatestPoint)},
		tenantMax:   make(map[string]int64),
		heads:       make(map[string]*promHeadCensus),
		aux:         promAuxiliary{tenants: make(map[string]*promAuxTenant)},
	}
}

func checkpointBlockState(t *testing.T, block string, minBytes int) *PrometheusStore {
	t.Helper()
	ctx := t.Context()
	idx, err := index.NewFileReader(filepath.Join(block, "index"), index.DecodePostingsRaw)
	require(t, err)
	defer idx.Close()
	chunkFiles, err := chunks.NewDirReader(filepath.Join(block, "chunks"), nil)
	require(t, err)
	defer chunkFiles.Close()
	name, value := index.AllPostingsKey()
	postings, err := idx.Postings(ctx, name, value)
	require(t, err)
	state := checkpointBlockStore(t.TempDir())
	builder := labels.NewScratchBuilder(32)
	var (
		labelSet             []prom.Label
		canonical            []byte
		metas                []chunks.Meta
		iter                 chunkenc.Iterator
		tokenBytes, rowBytes int
		latest               int64
	)
	for postings.Next() {
		if err := idx.Series(postings.At(), &builder, &metas); err != nil {
			t.Fatal(err)
		}
		if len(metas) == 0 {
			continue
		}
		m := metas[len(metas)-1]
		chunk, iterable, err := chunkFiles.ChunkOrIterable(m)
		if err != nil || iterable != nil {
			t.Fatalf("read immutable TSDB chunk: %v, iterable %v", err, iterable != nil)
		}
		if chunk.Encoding() != chunkenc.EncXOR {
			continue
		}
		// One actual point per series is sufficient for the latest-point
		// state. Use the first sample in its last float chunk.
		iter = chunk.Iterator(iter)
		if iter.Next() != chunkenc.ValFloat {
			t.Fatal("float chunk has no first sample")
		}
		ts, val := iter.At()
		labelSet = labelSet[:0]
		series := builder.Labels()
		series.Range(func(l labels.Label) { labelSet = append(labelSet, prom.Label{Name: l.Name, Value: l.Value}) })
		canonical = prom.AppendValidatedName(canonical[:0], "tenant", series.Get(prom.NameLabel), labelSet)
		tokensBefore := len(state.latest.names)
		key := state.latest.encode(string(canonical))
		for _, token := range state.latest.names[tokensBefore:] {
			tokenBytes += protowire.SizeBytes(len(token))
		}
		if _, exists := state.latest.points[string(key)]; exists {
			continue
		}
		state.latest.setPoint(key, promLatestPoint{Point: points.Point{Timestamp: ts, Value: val}})
		latest = max(latest, ts)
		rowBytes += protowire.SizeBytes(len(key)) + 16 + 1
		if tokenBytes+rowBytes > minBytes {
			break
		}
	}
	require(t, postings.Err())
	if tokenBytes+rowBytes <= minBytes {
		t.Fatalf("block yielded only %d latest-state bytes", tokenBytes+rowBytes)
	}
	state.tenantMax["tenant"] = latest
	state.latest.newTokens = nil
	t.Logf("block state: %d series, %d tokens, %d point bytes, %d dictionary bytes",
		len(state.latest.keys), len(state.latest.names), rowBytes, tokenBytes)
	return state
}
