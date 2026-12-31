package prompart

import (
	"bytes"
	"encoding/hex"
	"errors"
	"math"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
	"github.com/oklog/ulid/v2"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
)

// A disjoint publication prefix models a replacement inventory without
// changing how the existing discovery and cutover readers open their inputs.
func TestS3RetentionReplacementReaders(t *testing.T) {
	ctx := t.Context()
	var store publicationS3
	oldConfig := store.endpoint(t)
	newConfig := oldConfig
	newConfig.BlockUploadsPrefix = "replacement"
	local := NewFloatReader(ReaderOptions{})
	t.Cleanup(func() { _ = local.Close() })
	head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{
		testTenant: {{Name: string(prom.AppendValidatedName(nil, testTenant, "shared", nil)), Data: []points.Point{
			{Timestamp: 10, Value: 10}, {Timestamp: 11, Value: 11},
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	owner := v2part.PartID{1}
	dir := filepath.Join(t.TempDir(), "seal")
	seal, err := PublishFloatSeal(ctx, dir, owner, 1, 1, local.WithFloatSealLabelBounds(head), true)
	if err != nil {
		t.Fatal(err)
	}
	defer seal.Close()
	for _, config := range []S3ReadConfig{oldConfig, newConfig} {
		writer, err := OpenS3BlockPublisher(S3BlockUploadConfig{Read: config}, local, ReaderOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err := writer.PublishSeal(ctx, dir, owner, 1, 1); err != nil {
			t.Fatal(err)
		}
	}
	block := writeSourceBlockID(t, ulid.ULID{15: 1}, blockBounds{8, 10}, []testSeries{{
		labels: []prom.Label{{Name: "__name__", Value: "shared"}},
		chunks: []chunks.Meta{floatChunk(t, chunkenc.NewXORChunk(), pointBits{8, math.Float64bits(8)}, pointBits{9, math.Float64bits(9)})},
	}}, nil)
	cutover := int64(10)
	history, err := OpenHistorySources(ctx, map[string]HistorySource{
		testTenant: {FileBucket: filepath.Dir(block), CutoverMS: &cutover},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer history.Close()
	type reply struct {
		body   []byte
		labels []string
	}
	read := func(cfg S3ReadConfig) []reply {
		t.Helper()
		reader, err := OpenS3Reader(ctx, cfg, ReaderOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer reader.Close()
		mixed, ok := history.CutoverReader(testTenant, reader)
		if !ok {
			t.Fatal("missing cutover reader")
		}
		var out []reply
		for i, bounds := range [][2]int64{{10, 11}, {9, 9}, {10, 10}, {11, 11}, {9, 11}} {
			req := prom.SelectRequest{Tenant: testTenant, Start: bounds[0], End: bounds[1]}
			selectRows, selectLabels := mixed.SelectWithLimits, mixed.DiscoverLabels
			if i == 0 {
				selectRows, selectLabels = reader.SelectWithLimits, reader.DiscoverLabels
			}
			rows, rowErr := selectRows(ctx, req, prom.QueryLimits{})
			req.Label = "__name__"
			names, nameErr := selectLabels(ctx, req, prom.QueryLimits{})
			var body bytes.Buffer
			if err := errors.Join(rowErr, nameErr, prom.WriteSelectResponse(ctx, &body, rows)); err != nil {
				t.Fatal(err)
			}
			if len(rows) != 1 || len(rows[0].Samples) != int(bounds[1]-bounds[0]+1) || !slices.Equal(names, []string{"shared"}) {
				t.Fatalf("unexpected coverage for %v: rows=%+v labels=%v", bounds, rows, names)
			}
			out = append(out, reply{body: body.Bytes(), labels: names})
		}
		return out
	}
	want := read(oldConfig)

	oldPublisher := S3BlockPublisher{prefix: oldConfig.BlockUploadsPrefix}
	oldSlot := oldPublisher.sealKey(owner, 1)
	oldPayload := "prom-pub-v1/" + hex.EncodeToString([]byte(oldSlot)) + "/"
	now := time.Unix(1_000_000, 0)
	proof := s3RetentionProof{
		owner: owner, journalBase: "prom-journal-v1/stream/", checkpoint: "links", seals: oldConfig.BlockUploadsPrefix,
		baseThrough: 1, catalogThrough: 1, serverTime: now, objectTimeout: 5 * time.Second,
		grace: 25 * time.Hour, held: make(map[string]struct{}),
	}
	store.mu.Lock()
	for key, object := range store.objects {
		if key == oldSlot || strings.HasPrefix(key, oldPayload) {
			proof.retired = append(proof.retired, s3RetentionObject{key: key, bytes: uint64(len(object)),
				releasedAt: now.Add(-proof.grace), release: retentionReplaced})
		} else {
			proof.held[key] = struct{}{}
		}
	}
	store.mu.Unlock()
	frontier := IntakeCheckpointFrontier{Owner: owner, Journal: 1, Checkpoint: 1}
	plan, err := planS3Retention(frontier, &proof)
	if err != nil || len(plan.Candidates) < 6 || len(plan.Candidates) != len(proof.retired) {
		t.Fatalf("expected the old publication's full closure: %+v, %v", plan, err)
	}
	store.mu.Lock()
	for _, candidate := range plan.Candidates {
		delete(store.objects, candidate.Key)
	}
	store.mu.Unlock()
	got := read(newConfig)
	for i, observed := range got {
		if !bytes.Equal(observed.body, want[i].body) || !slices.Equal(observed.labels, want[i].labels) {
			t.Errorf("replacement reader changed reply %d", i)
		}
	}
}
