package prompart

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
	"github.com/go-graphite/go-carbon/points"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
)

type sealTestHTTP func(*http.Request) (*http.Response, error)

func (f sealTestHTTP) Do(req *http.Request) (*http.Response, error) { return f(req) }

func publishTestSeals(t *testing.T, seals uint64) S3ReadConfig {
	t.Helper()
	var store publicationS3
	cfg := store.endpoint(t)
	cfg.ConcurrentGets, cfg.QueryReadWorkers = 16, 4
	local := NewFloatReader(ReaderOptions{})
	t.Cleanup(func() { _ = local.Close() })
	writer, err := OpenS3BlockPublisher(S3BlockUploadConfig{Read: cfg}, local, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	owner := v2part.PartID{1}
	for seq := uint64(1); seq <= seals; seq++ {
		var series []prom.WriteSeries
		count := 3
		if seq == 5 {
			count = s3BatchRows + 3
		}
		for i := range count {
			name := prom.AppendValidatedName(nil, testTenant, fmt.Sprintf("recent_%d", i), nil)
			ts := int64(seq) * 10
			series = append(series, prom.WriteSeries{Name: string(name), Data: []points.Point{
				{Timestamp: ts, Value: float64(seq + uint64(i))},
				{Timestamp: ts + 10, Value: float64(seq)},
			}})
		}
		head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{testTenant: series})
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, fmt.Sprint(seq))
		seal, err := PublishFloatSeal(t.Context(), path, owner, seq, seq, head, true)
		if err != nil {
			t.Fatal(err)
		}
		local.InstallFloatSeal(seal, 0)
		if err := writer.PublishSeal(t.Context(), path, owner, seq, seq); err != nil {
			t.Fatal(err)
		}
	}
	return cfg
}

func sealLookaheadFixture(t *testing.T, seals uint64, hook func(*http.Request, func() (*http.Response, error)) (*http.Response, error)) *Reader {
	t.Helper()
	cfg := publishTestSeals(t, seals)
	client := cfg.Client.HTTPClient
	cfg.Client.HTTPClient = sealTestHTTP(func(req *http.Request) (*http.Response, error) {
		if req.Header.Get("Range") != "" {
			return hook(req, func() (*http.Response, error) { return client.Do(req) })
		}
		return client.Do(req)
	})
	r, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = r.Close() })
	if uint64(len(r.blocks)) != seals {
		t.Fatalf("mounted %d seals, want %d", len(r.blocks), seals)
	}
	return r
}

// Run the original block visitor and its existing per-part range fetches.
func serialSealSelect(ctx context.Context, r *Reader, req prom.SelectRequest, limits prom.QueryLimits, maxBytes int64) ([]prom.SelectSeries, int64, error) {
	blocks, plan, err := r.pinSelect(ctx, req)
	if err != nil {
		return nil, 0, err
	}
	defer r.mu.RUnlock()
	accounting := queryAccounting{limits: limits, maxChunkBytes: maxBytes}
	if req.LabelsOnly {
		accounting.limits.MaxSamples = 0
	}
	var sets []storage.SeriesSet
	for i := range blocks {
		if !plan.matchesBlock(blocks[i]) {
			continue
		}
		rows, err := r.selectBlock(ctx, &blocks[i], plan, &accounting)
		if err != nil {
			return nil, accounting.chunkBytes, err
		}
		sets = append(sets, &importedSeriesSet{remaining: rows})
	}
	rows, err := collectSelectRows(ctx, sets, req, false, nil)
	return rows, accounting.chunkBytes, err
}

func TestS3SealLookaheadMatchesSerial(t *testing.T) {
	t.Parallel()
	var corrupt []string
	r := sealLookaheadFixture(t, 12, func(req *http.Request, send func() (*http.Response, error)) (*http.Response, error) {
		resp, err := send()
		if err != nil {
			return nil, err
		}
		for _, key := range corrupt {
			if strings.HasSuffix(req.URL.Path, "/"+key) {
				raw, err := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if err != nil {
					return nil, err
				}
				raw[0] ^= 0x80
				resp.Body = io.NopCloser(bytes.NewReader(raw))
				break
			}
		}
		return resp, nil
	})
	// Exercise the transport faults even after successful reads of these ranges.
	source := r.blocks[0].parts[0].s3Data.source
	source.ranges.budget = 0
	req := prom.SelectRequest{Tenant: testTenant, Start: 1, End: 150}
	for _, tc := range []struct {
		name           string
		limits         prom.QueryLimits
		maxBytes       int64
		labelsOnly     bool
		corruptIndices []int
	}{
		{name: "rows"},
		{name: "labels", labelsOnly: true},
		{name: "series", limits: prom.QueryLimits{MaxFetchedSeries: 2}},
		{name: "chunks", limits: prom.QueryLimits{MaxFetchedChunks: 7}},
		{name: "samples", limits: prom.QueryLimits{MaxSamples: 7}},
		{name: "bytes", maxBytes: 40},
		{name: "ordered errors", corruptIndices: []int{1, 3}},
		{name: "limit before corruption", limits: prom.QueryLimits{MaxFetchedSeries: 2}, corruptIndices: []int{1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req.LabelsOnly = tc.labelsOnly
			corrupt = nil
			for _, i := range tc.corruptIndices {
				corrupt = append(corrupt, r.blocks[i].parts[0].s3Data.key)
			}
			want, wantBytes, wantErr := serialSealSelect(t.Context(), r, req, tc.limits, tc.maxBytes)
			got, gotBytes, gotErr := r.selectWithLimits(t.Context(), req, tc.limits, false, tc.maxBytes)
			if !reflect.DeepEqual(got, want) || gotBytes != wantBytes || fmt.Sprint(gotErr) != fmt.Sprint(wantErr) {
				t.Fatalf("got %d rows, %d bytes, %v; want %d rows, %d bytes, %v", len(got), gotBytes, gotErr, len(want), wantBytes, wantErr)
			}
			if tc.name == "rows" && len(got) != s3BatchRows+3 {
				t.Fatalf("expected every series across the batch boundary, got %d", len(got))
			}
			if tc.name == "ordered errors" && (!errors.Is(gotErr, ErrS3Corrupt) || !strings.Contains(gotErr.Error(), corrupt[0])) {
				t.Fatalf("expected first corrupt block error, got %v", gotErr)
			}
			if tc.limits != (prom.QueryLimits{}) && gotErr == nil {
				t.Fatal("the query should exceed a limit")
			}
		})
	}
}

func TestS3SealLookaheadStartsLaterPartsAndCancels(t *testing.T) {
	started := make(chan string, 16)
	r := sealLookaheadFixture(t, 4, func(req *http.Request, _ func() (*http.Response, error)) (*http.Response, error) {
		started <- req.URL.Path
		<-req.Context().Done()
		return nil, req.Context().Err()
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	req := prom.SelectRequest{Tenant: testTenant, Start: 1, End: 150}
	blocks, plan, err := r.pinSelect(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	defer r.mu.RUnlock()
	done := make(chan error, 1)
	go func() {
		done <- r.visitPinnedSelect(ctx, req, blocks, plan, &queryAccounting{}, nil)
	}()
	var seenFirst, seenLater bool
	for range 4 {
		select {
		case key := <-started:
			first := strings.HasSuffix(key, "/"+blocks[0].parts[0].s3Data.key)
			seenFirst, seenLater = seenFirst || first, seenLater || !first
		case <-ctx.Done():
			t.Fatal("lookahead did not start four GETs while the first part was blocked")
		}
	}
	slots := blocks[0].parts[0].s3Data.source.slots
	if !seenFirst || !seenLater || len(plan.s3Reads) != 4 || len(slots) != 4 {
		t.Fatalf("first %v, later %v, select slots %d, mount slots %d", seenFirst, seenLater, len(plan.s3Reads), len(slots))
	}
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("canceled Select did not finish")
	}
	if len(plan.s3Reads) != 0 || len(slots) != 0 {
		t.Fatalf("slots still held after Select: %d / %d", len(plan.s3Reads), len(slots))
	}
}

// spec: Prometheus S3 seal lookahead keeps prefetch within 128 ranges and 8 MiB.
func TestPerfS3SealLookaheadBounds(t *testing.T) {
	if s3LookaheadRanges != 128 || s3LookaheadBytes != 8<<20 {
		t.Fatalf("seal lookahead allows %d ranges and %d bytes, want 128 ranges and 8 MiB", s3LookaheadRanges, s3LookaheadBytes)
	}
	for _, tc := range []struct {
		name       string
		frames     int
		frameBytes int64
	}{
		{name: "ranges", frames: 64, frameBytes: dataBlockSize},
		{name: "bytes", frames: 32, frameBytes: 4 * dataBlockSize},
	} {
		t.Run(tc.name, func(t *testing.T) {
			obj, _ := s3RangeFixture(t, 4, nil)
			frames := make([]int64, tc.frames)
			runs := make([]run, tc.frames)
			keys := make([]labels.Labels, tc.frames)
			for i := range frames {
				frames[i] = int64(i) * tc.frameBytes
				runs[i] = run{Offset: uint64(i * dataBlockSize), Bytes: 1, MinMS: 1, MaxMS: 2}
			}
			part := sealedPart{
				desc: partDescriptor{Tenant: testTenant, Group: intakeGroup, SourceBounds: sourceBounds{MinTime: 1, MaxTime: 3}},
				runs: runs, keys: keys, frames: frames, matched: true,
				s3Data: &s3PartData{source: obj.source, key: obj.key, size: int64(tc.frames) * tc.frameBytes, digests: make([]v2part.Digest, tc.frames)},
			}
			var blocks []sealedBlock
			for range 5 {
				blocks = append(blocks, floatSealReadBlock(part, nil))
			}
			ctx, cancel := context.WithCancel(t.Context())
			ahead := s3SealLookahead{ctx: ctx, cancel: cancel}
			defer ahead.close()
			plan := selectPlan{tenant: testTenant, window: sourceWindow{start: 1, end: 3}, s3Reads: make(s3QueryBudget, 4)}
			batch := ahead.batch(0, blocks, plan, nil)
			if batch == nil || ahead.next != 2 || len(ahead.queue) != 1 {
				t.Fatalf("expected two admissions, got %d with %d queued", ahead.next, len(ahead.queue))
			}
			if batch.ranges+ahead.ranges > s3LookaheadRanges || batch.bytes+ahead.bytes > s3LookaheadBytes {
				t.Fatal("admitted work exceeds a lookahead bound")
			}
			ahead.close()
			if len(ahead.queue) != 0 || ahead.ranges != 0 || ahead.bytes != 0 || len(plan.s3Reads) != 0 || len(obj.source.slots) != 0 {
				t.Fatal("lookahead retained a buffer or slot after cancellation")
			}
		})
	}
}
