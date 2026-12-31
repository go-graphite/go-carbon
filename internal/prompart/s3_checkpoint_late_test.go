package prompart

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/points"
)

func TestS3RestoreLateBearingSeal(t *testing.T) {
	ctx, owner := t.Context(), v2part.PartID{1}
	var store publicationS3
	cfg := store.endpoint(t)
	live := NewFloatReader(ReaderOptions{})
	restored := NewFloatReader(ReaderOptions{})
	t.Cleanup(func() {
		if err := errors.Join(live.Close(), restored.Close()); err != nil {
			t.Error(err)
		}
	})
	writer, err := OpenS3BlockPublisher(S3BlockUploadConfig{Read: cfg}, live, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	// The late samples straddle an aligned range boundary. Check the
	// membership gap as well as the physical sample stream.
	late := []int64{ownerChunkRange - 20, ownerChunkRange + 20}
	head, _, err := PrepareFloatHead(map[string][]prom.WriteSeries{
		testTenant: {{
			Name: string(prom.AppendValidatedName(nil, testTenant, "late", nil)),
			Data: []points.Point{{Timestamp: 1000, Value: 1}, {Timestamp: late[0], Value: 2}, {Timestamp: late[1], Value: 3}},
			Late: prom.NewLateSamples(late),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	original := filepath.Join(t.TempDir(), "seal")
	seal, err := PublishFloatSeal(ctx, original, owner, 1, 1, live.WithFloatSealLabelBounds(head), true)
	if err != nil {
		t.Fatal(err)
	}
	live.InstallFloatSeal(seal, 0)
	if err := writer.PublishSeal(ctx, original, owner, 1, 1); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(original)
	if err != nil {
		t.Fatal(err)
	}
	manifest, _, err := readFloatSealManifest(root, owner, 1, 1, floatIntakeStream)
	if err := errors.Join(err, root.Close()); err != nil {
		t.Fatal(err)
	}
	if len(manifest.LateObjects) != 1 {
		t.Fatalf("want one late object, got %v", manifest.LateObjects)
	}
	part := manifest.Parts[0]
	ref := manifest.LateObjects[part]
	key := s3ObjectKey(writer.sealKey(owner, 1), "late", ref.SHA256)
	store.mu.Lock()
	raw := store.objects[key]
	if len(raw) != 0 {
		corrupt := append([]byte(nil), raw...)
		corrupt[len(corrupt)-1] ^= 1
		store.objects[key] = corrupt
	}
	store.mu.Unlock()
	if uint64(len(raw)) != ref.Bytes {
		t.Fatalf("late object size %d, want %d", len(raw), ref.Bytes)
	}
	cache := t.TempDir()
	path := filepath.Join(cache, "seal")
	if err := writer.RestoreIntakeSeal(ctx, path, owner, 1, 1); !errors.Is(err, ErrS3Corrupt) {
		t.Fatalf("corrupt late object: %v", err)
	}
	if entries, err := os.ReadDir(cache); err != nil || len(entries) != 0 {
		t.Fatalf("failed restore left files in cache: %v, %v", entries, err)
	}
	store.mu.Lock()
	store.objects[key] = raw
	store.mu.Unlock()
	if err := writer.RestoreIntakeSeal(ctx, path, owner, 1, 1); err != nil {
		t.Fatal(err)
	}
	recovered, err := OpenFloatSeal(ctx, path, owner, 1, 1, true)
	if err != nil {
		t.Fatal(err)
	}
	restored.InstallFloatSeal(recovered, 0)
	for _, req := range []prom.SelectRequest{
		{Tenant: testTenant, Start: 0, End: late[1]},
		{Tenant: testTenant, Start: late[0], End: late[0], LabelsOnly: true},
		{Tenant: testTenant, Start: ownerChunkRange, End: ownerChunkRange, LabelsOnly: true},
	} {
		want, err := live.Select(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		got, err := restored.Select(ctx, req)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Fatalf("restored query %+v: got %v, %v, want %v", req, got, err, want)
		}
		if req.LabelsOnly {
			continue
		}
		for _, chunkReq := range []prom.SelectRequest{req, {Tenant: testTenant, Start: ownerChunkRange, End: ownerChunkRange}} {
			want, wantBytes, err := live.SelectSourceChunks(ctx, chunkReq, prom.QueryLimits{}, 1<<20)
			if err != nil || len(want) == 0 || wantBytes == 0 {
				t.Fatalf("live chunk query %+v: %v, %v", chunkReq, want, err)
			}
			got, gotBytes, err := restored.SelectSourceChunks(ctx, chunkReq, prom.QueryLimits{}, 1<<20)
			if err != nil || gotBytes != wantBytes || !reflect.DeepEqual(got, want) {
				t.Fatalf("restored chunk query %+v: got %v, %d, %v, want %v, %d", chunkReq, got, gotBytes, err, want, wantBytes)
			}
		}
	}
}
