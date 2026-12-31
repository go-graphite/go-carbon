package prompart

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

func TestS3FullCheckpointShards(t *testing.T) {
	t.Parallel()
	var store publicationS3
	reader := NewFloatReader(ReaderOptions{})
	defer reader.Close()
	p, err := OpenS3BlockPublisher(S3BlockUploadConfig{Read: store.endpoint(t)}, reader, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	owner, manifest := v2part.PartID{1}, v2part.Digest{2}
	store.mu.Lock()
	store.objects[p.sealKey(owner, 1)] = manifest[:]
	store.mu.Unlock()

	raw := make([]byte, intakeBaseShardBytes+1)
	raw[len(raw)-1] = 3
	image := io.NewSectionReader(bytes.NewReader(raw), 0, int64(len(raw)))
	base := IntakeCheckpointBase{Through: 1, Link: v2part.Digest{4}, Digest: sha256.Sum256(raw)}
	const prefix = "checkpoint"
	key := intakeBaseKey(prefix, owner, base)
	lastShard := intakeBaseShardKey(key, 1, sha256.Sum256(raw[len(raw)-1:]))
	store.setFault(func(w http.ResponseWriter, _ *http.Request, k string, persisted bool) bool {
		if k != lastShard || persisted {
			return false
		}
		publicationHTTPError(w, 403, "AccessDenied")
		return true
	})
	if err := p.PutIntakeCheckpointBase(ctx, prefix, owner, base, manifest, image); err == nil {
		t.Fatal("incomplete shard upload succeeded")
	}
	store.mu.Lock()
	_, published := store.objects[key]
	store.mu.Unlock()
	if published {
		t.Fatal("the manifest was published before its final shard")
	}

	store.setFault(nil)
	if err := p.PutIntakeCheckpointBase(ctx, prefix, owner, base, manifest, image); err != nil {
		t.Fatal(err)
	}
	var restored bytes.Buffer
	if err := p.ReadIntakeCheckpointBase(ctx, prefix, owner, base, &restored); err != nil || !bytes.Equal(restored.Bytes(), raw) {
		t.Fatalf("snapshot did not round-trip: %v", err)
	}

	store.mu.Lock()
	manifestBytes := bytes.Clone(store.objects[key])
	binary.LittleEndian.PutUint64(store.objects[key][len(intakeBaseManifestMagic):], uint64(MaxIntakeCheckpointBaseBytes)+1)
	store.mu.Unlock()
	if err := p.ReadIntakeCheckpointBase(ctx, prefix, owner, base, io.Discard); !errors.Is(err, ErrS3Corrupt) {
		t.Fatalf("oversized manifest was accepted: %v", err)
	}

	store.mu.Lock()
	store.objects[key] = manifestBytes
	store.objects[lastShard] = []byte{3, 5}
	store.mu.Unlock()
	if err := p.ReadIntakeCheckpointBase(ctx, prefix, owner, base, io.Discard); !errors.Is(err, ErrS3Corrupt) {
		t.Fatalf("oversized shard was accepted: %v", err)
	}

	store.mu.Lock()
	store.objects[lastShard] = []byte{5}
	store.mu.Unlock()
	if err := p.ReadIntakeCheckpointBase(ctx, prefix, owner, base, io.Discard); !errors.Is(err, ErrS3Corrupt) {
		t.Fatalf("corrupt shard was accepted: %v", err)
	}
}

func TestS3FullCheckpointOwnerRecordWidth(t *testing.T) {
	const journal = ^uint64(0) - 1
	lease := intakeCheckpointLease{
		binding: v2part.Digest{1},
		IntakeCheckpointFrontier: IntakeCheckpointFrontier{
			Owner: v2part.PartID{2}, Journal: journal, Checkpoint: journal - 1, Digest: v2part.Digest{3},
			Increment: IntakeCheckpointIncrement{Through: journal - 1, Digest: v2part.Digest{4}, Epoch: v2part.PartID{5}},
			Base:      IntakeCheckpointBase{Through: journal - 2, Link: v2part.Digest{6}, Digest: v2part.Digest{7}},
		},
	}
	token := rand.Text()
	raw := lease.appendOwner([]byte("released " + token))
	digest := sha256.Sum256(raw)
	checksum := base64.StdEncoding.EncodeToString(digest[:])
	body, err := readIntakeObject(&s3.GetObjectOutput{
		Body: io.NopCloser(bytes.NewReader(raw)), ChecksumSHA256: &checksum,
	}, intakeCheckpointOwnerLimit)
	if err != nil {
		t.Fatal(err)
	}
	var restored intakeCheckpointLease
	restored.binding = lease.binding
	got, err := parseIntakeCheckpointOwner(string(body[len("released "):]), &restored, false)
	if err != nil || got != token || restored.IntakeCheckpointFrontier != lease.IntakeCheckpointFrontier {
		t.Fatalf("full-width owner record did not round-trip: %v", err)
	}
}
