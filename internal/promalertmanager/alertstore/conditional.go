package alertstore

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"

	"google.golang.org/protobuf/encoding/protowire"
)

// ErrPreconditionFailed is the bucket equivalent of HTTP 412.
var ErrPreconditionFailed = errors.New("Alertmanager bucket precondition failed")

// ConditionalBucket returns a version with the corresponding bytes. An empty
// match means the key must be absent. A successful write returns its new ETag.
type ConditionalBucket interface {
	Bucket
	GetVersion(context.Context, string) ([]byte, string, error)
	PutIfMatch(context.Context, string, []byte, string) (string, error)
}

func fullStateKey(id string) string { return "alertmanager/" + id + "/fullstate" }

func (s Store) GetCheckpointVersion(ctx context.Context, id string) (Checkpoint, string, error) {
	if err := ValidateTenant(id); err != nil {
		return Checkpoint{}, "", err
	}
	bucket, ok := s.Bucket.(ConditionalBucket)
	if !ok {
		return Checkpoint{}, "", errors.New("Alertmanager bucket lacks conditional writes")
	}
	data, tag, err := bucket.GetVersion(ctx, fullStateKey(id))
	if err != nil {
		return Checkpoint{}, "", err
	}
	checkpoint, err := decodeCheckpoint(data)
	if err != nil {
		return Checkpoint{}, tag, &StateDecodeError{Err: err}
	}
	return checkpoint, tag, nil
}

func (s Store) PutCheckpointIfMatch(ctx context.Context, id string, checkpoint Checkpoint, match string) (string, error) {
	if err := ValidateTenant(id); err != nil {
		return "", err
	}
	bucket, ok := s.Bucket.(ConditionalBucket)
	if !ok {
		return "", errors.New("Alertmanager bucket lacks conditional writes")
	}
	// Filesystem and S3 can both use content-derived ETags. Force a new ETag
	// even for a handoff with identical state or a checkpoint that returns to
	// earlier contents. Mimir ignores this optional envelope field.
	checkpoint.revision = protowire.AppendString(protowire.AppendTag(nil, checkpointRevision, protowire.BytesType), rand.Text())
	data, err := checkpoint.encode()
	if err != nil {
		return "", err
	}
	tag, err := bucket.PutIfMatch(ctx, fullStateKey(id), data, match)
	if err == nil && (tag == "" || tag == match) {
		return "", fmt.Errorf("checkpoint write did not advance ETag for tenant %q", id)
	}
	return tag, err
}
