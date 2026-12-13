package alertstore

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"testing"

	"github.com/prometheus/alertmanager/cluster/clusterpb"
	"google.golang.org/protobuf/proto"
)

func TestFilesystemConditionalWrites(t *testing.T) {
	dir := t.TempDir()
	first, err := OpenFilesystem(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	defer first.Close()
	second, err := OpenFilesystem(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()

	ctx := t.Context()
	const key = "alertmanager/test/value"
	if _, _, err := first.GetVersion(ctx, key); !errors.Is(err, ErrNotFound) {
		t.Fatalf("read missing key: %v", err)
	}
	tag, err := first.PutIfMatch(ctx, key, []byte("0"), "")
	if err != nil || tag == "" {
		t.Fatalf("create: ETag %q, err %v", tag, err)
	}
	if _, err := second.PutIfMatch(ctx, key, []byte("false create"), ""); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("create existing key: %v", err)
	}

	// All contenders observe the same version before their first write.
	// The filesystem lock must extend across the read, compare and rename,
	// including when the two handles were opened independently.
	const count = 8
	start := make(chan struct{})
	errs := make(chan error, count)
	var wg sync.WaitGroup
	for i := range count {
		bucket := first
		if i%2 == 0 {
			bucket = second
		}
		wg.Go(func() {
			<-start
			data, match := []byte("0"), tag
			for range count {
				n, err := strconv.Atoi(string(data))
				if err != nil {
					errs <- err
					return
				}
				_, err = bucket.PutIfMatch(ctx, key, []byte(strconv.Itoa(n+1)), match)
				if !errors.Is(err, ErrPreconditionFailed) {
					errs <- err
					return
				}
				data, match, err = bucket.GetVersion(ctx, key)
				if err != nil {
					errs <- err
					return
				}
			}
			errs <- fmt.Errorf("could not advance the ETag")
		})
	}
	close(start)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	body, tip, err := first.GetVersion(ctx, key)
	if err != nil || string(body) != strconv.Itoa(count) || tip == tag {
		t.Fatalf("ETag chain lost an update: body %q, ETag %q, err %v", body, tip, err)
	}
	if _, err := first.PutIfMatch(ctx, key, []byte("old change"), tag); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("stale writer: %v", err)
	}
}

func TestCheckpointConditionalRevisionPreservesState(t *testing.T) {
	bucket, err := OpenFilesystem(t.TempDir(), true)
	if err != nil {
		t.Fatal(err)
	}
	defer bucket.Close()
	store := Store{Bucket: bucket}
	ctx := t.Context()
	const id = "test"
	state := &clusterpb.FullState{Parts: []*clusterpb.Part{{Key: "unknown:test", Data: []byte("original")}}}
	checkpoint := Checkpoint{State: state, unknown: appendString(nil, 99, "retain")}
	if err := store.PutCheckpoint(ctx, id, checkpoint); err != nil {
		t.Fatal(err)
	}
	loaded, originalTag, err := store.GetCheckpointVersion(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	nextTag, err := store.PutCheckpointIfMatch(ctx, id, loaded, originalTag)
	if err != nil {
		t.Fatal(err)
	}
	reloaded, actualTag, err := store.GetCheckpointVersion(ctx, id)
	if err != nil || actualTag != nextTag || nextTag == originalTag || !proto.Equal(reloaded.State, state) ||
		!bytes.Equal(reloaded.unknown, checkpoint.unknown) {
		t.Fatalf("promotion changed state or did not advance ETag: got %q, new %q, err %v", actualTag, nextTag, err)
	}
	tip, err := store.PutCheckpointIfMatch(ctx, id, reloaded, nextTag)
	if err != nil || tip == nextTag || tip == originalTag {
		t.Fatalf("same state must renew ETag: %q, %v", tip, err)
	}
	if _, err := store.PutCheckpointIfMatch(ctx, id, reloaded, nextTag); !errors.Is(err, ErrPreconditionFailed) {
		t.Fatalf("previous owner reused a checkpoint ETag: %v", err)
	}
	current, _, err := store.GetCheckpointVersion(ctx, id)
	if err != nil || len(current.revision) != len(reloaded.revision) || !bytes.Equal(current.unknown, checkpoint.unknown) {
		t.Fatalf("revision grew or displaced unknown fields: %v", err)
	}
}
