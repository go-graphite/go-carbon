package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble/vfs"
)

type pausedExpirationCodec struct {
	bucketCodec
	entered, release chan struct{}
	paused           atomic.Bool
}

func (c *pausedExpirationCodec) Drop(ctx context.Context, io ContinuationIO) error {
	if c.paused.CompareAndSwap(false, true) {
		close(c.entered)
		select {
		case <-c.release:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return c.bucketCodec.Drop(ctx, io)
}

func (*pausedExpirationCodec) Update(_ context.Context, io ContinuationIO, _ Metadata, _ []Point, _ int, _ func() time.Time, _ *ContinuationMaintenance) error {
	return io.Set(ContinuationBucketKey(7, []byte("new")), []byte("new write"))
}

// spec: Deleting 1 unchanged expiration candidate opens 0 additional catalog views under its writer stripe.
func TestPerfExpirationReusesPreparedMetadata(t *testing.T) {
	readBlocks := func(invalidateEpoch bool) uint64 {
		store, _ := openTestStore(t, "/store", Options{fs: vfs.NewMem(), ExactBlocks: true, CacheSize: 1 << 20})
		defer closeTestStore(t, store)
		store.StopBackground()
		metric := createTestMetric(t, store, "expiration.fixture")
		if err := store.db.Flush(); err != nil {
			t.Fatal(err)
		}
		if invalidateEpoch {
			store.mutationEpoch[store.metricStripe(metric.Name)].Store(math.MaxUint64)
		}
		before := store.db.Metrics().BlockCache
		if result, err := store.DeleteBatchIfUnchanged(t.Context(), []Metadata{metric}); err != nil || len(result) != 1 || result[0] != nil {
			t.Fatalf("delete: %v, %v", result, err)
		}
		after := store.db.Metrics().BlockCache
		return uint64(after.Hits + after.Misses - before.Hits - before.Misses)
	}
	stable, fenced := readBlocks(false), readBlocks(true)
	if stable >= fenced {
		t.Fatalf("stable candidate read %d blocks, forced revalidation read %d", stable, fenced)
	}
}

// Finish a mutation while key collection is paused, pinning the optimistic
// window instead of depending on the scheduler to race the two operations.
// spec: Expiration allows a concurrent write during preparation of a 2-name delete batch and rejects the changed candidate.
func TestPerfExpirationPreparationRevalidatesConcurrentMutation(t *testing.T) {
	for _, action := range []string{"update", "recreate", "saturated-update", "saturated-recreate"} {
		t.Run(action, func(t *testing.T) {
			codec := &pausedExpirationCodec{entered: make(chan struct{}), release: make(chan struct{})}
			s, now := openTestStore(t, "/store", Options{fs: vfs.NewMem(), ExactBlocks: true, TimeBuckets: true, Continuation: codec, MetadataCacheSize: 4 << 20})
			defer closeTestStore(t, s)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			old, peer := createTestMetric(t, s, "changed"), createTestMetric(t, s, "unchanged")
			if strings.HasPrefix(action, "saturated-") {
				s.mutationEpoch[s.metricStripe(old.Name)].Store(math.MaxUint64)
			}
			done := make(chan error, 1)
			go func() {
				outcomes, err := s.DeleteBatchIfUnchanged(ctx, []Metadata{old, peer})
				if err == nil && (len(outcomes) != 2 || !errors.Is(outcomes[0], ErrConflict) || outcomes[1] != nil) {
					err = fmt.Errorf("outcomes: %v", outcomes)
				}
				done <- err
			}()
			select {
			case <-codec.entered:
			case <-ctx.Done():
				t.Fatal("preparation did not start")
			}
			stripe := &s.metricMu[s.metricStripe(old.Name)]
			if !stripe.TryLock() {
				close(codec.release)
				<-done
				t.Fatal("key collection held the writer stripe")
			}
			stripe.Unlock()
			mutated := make(chan error, 1)
			go func() {
				var err error
				if strings.HasSuffix(action, "update") {
					err = s.UpdateMany(ctx, old.Name, []Point{{Timestamp: int64(now), Value: 7}})
				} else if err = s.Delete(ctx, old.Name); err == nil {
					_, err = s.Create(ctx, old.MetricConfig)
				}
				mutated <- err
			}()
			joined := false
			var mutationErr error
			select {
			case mutationErr = <-mutated:
				joined = true
			case <-ctx.Done():
				mutationErr = errors.New("key collection blocked a writer")
			}
			close(codec.release)
			if !joined {
				<-mutated
			}
			deleteErr := <-done
			if mutationErr != nil || deleteErr != nil {
				t.Fatalf("mutation=%v delete=%v", mutationErr, deleteErr)
			}
			fresh, err := s.Metadata(ctx, old.Name)
			if err != nil || fresh.ID == old.ID && fresh.Generation == old.Generation && fresh.Revision == old.Revision {
				t.Fatalf("lost mutation: %+v %v", fresh, err)
			}
			if strings.HasSuffix(action, "update") {
				io := s.newContinuationIO(ctx, s.db, nil, fresh)
				value, err := io.Get(ContinuationBucketKey(7, []byte("new")))
				io.Close()
				if err != nil || string(value) != "new write" {
					t.Fatalf("lost new key: %q %v", value, err)
				}
			}
			if _, err := s.Metadata(ctx, peer.Name); !errors.Is(err, ErrNotFound) {
				t.Fatalf("unchanged peer survived: %v", err)
			}
		})
	}
}

type pausedRelayoutExpirationCodec struct{ pausedExpirationCodec }

func (*pausedRelayoutExpirationCodec) Create(ctx context.Context, io ContinuationIO, m Metadata, now func() time.Time) error {
	return relayoutCodec{}.Create(ctx, io, m, now)
}
func (*pausedRelayoutExpirationCodec) RelayoutPlan(ctx context.Context, io ContinuationIO) (RelayoutPlan, error) {
	return relayoutCodec{}.RelayoutPlan(ctx, io)
}
func (c *pausedRelayoutExpirationCodec) Drop(ctx context.Context, io ContinuationIO) error {
	if err := c.pausedExpirationCodec.Drop(ctx, io); err != nil {
		return err
	}
	value, err := io.Get([]byte("b"))
	if err != nil {
		return err
	}
	if string(value) == "v7" {
		return io.DeletePrefix(ContinuationBucketKey(0, nil))
	}
	return nil
}

func TestExpirationPreparationRevalidatesRelayout(t *testing.T) {
	codec := &pausedRelayoutExpirationCodec{pausedExpirationCodec: pausedExpirationCodec{entered: make(chan struct{}), release: make(chan struct{})}}
	s, _ := openTestStore(t, "/store", Options{fs: vfs.NewMem(), ExactBlocks: true, TimeBuckets: true, Continuation: codec})
	defer closeTestStore(t, s)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	old := createTestMetric(t, s, "expired")
	done := make(chan error, 1)
	go func() {
		outcomes, err := s.DeleteBatchIfUnchanged(ctx, []Metadata{old})
		if err == nil && (len(outcomes) != 1 || !errors.Is(outcomes[0], ErrConflict)) {
			err = fmt.Errorf("outcomes: %v", outcomes)
		}
		done <- err
	}()
	select {
	case <-codec.entered:
	case <-ctx.Done():
		t.Fatal("preparation did not start")
	}
	plan, err := codec.RelayoutPlan(ctx, s.newContinuationIO(ctx, s.db, nil, old))
	if err == nil {
		err = s.relayoutGroup(ctx, []relayoutItem{{m: old, plan: plan}})
	}
	close(codec.release)
	deleteErr := <-done
	if err != nil || deleteErr != nil {
		t.Fatalf("relayout=%v delete=%v", err, deleteErr)
	}
	fresh, err := s.Metadata(ctx, old.Name)
	if err != nil || fresh.Revision != old.Revision+1 || !fresh.LastUpdate.Equal(old.LastUpdate) {
		t.Fatalf("relayout fence/activity: %+v %v", fresh, err)
	}
	if countStoreKeys(t, s) != 1 {
		t.Fatal("lost relocated key")
	}
	outcomes, err := s.DeleteBatchIfUnchanged(ctx, []Metadata{fresh})
	if err != nil || len(outcomes) != 1 || outcomes[0] != nil || countStoreKeys(t, s) != 0 {
		t.Fatalf("fresh expiration: %v %v", outcomes, err)
	}
}
