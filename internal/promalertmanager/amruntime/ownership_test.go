package amruntime

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/prometheus/alertmanager/nflog/nflogpb"
	"github.com/prometheus/alertmanager/notify"
	"github.com/prometheus/alertmanager/types"
	"github.com/prometheus/common/model"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertsapi"
	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
)

const ownershipTenant = "main"

type fakeOwnershipClock struct{ value atomic.Pointer[time.Time] }

func (c *fakeOwnershipClock) set(value time.Time) { c.value.Store(&value) }
func (c *fakeOwnershipClock) now() time.Time      { return *c.value.Load() }

func ownershipPair(t *testing.T) (alertstore.Store, *Runtime, *Runtime, *fakeOwnershipClock, *fakeOwnershipClock) {
	t.Helper()
	root := t.TempDir()
	first, err := alertstore.OpenFilesystem(root, true)
	if err != nil {
		t.Fatal(err)
	}
	second, err := alertstore.OpenFilesystem(root, true)
	if err != nil {
		first.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		first.Close()
		second.Close()
	})
	store := alertstore.Store{Bucket: first}
	configure(t, store, ownershipTenant, simpleConfig)
	newRuntime := func(bucket alertstore.Bucket) (*Runtime, *fakeOwnershipClock) {
		r, err := New(Options{
			Store: alertstore.Store{Bucket: bucket}, Tenants: []string{ownershipTenant},
			ExternalURL:  &url.URL{Scheme: "http", Host: "127.0.0.1:8080", Path: Prefix},
			PollInterval: time.Second, PersistInterval: time.Hour, Retention: 120 * time.Hour,
			Logger:    slog.New(slog.NewTextHandler(io.Discard, nil)),
			Ownership: &OwnershipOptions{TTL: 9 * time.Second, SkewMargin: 2 * time.Second, BucketTimeout: time.Second},
		})
		if err != nil {
			t.Fatal(err)
		}
		clock := new(fakeOwnershipClock)
		clock.set(time.Now())
		r.now = clock.now
		t.Cleanup(func() {
			if err := r.Close(context.Background()); err != nil {
				t.Error(err)
			}
		})
		return r, clock
	}
	r1, clock1 := newRuntime(first)
	r2, clock2 := newRuntime(second)
	return store, r1, r2, clock1, clock2
}

func reconcileOwnership(t *testing.T, r *Runtime) error {
	t.Helper()
	slot := r.tenant(ownershipTenant)
	slot.mu.Lock()
	defer slot.mu.Unlock()
	return r.syncTenant(t.Context(), ownershipTenant, slot, false)
}

func assertRole(t *testing.T, r *Runtime, owner bool) {
	t.Helper()
	slot := r.tenant(ownershipTenant)
	if slot.current == nil || slot.current.authority.active() != owner || (slot.grant.tag != "") != owner {
		t.Fatalf("want owner=%v, got loaded=%v, grant=%+v", owner, slot.current != nil, slot.grant)
	}
}

func TestOwnershipColdClaimRenewalExpiryAndGracefulRelease(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, first, second, clock1, clock2 := ownershipPair(t)
		first.reconcile(t.Context())
		second.reconcile(t.Context())
		assertRole(t, first, true)
		assertRole(t, second, false)

		slot := first.tenant(ownershipTenant)
		initial, initialCheckpoint := slot.grant, slot.checkpointTag
		if initial.record.Generation != 1 || initial.record.Owner != first.ownerID || initialCheckpoint == "" {
			t.Fatalf("unexpected cold claim: %+v, checkpoint %q", initial, initialCheckpoint)
		}
		clock1.set(clock1.now().Add(4 * time.Second))
		first.reconcile(t.Context())
		renewed := slot.grant
		if renewed.tag == initial.tag || renewed.record.Generation != 1 || renewed.record.Owner != initial.record.Owner ||
			!renewed.record.Expires.After(initial.record.Expires) {
			t.Fatalf("renewal changed generation or failed to extend expiry: %+v, prior %+v", renewed, initial)
		}

		clock1.set(renewed.record.Expires)
		if slot.current.authority.active() {
			t.Fatal("first owner can deliver at expiry")
		}
		earliest := renewed.record.Expires.Add(second.opts.Ownership.SkewMargin)
		clock2.set(earliest.Add(-time.Nanosecond))
		second.reconcile(t.Context())
		assertRole(t, second, false)

		clock2.set(earliest)
		second.reconcile(t.Context())
		assertRole(t, second, true)
		winner := second.tenant(ownershipTenant)
		if winner.grant.record.Generation != 2 || winner.grant.record.Owner != second.ownerID ||
			winner.checkpointTag == initialCheckpoint {
			t.Fatalf("takeover did not advance authority: %+v, ETag %q", winner.grant, winner.checkpointTag)
		}
		if _, err := store.PutCheckpointIfMatch(t.Context(), ownershipTenant, alertstore.Checkpoint{}, initialCheckpoint); !errors.Is(err, alertstore.ErrPreconditionFailed) {
			t.Fatalf("delayed owner can overwrite the promoted state: %v", err)
		}

		if err := first.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		got, err := second.readGrant(t.Context(), ownershipTenant)
		if err != nil || got.tag != winner.grant.tag || got.record.Owner != second.ownerID {
			t.Fatalf("old owner's shutdown released the winner: %+v, %v", got, err)
		}
		if err := second.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		released, err := first.readGrant(t.Context(), ownershipTenant)
		if err != nil || released.record.Owner != "" || !released.record.Expires.IsZero() || released.record.Generation != 2 {
			t.Fatalf("release retained a live owner or reset the generation: %+v, %v", released, err)
		}
		clock1.set(earliest)
		first.reconcile(t.Context())
		assertRole(t, first, true)
		if slot.grant.record.Generation != 3 {
			t.Fatalf("could not claim immediately after graceful release: %+v", slot.grant)
		}
	})
}

func TestOwnershipStaleCheckpointDemotesAndReadsLatestTip(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, first, _, _, _ := ownershipPair(t)
		first.reconcile(t.Context())
		assertRole(t, first, true)
		slot := first.tenant(ownershipTenant)
		old := slot.current.authority
		checkpoint, tip, err := store.GetCheckpointVersion(t.Context(), ownershipTenant)
		if err != nil {
			t.Fatal(err)
		}
		for range 3 {
			tip, err = store.PutCheckpointIfMatch(t.Context(), ownershipTenant, checkpoint, tip)
			if err != nil {
				t.Fatal(err)
			}
		}
		slot.mu.Lock()
		err = first.persistOwner(t.Context(), ownershipTenant, slot)
		slot.mu.Unlock()
		if !errors.Is(err, alertstore.ErrPreconditionFailed) {
			t.Fatalf("stale write error = %v", err)
		}
		assertRole(t, first, false)
		if slot.checkpointTag != tip {
			t.Fatalf("standby read ETag %q, want current tip %q", slot.checkpointTag, tip)
		}
		if old.active() {
			t.Fatal("checkpoint conflict did not revoke delivery")
		}
		n := &countingNotifier{}
		_, err = (ownedNotifier{Notifier: n, authority: old}).Notify(t.Context())
		if !errors.Is(err, errOwnershipLost) || n.calls != 0 {
			t.Fatalf("revoked notifier delivered: %d calls, err %v", n.calls, err)
		}
		h := first.Handler(alertsapi.Limits{})
		expectHTTP(t, h, ownershipTenant, "POST", apiPrefix+"/alerts", []any{alertBody(time.Now(), "blocked")}, http.StatusServiceUnavailable)
		expectHTTP(t, h, ownershipTenant, "GET", apiPrefix+"/status", nil, http.StatusOK)
	})
}

func TestInvalidOwnershipDoesNotTouchCheckpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		store, first, _, _, _ := ownershipPair(t)
		bucket := store.Bucket.(alertstore.ConditionalBucket)
		if _, err := store.PutCheckpointIfMatch(t.Context(), ownershipTenant, alertstore.Checkpoint{}, ""); err != nil {
			t.Fatal(err)
		}
		const fullstate = "alertmanager/main/fullstate"
		body, tag, err := bucket.GetVersion(t.Context(), fullstate)
		if err != nil {
			t.Fatal(err)
		}
		for _, bad := range []string{"{truncated", `{"owner":"unknown","generation":1}`} {
			if err := bucket.Put(t.Context(), ownershipKey(ownershipTenant), []byte(bad)); err != nil {
				t.Fatal(err)
			}
			if err := reconcileOwnership(t, first); !errors.Is(err, errInvalidOwnership) {
				t.Fatalf("expected corrupt ownership error: %v", err)
			}
			assertRole(t, first, false)
			h := first.Handler(alertsapi.Limits{})
			expectHTTP(t, h, ownershipTenant, "GET", apiPrefix+"/silences", nil, http.StatusOK)
			expectHTTP(t, h, ownershipTenant, "POST", apiPrefix+"/silences", silenceBody(time.Now(), "blocked"), http.StatusServiceUnavailable)
		}
		if err := first.Close(t.Context()); err != nil {
			t.Fatal(err)
		}
		after, actual, err := bucket.GetVersion(t.Context(), fullstate)
		if err != nil || actual != tag || !bytes.Equal(after, body) {
			t.Fatalf("invalid ownership changed fullstate: ETag %q, want %q, err %v", actual, tag, err)
		}
	})
}

func TestPromotionRestoresSilenceAndNotificationDeduplication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, first, second, clock1, clock2 := ownershipPair(t)
		first.reconcile(t.Context())
		second.reconcile(t.Context())
		h1 := first.Handler(alertsapi.Limits{})
		h2 := second.Handler(alertsapi.Limits{})
		now := time.Now()

		body := expectHTTP(t, h1, ownershipTenant, "POST", apiPrefix+"/silences", silenceBody(now, "Muted"), http.StatusOK)
		var added struct {
			ID string `json:"silenceID"`
		}
		if err := json.Unmarshal([]byte(body), &added); err != nil || added.ID == "" {
			t.Fatalf("silence POST returned %q, err %v", body, err)
		}
		second.reconcile(t.Context())
		path := apiPrefix + "/silence/" + added.ID
		expectHTTP(t, h2, ownershipTenant, "GET", path, nil, http.StatusOK)
		expectHTTP(t, h2, ownershipTenant, "DELETE", path, nil, http.StatusServiceUnavailable)
		expectHTTP(t, h2, ownershipTenant, "POST", apiPrefix+"/alerts", []any{alertBody(now, "Blocked")}, http.StatusServiceUnavailable)
		expectHTTP(t, h2, ownershipTenant, "GET", Prefix+"/-/ready", nil, http.StatusServiceUnavailable)

		owner := first.tenant(ownershipTenant)
		firing := &types.Alert{Alert: model.Alert{Labels: model.LabelSet{"alertname": "Sent"}, EndsAt: now.Add(time.Hour)}}
		receiver := &nflogpb.Receiver{GroupName: "main", Integration: "webhook"}
		ctx := notify.WithGroupKey(notify.WithRepeatInterval(t.Context(), time.Hour), "sent")
		n := &countingNotifier{}
		owned := ownedNotifier{Notifier: n, authority: owner.current.authority}
		dedup := notify.NewDedupStage(n, owner.current.state.NotificationLog, receiver)
		sent, deliver, err := dedup.Exec(ctx, first.opts.Logger, firing)
		if err != nil || len(deliver) != 1 {
			t.Fatalf("first delivery dedup: %v, %v", deliver, err)
		}
		if _, err := owned.Notify(sent, deliver...); err != nil || n.calls != 1 {
			t.Fatalf("active notifier calls=%d err=%v", n.calls, err)
		}
		if _, _, err := notify.NewSetNotifiesStage(owner.current.state.NotificationLog, receiver).Exec(sent, first.opts.Logger, deliver...); err != nil {
			t.Fatal(err)
		}
		owner.mu.Lock()
		err = first.persistOwner(t.Context(), ownershipTenant, owner)
		owner.mu.Unlock()
		if err != nil {
			t.Fatal(err)
		}

		expiry := owner.grant.record.Expires
		clock1.set(expiry)
		clock2.set(expiry.Add(second.opts.Ownership.SkewMargin))
		second.reconcile(t.Context())
		assertRole(t, second, true)
		expectHTTP(t, h2, ownershipTenant, "GET", Prefix+"/-/ready", nil, http.StatusOK)
		if restored := expectHTTP(t, h2, ownershipTenant, "GET", path, nil, http.StatusOK); !strings.Contains(restored, added.ID) {
			t.Fatalf("promoted owner lost silence %s", added.ID)
		}
		if _, err := owned.Notify(ctx, firing); !errors.Is(err, errOwnershipLost) || n.calls != 1 {
			t.Fatalf("expired owner invoked receiver again calls=%d err=%v", n.calls, err)
		}
		active := second.tenant(ownershipTenant).current
		dedup = notify.NewDedupStage(n, active.state.NotificationLog, receiver)
		if _, deliver, err := dedup.Exec(ctx, second.opts.Logger, firing); err != nil || len(deliver) != 0 {
			t.Fatalf("promoted owner redelivered persisted group: %v, %v", deliver, err)
		}
		if _, deliver, err := dedup.Exec(notify.WithGroupKey(ctx, "new"), second.opts.Logger, firing); err != nil || len(deliver) != 1 {
			t.Fatalf("promoted owner suppressed new group: %v, %v", deliver, err)
		}
	})
}

type countingNotifier struct{ calls int }

func (n *countingNotifier) Notify(ctx context.Context, _ ...*types.Alert) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	n.calls++
	return false, nil
}

func (n *countingNotifier) SendResolved() bool { return false }
