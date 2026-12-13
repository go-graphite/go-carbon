package amruntime

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sync/atomic"
	"time"

	"github.com/prometheus/alertmanager/notify"
	"github.com/prometheus/alertmanager/types"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
)

type OwnershipOptions struct {
	TTL           time.Duration
	SkewMargin    time.Duration
	BucketTimeout time.Duration
}

type ownershipRecord struct {
	Owner      string    `json:"owner"`
	Expires    time.Time `json:"expires"`
	Generation uint64    `json:"generation"`
	Retired    uint64    `json:"retired,omitempty"`
}

type grant struct {
	record ownershipRecord
	tag    string
}

var (
	errOwnershipLost    = errors.New("Alertmanager checkpoint ownership lost")
	errInvalidOwnership = errors.New("invalid Alertmanager checkpoint ownership record")
)

func ownershipKey(id string) string { return "alertmanager/" + id + "/checkpoint-owner" }

func (r *Runtime) readGrant(ctx context.Context, id string) (grant, error) {
	ctx, cancel := context.WithTimeout(ctx, r.opts.Ownership.BucketTimeout)
	defer cancel()
	body, tag, err := r.bucket.GetVersion(ctx, ownershipKey(id))
	if errors.Is(err, alertstore.ErrNotFound) {
		return grant{}, nil
	}
	if err != nil {
		return grant{}, err
	}
	var record ownershipRecord
	if err := json.Unmarshal(body, &record); err != nil {
		return grant{}, fmt.Errorf("%w: %w", errInvalidOwnership, err)
	}
	if tag == "" || record.Generation == 0 || record.Retired > record.Generation ||
		(record.Owner == "") != record.Expires.IsZero() {
		return grant{}, errInvalidOwnership
	}
	return grant{record: record, tag: tag}, nil
}

func (r *Runtime) writeGrant(ctx context.Context, id string, record ownershipRecord, match string) (grant, error) {
	ctx, cancel := context.WithTimeout(ctx, r.opts.Ownership.BucketTimeout)
	defer cancel()
	body, err := json.Marshal(record)
	if err != nil {
		return grant{}, err
	}
	tag, err := r.bucket.PutIfMatch(ctx, ownershipKey(id), body, match)
	if err == nil && (tag == "" || tag == match) {
		err = errInvalidOwnership
	}
	return grant{record: record, tag: tag}, err
}

func (r *Runtime) claim(ctx context.Context, id string) (grant, error) {
	prior, err := r.readGrant(ctx, id)
	if err != nil {
		return grant{}, err
	}
	now := r.now()
	if prior.record.Owner != "" && now.Before(prior.record.Expires.Add(r.opts.Ownership.SkewMargin)) {
		return grant{}, nil
	}
	if prior.record.Generation == math.MaxUint64 {
		return grant{}, errInvalidOwnership
	}
	return r.writeGrant(ctx, id, ownershipRecord{
		Owner: r.ownerID, Expires: now.Add(r.opts.Ownership.TTL), Generation: prior.record.Generation + 1, Retired: prior.record.Retired,
	}, prior.tag)
}

func (r *Runtime) renew(ctx context.Context, id string, slot *tenantSlot) error {
	prior := slot.grant
	now := r.now()
	remaining := remainingOwnership(now, prior.record.Expires)
	if remaining <= 0 {
		return errOwnershipLost
	}
	if remaining > r.opts.Ownership.TTL-r.opts.Ownership.TTL/3 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, remaining)
	defer cancel()
	next := prior.record
	next.Expires = now.Add(r.opts.Ownership.TTL)
	renewed, err := r.writeGrant(ctx, id, next, prior.tag)
	if err != nil {
		return err
	}
	slot.grant = renewed
	if remainingOwnership(r.now(), prior.record.Expires) <= 0 {
		// A response after our old deadline cannot revive the dispatcher.
		return errOwnershipLost
	}
	slot.current.authority.expires.Store(&renewed.record.Expires)
	return nil
}

func (r *Runtime) release(ctx context.Context, id string, old grant) error {
	_, err := r.writeGrant(ctx, id, ownershipRecord{Generation: old.record.Generation, Retired: old.record.Retired}, old.tag)
	if errors.Is(err, alertstore.ErrPreconditionFailed) {
		// Already superseded. Never reread and overwrite the winner.
		return nil
	}
	return err
}

type deliveryAuthority struct {
	ctx     context.Context
	revoke  context.CancelFunc
	now     func() time.Time
	expires atomic.Pointer[time.Time]
}

func newDeliveryAuthority(now func() time.Time, expires time.Time) *deliveryAuthority {
	ctx, cancel := context.WithCancel(context.Background())
	a := &deliveryAuthority{ctx: ctx, revoke: cancel, now: now}
	a.expires.Store(&expires)
	return a
}

// Wall time is shared with the bucket's readers. Also honor the local
// monotonic budget if wall time steps back while this process holds a grant.
func remainingOwnership(now, expires time.Time) time.Duration {
	return min(expires.Sub(now), expires.Round(0).Sub(now.Round(0)))
}

func (a *deliveryAuthority) active() bool {
	return a != nil && a.ctx.Err() == nil && remainingOwnership(a.now(), *a.expires.Load()) > 0
}

func (a *deliveryAuthority) authorize(ctx context.Context) (context.Context, context.CancelFunc, bool) {
	now := a.now()
	remaining := remainingOwnership(now, *a.expires.Load())
	if remaining <= 0 || a.ctx.Err() != nil {
		return nil, nil, false
	}
	ctx, cancel := context.WithDeadline(ctx, now.Add(remaining))
	stop := context.AfterFunc(a.ctx, cancel)
	if a.ctx.Err() != nil {
		cancel()
	}
	return ctx, func() { stop(); cancel() }, true
}

// Alertmanager performs retries inside the notification pipeline. Gate each
// individual attempt and bound its I/O by the authority valid at its start.
type ownedNotifier struct {
	notify.Notifier
	authority *deliveryAuthority
}

func (n ownedNotifier) Notify(ctx context.Context, alerts ...*types.Alert) (bool, error) {
	ctx, cancel, ok := n.authority.authorize(ctx)
	if !ok {
		return false, errOwnershipLost
	}
	defer cancel()
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return n.Notifier.Notify(ctx, alerts...)
}

// The generated owner ID changes on every process start. A restarted process
// observes the same expiry rules as any other challenger.
func (opts OwnershipOptions) Validate() error {
	if opts.TTL <= 0 || opts.SkewMargin <= 0 || opts.BucketTimeout <= 0 || opts.BucketTimeout >= opts.TTL/3 {
		return errors.New("checkpoint ownership requires positive TTL and skew margin, and a bucket timeout below one third of the TTL")
	}
	return nil
}

func (r *Runtime) enableOwnership() error {
	opts := *r.opts.Ownership
	if err := opts.Validate(); err != nil {
		return err
	}
	bucket, ok := r.opts.Store.Bucket.(alertstore.ConditionalBucket)
	if !ok {
		return errors.New("checkpoint ownership requires conditional bucket writes")
	}
	r.opts.Ownership = &opts
	r.ownerID = rand.Text()
	r.bucket = bucket
	return nil
}
