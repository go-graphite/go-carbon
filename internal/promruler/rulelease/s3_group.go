package rulelease

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"
)

type s3Group struct {
	version
	Owner        string    `json:"owner"`
	Epoch        uint64    `json:"epoch"`
	Expires      time.Time `json:"expires"`
	Activation   time.Time `json:"activation_tick"`
	Promoted     bool      `json:"promoted"`
	LastTick     time.Time `json:"last_tick"`
	RetiredEpoch uint64    `json:"retired_epoch,omitempty"`
	Pending      *s3Slot   `json:"pending,omitempty"`
}

type s3Slot struct {
	ID     string    `json:"id"`
	Epoch  uint64    `json:"epoch"`
	Tick   time.Time `json:"tick"`
	Retire bool      `json:"retire,omitempty"`
}

var errActivationRequired = errors.New("S3 rule ownership requires writable owner activation")

func (c *S3) readGroup(ctx context.Context, object string) (s3Group, string, error) {
	var r s3Group
	etag, err := c.read(ctx, object, &r)
	if err == nil && etag != "" {
		if !validMember(r.Revision) || r.Epoch == 0 || !validMember(r.Owner) || r.Activation.IsZero() || r.RetiredEpoch > r.Epoch ||
			(r.Pending != nil && (!validMember(r.Pending.ID) || r.Pending.Epoch == 0 ||
				r.Pending.Epoch > r.Epoch || r.Pending.Tick.IsZero())) {
			err = fmt.Errorf("invalid S3 rule group ownership record %q", object)
		}
	}
	return r, etag, err
}

// Acquire can renew an active generation. A fresh generation requires
// AcquireActivated to prove that the writable owner has fenced its predecessor.
func (c *S3) Acquire(ctx context.Context, key string) (Token, error) {
	return c.acquire(ctx, key, time.Time{}, nil)
}

// AcquireActivated reserves the next epoch, sends its empty activation to
// the writable owner, then promotes the same claim after its acknowledgement.
// The activation tick is held at the recovery watermark so a successor can
// evaluate a pending slot without the owner refusing a backwards tick.
func (c *S3) AcquireActivated(ctx context.Context, key string, firstTick time.Time,
	activate func(context.Context, Token, time.Time) error) (Token, error) {
	if firstTick.IsZero() || activate == nil {
		return Token{}, errActivationRequired
	}
	return c.acquire(ctx, key, firstTick, activate)
}

func (c *S3) acquire(ctx context.Context, key string, firstTick time.Time,
	activate func(context.Context, Token, time.Time) error) (Token, error) {
	if key == "" {
		return Token{}, errors.New("empty rule group key")
	}
	object := c.groupKey(key)
	var claim s3Group
	err := c.update(ctx, func(ctx context.Context) error {
		r, tag, err := c.readGroup(ctx, object)
		if err != nil {
			return err
		}
		now := c.now()
		claim = r
		if now.Before(r.Expires) {
			if r.Owner != c.owner {
				return ErrHeld
			}
			if !now.Before(r.Expires.Add(-c.skew)) {
				return ErrExpired
			}
			if !r.Promoted || r.Expires.Sub(now) > c.ttl/2+c.skew/2 {
				return nil
			}
		} else {
			if activate == nil {
				return errActivationRequired
			}
			if r.Epoch == math.MaxUint64 {
				return errors.New("rule group ownership epoch exhausted")
			}
			r.Owner, r.Epoch, r.Promoted = c.owner, r.Epoch+1, false
			if r.LastTick.After(r.Activation) {
				r.Activation = r.LastTick
			}
			if r.Pending != nil && r.Pending.Tick.After(r.Activation) {
				r.Activation = r.Pending.Tick
			}
			if r.Activation.IsZero() {
				r.Activation = firstTick
			}
		}
		r.Expires = now.Add(c.ttl)
		claim = r
		return c.replace(ctx, object, tag, &r.version, &r)
	})
	if err != nil {
		return Token{}, err
	}
	token := Token{Key: key, Owner: c.owner, Epoch: claim.Epoch}
	deadline := claim.Expires.Add(-c.skew)
	if !c.now().Before(deadline) {
		return Token{}, ErrExpired
	}
	if claim.Promoted {
		return token, nil
	}
	if activate == nil {
		return Token{}, errActivationRequired
	}
	activation, cancel := context.WithTimeout(ctx, deadline.Sub(c.now()))
	defer cancel()
	if err := activate(activation, token, claim.Activation); err != nil {
		return Token{}, err
	}
	if err := c.changeGroup(activation, token, func(r *s3Group) (bool, error) {
		if !c.now().Before(deadline) || r.Expires.IsZero() {
			return false, ErrExpired
		}
		if r.Promoted {
			return false, nil
		}
		r.Promoted = true
		return true, nil
	}); err != nil {
		return Token{}, err
	}
	if !c.now().Before(deadline) || activation.Err() != nil {
		return Token{}, ErrExpired
	}
	return token, nil
}

func (c *S3) matches(t Token, r s3Group) bool {
	return t.Valid() && c.owner == t.Owner && t.Owner == r.Owner && t.Epoch == r.Epoch
}

func (c *S3) active(t Token, r s3Group) bool {
	return c.matches(t, r) && r.Promoted && c.now().Before(r.Expires.Add(-c.skew))
}

func (c *S3) changeGroup(ctx context.Context, t Token, change func(*s3Group) (bool, error)) error {
	object := c.groupKey(t.Key)
	return c.update(ctx, func(ctx context.Context) error {
		r, tag, err := c.readGroup(ctx, object)
		if err != nil {
			return err
		}
		if !c.matches(t, r) {
			return ErrExpired
		}
		changed, err := change(&r)
		if err != nil || !changed {
			return err
		}
		return c.replace(ctx, object, tag, &r.version, &r)
	})
}

// NotificationDeadline reads the current authority for a queued alert. In
// contrast to writeback, Alertmanager does not validate our generation itself.
func (c *S3) NotificationDeadline(ctx context.Context, t Token) (time.Time, error) {
	if !t.Valid() || t.Owner != c.owner {
		return time.Time{}, ErrExpired
	}
	ctx, cancel := context.WithTimeout(ctx, c.ttl)
	defer cancel()
	r, _, err := c.readGroup(ctx, c.groupKey(t.Key))
	if err != nil {
		return time.Time{}, err
	}
	if !c.active(t, r) || r.RetiredEpoch != 0 {
		return time.Time{}, ErrExpired
	}
	return r.Expires.Add(-c.skew), nil
}

func (c *S3) Renew(ctx context.Context, t Token) error {
	return c.changeGroup(ctx, t, func(r *s3Group) (bool, error) {
		now := c.now()
		if !r.Promoted || !now.Before(r.Expires.Add(-c.skew)) {
			return false, ErrExpired
		}
		if r.Expires.Sub(now) > c.ttl/2+c.skew/2 {
			return false, nil
		}
		r.Expires = now.Add(c.ttl)
		return true, nil
	})
}

// Release follows the local-store drain contract. Keep the epoch and
// watermarks so a successor cannot reopen an acknowledged slot.
func (c *S3) Release(ctx context.Context, t Token) error {
	return c.changeGroup(ctx, t, func(r *s3Group) (bool, error) {
		if r.Expires.IsZero() {
			return false, nil
		}
		r.Expires = time.Time{}
		return true, nil
	})
}
