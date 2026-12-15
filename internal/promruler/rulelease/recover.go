package rulelease

import (
	"context"
	"crypto/rand"
	"time"
)

type effectKey struct{}

// BeforeEffect seals an S3 slot before its first external effect and checks
// the original lease deadline on each send. Local ownership holds its lock for
// the entire evaluation and uses its existing request deadline.
func BeforeEffect(ctx context.Context) error {
	if check, ok := ctx.Value(effectKey{}).(func(context.Context) error); ok {
		return check(ctx)
	}
	return ctx.Err()
}

// Recovery returns a unsealed tick and the last sealed tick of an existing group. The caller may also run the most recent due slot
// for an existing group after a gap. Regular claims never skip a pending tick.
func (c *S3) Recovery(ctx context.Context, t Token) (time.Time, time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, c.ttl)
	defer cancel()
	r, _, err := c.readGroup(ctx, c.groupKey(t.Key))
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	if !c.active(t, r) {
		return time.Time{}, time.Time{}, ErrExpired
	}
	var pending, last time.Time
	if r.Pending != nil && !r.Pending.Retire {
		pending = r.Pending.Tick
	}
	if r.RetiredEpoch == 0 {
		last = r.LastTick
	}
	return pending, last, nil
}

func (c *S3) Run(ctx context.Context, t Token, tick time.Time, fn func(context.Context)) error {
	return c.runSlot(ctx, t, tick, false, func(ctx context.Context, _ time.Time) { fn(ctx) })
}

func (c *S3) Retire(ctx context.Context, t Token, fn func(context.Context)) error {
	return c.RetireAt(ctx, t, c.now(), func(ctx context.Context, _ time.Time) { fn(ctx) })
}

// RetireAt supplies a write stamp tick after the previous admitted tick.
// The caller still evaluates stale markers at the rule deletion timestamp.
func (c *S3) RetireAt(ctx context.Context, t Token, tick time.Time, fn func(context.Context, time.Time)) error {
	return c.runSlot(ctx, t, tick, true, fn)
}

func (c *S3) runSlot(ctx context.Context, t Token, tick time.Time, retire bool, fn func(context.Context, time.Time)) error {
	if _, running := c.running.LoadOrStore(t.Key, struct{}{}); running {
		return ErrBusy
	}
	defer c.running.Delete(t.Key)
	id := rand.Text()
	var deadline, claimTick time.Time
	err := c.changeGroup(ctx, t, func(r *s3Group) (bool, error) {
		if !c.active(t, *r) {
			return false, ErrExpired
		}
		deadline = r.Expires.Add(-c.skew)
		claimTick = tick
		if retire {
			if r.RetiredEpoch != 0 {
				return false, ErrClaimed
			}
			claimTick = maxTime(maxTime(tick, r.Activation), r.LastTick.Add(time.Nanosecond))
		} else if !tick.After(r.LastTick) || tick.Before(r.Activation) {
			return false, ErrClaimed
		}
		if p := r.Pending; p != nil && !retire && !p.Retire && !p.Tick.Equal(tick) {
			return false, ErrClaimed
		}
		r.Pending = &s3Slot{ID: id, Epoch: t.Epoch, Tick: claimTick, Retire: retire}
		return true, nil
	})
	if err != nil {
		return err
	}

	// Like local ownership, drain a claimed evaluation on graceful stop.
	// Keep the original deadline even if a concurrent poll renews the lease.
	eval, cancel := context.WithTimeout(context.WithoutCancel(ctx), deadline.Sub(c.now()))
	defer cancel()
	sealed := false
	var sealErr error
	check := func(effect context.Context) error {
		if sealErr != nil {
			return sealErr
		}
		if err := effect.Err(); err != nil {
			return err
		}
		if !c.now().Before(deadline) {
			return ErrExpired
		}
		if !sealed {
			err := c.changeGroup(effect, t, func(r *s3Group) (bool, error) {
				if !c.active(t, *r) || r.Pending == nil || r.Pending.ID != id {
					return false, ErrExpired
				}
				r.LastTick = claimTick
				r.RetiredEpoch = 0
				if retire {
					r.RetiredEpoch = t.Epoch
				}
				r.Pending = nil
				return true, nil
			})
			if err != nil {
				sealErr = err
				return err
			}
			sealed = true
		}
		if !c.now().Before(deadline) {
			return ErrExpired
		}
		return effect.Err()
	}
	if !c.now().Before(deadline) {
		return ErrExpired
	}
	fn(context.WithValue(eval, effectKey{}, check), claimTick)
	if sealed {
		return nil
	}
	return check(eval)
}

func maxTime(a, b time.Time) time.Time {
	if b.After(a) {
		return b
	}
	return a
}
