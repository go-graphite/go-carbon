// Package rulelease coordinates whole rule groups among evaluators on one host.
package rulelease

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

var (
	ErrHeld    = errors.New("rule group is owned by another replica")
	ErrBusy    = errors.New("rule group state is busy")
	ErrExpired = errors.New("rule group ownership expired or changed")
	ErrClaimed = errors.New("rule group operation already claimed")
)

// Token identifies one ownership epoch of a group.
type Token struct {
	Key, Owner string
	Epoch      uint64
}

func (t Token) Valid() bool { return t.Epoch != 0 }

// Store is the authority for assignment and effects. Run and Retire persist
// their claims before calling the function and hold ownership until it returns.
type Store interface {
	Heartbeat(context.Context) (Roster, error)
	Leave(context.Context) error
	Acquire(context.Context, string) (Token, error)
	Renew(context.Context, Token) error
	Release(context.Context, Token) error
	Run(context.Context, Token, time.Time, func(context.Context)) error
	Retire(context.Context, Token, func(context.Context)) error
}

type Local struct {
	dir   string
	owner string
	ttl   time.Duration
	now   func() time.Time
}

// OpenLocal opens the tenant's authority in a private directory on a local
// filesystem supporting flock and atomic rename. Replicas must use one UID.
func OpenLocal(dir, tenant string, ttl time.Duration) (*Local, error) {
	if dir == "" || tenant == "" || ttl <= 0 {
		return nil, errors.New("local rule ownership requires a directory, tenant and positive expiry")
	}
	if err := privateDir(dir); err != nil {
		return nil, err
	}
	dir = filepath.Join(dir, fmt.Sprintf("%x", sha256.Sum256([]byte(tenant))))
	if err := privateDir(dir); err != nil {
		return nil, err
	}
	for _, sub := range []string{"members", "groups"} {
		if err := privateDir(filepath.Join(dir, sub)); err != nil {
			return nil, err
		}
	}
	return &Local{dir: dir, owner: rand.Text(), ttl: ttl, now: time.Now}, nil
}

func privateDir(dir string) error {
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() || info.Mode().Perm() != 0700 {
		return fmt.Errorf("ownership directory %q must have mode 0700", dir)
	}
	return nil
}

type record struct {
	Owner    string    `json:"owner"`
	Epoch    uint64    `json:"epoch"`
	Expires  time.Time `json:"expires"`
	LastTick time.Time `json:"last_tick"`
	Retired  bool      `json:"retired"`
}

func (c *Local) Acquire(ctx context.Context, key string) (Token, error) {
	var token Token
	err := c.withGroup(ctx, key, false, func(file string, r *record) error {
		now := c.now()
		if now.Before(r.Expires) {
			if r.Owner != c.owner {
				return ErrHeld
			}
			token = Token{key, c.owner, r.Epoch}
			return c.renew(file, r, now)
		}
		if r.Epoch == ^uint64(0) {
			return errors.New("rule group ownership epoch exhausted")
		}
		r.Owner = c.owner
		r.Epoch++
		r.Expires = now.Add(c.ttl)
		token = Token{key, c.owner, r.Epoch}
		return saveRecord(file, r)
	})
	if err != nil {
		return Token{}, err
	}
	return token, nil
}

func (c *Local) Renew(ctx context.Context, t Token) error {
	return c.withGroup(ctx, t.Key, false, func(file string, r *record) error {
		now := c.now()
		if !c.matches(t, r) || !now.Before(r.Expires) {
			return ErrExpired
		}
		return c.renew(file, r, now)
	})
}

func (c *Local) renew(file string, r *record, now time.Time) error {
	if r.Expires.Sub(now) > c.ttl/2 {
		return nil
	}
	r.Expires = now.Add(c.ttl)
	return saveRecord(file, r)
}

func (c *Local) Release(ctx context.Context, t Token) error {
	return c.withGroup(ctx, t.Key, true, func(file string, r *record) error {
		if !c.matches(t, r) {
			return ErrExpired
		}
		r.Expires = time.Time{}
		return saveRecord(file, r)
	})
}

func (c *Local) matches(t Token, r *record) bool {
	return t.Valid() && c.owner == t.Owner && t.Owner == r.Owner && t.Epoch == r.Epoch
}

// Run advances the durable watermark before evaluation starts. Failed and
// interrupted evaluations still consume their slot.
func (c *Local) Run(ctx context.Context, t Token, tick time.Time, fn func(context.Context)) error {
	return c.claim(ctx, t, func(r *record) bool {
		if !tick.After(r.LastTick) {
			return false
		}
		r.LastTick = tick
		r.Retired = false
		return true
	}, fn)
}

// Retire reserves the final staleness pass once per deletion, independently of
// the last evaluation timestamp. A later evaluation can begin a new lifecycle.
func (c *Local) Retire(ctx context.Context, t Token, fn func(context.Context)) error {
	return c.claim(ctx, t, func(r *record) bool {
		if r.Retired {
			return false
		}
		r.Retired = true
		return true
	}, fn)
}

func (c *Local) claim(ctx context.Context, t Token, mark func(*record) bool, fn func(context.Context)) error {
	wait, cancel := context.WithTimeout(ctx, c.ttl)
	defer cancel()
	return c.withGroup(wait, t.Key, true, func(file string, r *record) error {
		now := c.now()
		if !c.matches(t, r) || !now.Before(r.Expires) {
			return ErrExpired
		}
		if err := wait.Err(); err != nil {
			return err
		}
		if !mark(r) {
			return ErrClaimed
		}
		if err := saveRecord(file, r); err != nil {
			return err
		}
		remaining := r.Expires.Sub(c.now())
		if remaining <= 0 {
			return ErrExpired
		}
		// Once claimed, finish synchronous effects on graceful drain, within
		// the claim deadline. The lock prevents a peer overtaking this work.
		eval, stop := context.WithTimeout(context.WithoutCancel(ctx), remaining)
		defer stop()
		fn(eval)
		return nil
	})
}

func (c *Local) withGroup(ctx context.Context, key string, wait bool, fn func(string, *record) error) error {
	if key == "" {
		return errors.New("empty rule group key")
	}
	base := filepath.Join(c.dir, "groups", fmt.Sprintf("%x", sha256.Sum256([]byte(key))))
	return withLock(ctx, base+".lock", wait, func() error {
		file := base + ".json"
		var disk struct {
			Owner    string     `json:"owner"`
			Epoch    uint64     `json:"epoch"`
			Expires  *time.Time `json:"expires"`
			LastTick *time.Time `json:"last_tick"`
			Retired  *bool      `json:"retired"`
		}
		err := readRecord(file, &disk)
		switch {
		case errors.Is(err, os.ErrNotExist):
			return fn(file, &record{})
		case err != nil:
			return err
		case disk.Epoch == 0 || !validMember(disk.Owner) ||
			disk.Expires == nil || disk.LastTick == nil || disk.Retired == nil:
			return fmt.Errorf("invalid rule group ownership record %q", file)
		}
		return fn(file, &record{
			Owner: disk.Owner, Epoch: disk.Epoch, Expires: *disk.Expires,
			LastTick: *disk.LastTick, Retired: *disk.Retired,
		})
	})
}
