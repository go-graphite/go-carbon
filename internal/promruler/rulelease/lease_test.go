package rulelease

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func testPeers(t *testing.T) (*Local, *Local, *time.Time) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "owners")
	a, err := OpenLocal(root, "first", time.Second)
	check(t, err)
	b, err := OpenLocal(root, "first", time.Second)
	check(t, err)
	now := time.Unix(100, 0)
	a.now = func() time.Time { return now }
	b.now = a.now
	return a, b, &now
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func expectError(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}

func TestRosterPlacement(t *testing.T) {
	a, b, clock := testPeers(t)
	ctx := t.Context()
	one, err := a.Heartbeat(ctx)
	check(t, err)
	two, err := b.Heartbeat(ctx)
	check(t, err)
	together, err := a.Heartbeat(ctx)
	check(t, err)
	slices.Reverse(two.Members)
	first := 0
	for i := range 128 {
		key := fmt.Sprint(i)
		if !one.Prefers(key) || together.Prefers(key) == two.Prefers(key) {
			t.Fatalf("inconsistent owner for %q", key)
		}
		if together.Prefers(key) {
			first++
		}
	}
	if first == 0 || first == 128 {
		t.Fatalf("join did not split the groups: %d", first)
	}
	check(t, b.Leave(ctx))
	left, err := a.Heartbeat(ctx)
	check(t, err)
	if len(left.Members) != 1 || !left.Prefers("group") {
		t.Fatalf("left roster: %+v", left)
	}
	_, err = b.Heartbeat(ctx)
	check(t, err)
	*clock = clock.Add(time.Second)
	expired, err := a.Heartbeat(ctx)
	check(t, err)
	if len(expired.Members) != 1 || !expired.Prefers("group") {
		t.Fatalf("expired roster: %+v", expired)
	}
}

func TestTenantRostersAreIndependent(t *testing.T) {
	a, b, _ := testPeers(t)
	c, err := OpenLocal(filepath.Dir(a.dir), "second", time.Second)
	check(t, err)
	ctx := t.Context()
	_, err = a.Heartbeat(ctx)
	check(t, err)
	first, err := b.Heartbeat(ctx)
	check(t, err)
	second, err := c.Heartbeat(ctx)
	check(t, err)
	if len(first.Members) != 2 || len(second.Members) != 1 || !second.Prefers("group") {
		t.Fatalf("tenants share a roster: %+v %+v", first, second)
	}
}

func TestHandoffPreservesClaim(t *testing.T) {
	for _, graceful := range []bool{true, false} {
		t.Run(fmt.Sprint("graceful=", graceful), func(t *testing.T) {
			a, b, clock := testPeers(t)
			ctx := t.Context()
			key, tick := "group", *clock
			old, err := a.Acquire(ctx, key)
			check(t, err)
			check(t, a.Run(ctx, old, tick, func(context.Context) {
				// Evaluation returned before completing its effect.
			}))
			_, err = b.Acquire(ctx, key)
			expectError(t, err, ErrHeld)
			if graceful {
				check(t, a.Release(ctx, old))
			} else {
				*clock = clock.Add(time.Second)
				expectError(t, a.Renew(ctx, old), ErrExpired)
			}
			next, err := b.Acquire(ctx, key)
			check(t, err)
			if next.Epoch != old.Epoch+1 {
				t.Fatalf("handoff epoch = %d, previous = %d", next.Epoch, old.Epoch)
			}
			effects := 0
			effect := func(context.Context) { effects++ }
			expectError(t, a.Run(ctx, old, tick.Add(time.Second), effect), ErrExpired)
			expectError(t, b.Run(ctx, next, tick, effect), ErrClaimed)
			check(t, b.Run(ctx, next, tick.Add(time.Second), effect))
			check(t, b.Retire(ctx, next, effect))
			expectError(t, b.Retire(ctx, next, effect), ErrClaimed)
			if effects != 2 {
				t.Fatalf("effects = %d", effects)
			}
		})
	}
}

func TestConcurrentClaimsDrain(t *testing.T) {
	a, b, clock := testPeers(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	old, err := a.Acquire(ctx, "group")
	check(t, err)
	tick := *clock
	started, finish, result := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	defer close(finish)
	go func() {
		result <- a.Run(ctx, old, tick, func(owned context.Context) {
			close(started)
			select {
			case <-finish:
			case <-ctx.Done():
				if owned.Err() != nil {
					t.Error("claimed tick canceled during graceful drain")
				}
			}
		})
	}()
	select {
	case <-started:
	case err := <-result:
		t.Fatalf("claim never reached callback: %v", err)
	}
	_, err = b.Acquire(t.Context(), old.Key)
	expectError(t, err, ErrBusy)
	cancel()
	check(t, <-result)
	check(t, a.Release(t.Context(), old))
	next, err := b.Acquire(t.Context(), old.Key)
	check(t, err)
	expectError(t, b.Run(t.Context(), next, tick, func(context.Context) {
		t.Error("duplicate callback")
	}), ErrClaimed)
}

func TestClaimFilesFailClosed(t *testing.T) {
	a, b, clock := testPeers(t)
	ctx := t.Context()
	key, tick := "group", *clock
	old, err := a.Acquire(ctx, key)
	check(t, err)
	check(t, a.Run(ctx, old, tick, func(context.Context) {}))
	file := filepath.Join(a.dir, "groups", fmt.Sprintf("%x.json", sha256.Sum256([]byte(key))))
	check(t, os.WriteFile(file+".new", []byte(`{"epoch":`), 0600))
	expectError(t, a.Run(ctx, old, tick, func(context.Context) {
		t.Error("partial write erased the watermark")
	}), ErrClaimed)
	for _, bad := range []string{`{"epoch":`, `{}`, `{"owner":"A","epoch":1}`, strings.Repeat("x", maxRecordBytes+1)} {
		check(t, os.WriteFile(file, []byte(bad), 0600))
		if _, err := b.Acquire(ctx, key); err == nil || errors.Is(err, ErrHeld) {
			t.Fatalf("corrupt claim silently accepted: %v", err)
		}
	}
	for _, path := range []string{file, file + ".new", strings.TrimSuffix(file, ".json") + ".lock"} {
		info, err := os.Stat(path)
		check(t, err)
		if info.Mode().Perm() != 0600 {
			t.Errorf("%s has mode %o", path, info.Mode().Perm())
		}
	}
}
