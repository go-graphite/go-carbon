package rulelease

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/credentials"

	"github.com/go-graphite/go-carbon/internal/s3store"
)

type object struct {
	body []byte
	tag  string
}

// Exercise the vendored SDK, including its conditional headers and HTTP error
// decoding, through an in-process transport with a linearizable object map.
type ownershipEmulator struct {
	mu        sync.Mutex
	objects   map[string]object
	isolated  map[string]bool
	faults    []int
	lookups   int
	loseReply bool
	loseWrite bool
	waitPut   bool
}

func (s *ownershipEmulator) Do(r *http.Request) (*http.Response, error) {
	resp := func(status int, etag string, body []byte) *http.Response {
		h := make(http.Header)
		h.Set("ETag", etag)
		return &http.Response{StatusCode: status, Request: r, Header: h,
			ContentLength: int64(len(body)), Body: io.NopCloser(bytes.NewReader(body))}
	}
	fail := func(status int, code string) *http.Response {
		return resp(status, "", []byte("<Error><Code>"+code+"</Code></Error>"))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if escaped := strings.TrimPrefix(r.URL.Path, "/rules/"); !strings.HasPrefix(escaped, "Prefix/_ruler_leases/v1/") {
		return nil, fmt.Errorf("unexpected key %s", r.URL.Path)
	}
	if s.isolated[r.URL.Host] {
		return nil, context.DeadlineExceeded
	}
	current, exists := s.objects[r.URL.Path]
	switch r.Method {
	case http.MethodGet:
		s.lookups++
		if !exists {
			return fail(404, "NoSuchKey"), nil
		}
		return resp(200, current.tag, current.body), nil
	case http.MethodPut:
		defer r.Body.Close()
		body, err := io.ReadAll(r.Body)
		if err != nil {
			return nil, err
		}
		var mutation version
		match, create := r.Header.Get("If-Match"), r.Header.Get("If-None-Match")
		if json.Unmarshal(body, &mutation) != nil || mutation.Previous != match ||
			!validMember(mutation.Revision) || (match == "") == (create == "") || (create != "" && create != "*") {
			return nil, fmt.Errorf("invalid conditional write %q %q %s", match, create, body)
		}
		if len(s.faults) > 0 {
			status := s.faults[0]
			s.faults = s.faults[1:]
			if status == 409 {
				return fail(status, "ConditionalRequestConflict"), nil
			}
			return fail(status, "PreconditionFailed"), nil
		}
		if (match != "" && (!exists || current.tag != match)) || (create == "*" && exists) {
			return fail(412, "PreconditionFailed"), nil
		}
		if s.loseWrite {
			s.loseWrite = false
			return nil, context.DeadlineExceeded
		}
		tag := fmt.Sprintf(`"%x"`, sha256.Sum256(body))
		s.objects[r.URL.Path] = object{body: body, tag: tag}
		if s.waitPut {
			s.waitPut = false
			<-r.Context().Done()
			return nil, r.Context().Err()
		}
		if s.loseReply {
			s.loseReply = false
			return nil, io.ErrUnexpectedEOF
		}
		return resp(200, tag, nil), nil
	default:
		return nil, fmt.Errorf("unexpected method %s", r.Method)
	}
}

func testS3(t *testing.T, emu *ownershipEmulator, name, tenant string, ttl, skew time.Duration, now func() time.Time) *S3 {
	t.Helper()
	client, err := s3store.NewClient(s3store.Config{
		Region: "us-east-1", Endpoint: "https://" + name + ".example.invalid", PathStyle: true,
		Credentials: credentials.NewStaticCredentialsProvider("access", "secret", ""),
		HTTPClient:  emu,
	})
	check(t, err)
	lease, err := OpenS3(client, "rules", "Prefix", tenant, ttl, skew)
	check(t, err)
	lease.now = now
	return lease
}

func newEmulator() *ownershipEmulator {
	return &ownershipEmulator{objects: make(map[string]object), isolated: make(map[string]bool)}
}

func acknowledged(context.Context, Token, time.Time) error { return nil }

func TestS3ConflictsAndUncertainWrites(t *testing.T) {
	emu := newEmulator()
	now := time.Unix(1000, 0)
	c := testS3(t, emu, "one", "tenant", time.Second, 0, func() time.Time { return now })
	ctx := t.Context()
	emu.faults = []int{409, 412}
	emu.loseReply = true
	token, err := c.AcquireActivated(ctx, "group", now, acknowledged)
	check(t, err)
	if token.Epoch != 1 || len(emu.faults) != 0 || emu.lookups < 5 {
		t.Fatalf("acquired %v after %d lookups, faults=%v", token, emu.lookups, emu.faults)
	}

	effects := 0
	run := func(ctx context.Context) {
		check(t, BeforeEffect(ctx))
		effects++
	}
	emu.loseWrite = true
	expectError(t, c.Run(ctx, token, now, run), context.DeadlineExceeded)
	if effects != 0 {
		t.Fatal("an unconfirmed claim evaluated")
	}
	// The attempted PUT actually times out after storing the body. The
	// reserved readback budget lets the exact revision authorize the run.
	short, stop := context.WithTimeout(ctx, 200*time.Millisecond)
	defer stop()
	emu.waitPut = true
	check(t, c.Run(short, token, now, run))
	now = now.Add(time.Millisecond)

	// A loss while sealing before the first effect leaves the slot pending.
	// An evaluator's later sends must see the same failure for this claim.
	err = c.Run(ctx, token, now, func(eval context.Context) {
		emu.loseWrite = true
		expectError(t, BeforeEffect(eval), context.DeadlineExceeded)
		expectError(t, BeforeEffect(eval), context.DeadlineExceeded)
	})
	expectError(t, err, context.DeadlineExceeded)
	pending, last, err := c.Recovery(ctx, token)
	check(t, err)
	if !pending.Equal(now) || pending.Sub(last) != time.Millisecond {
		t.Fatalf("pending=%v, last=%v", pending, last)
	}
	check(t, c.Run(ctx, token, now, run))
	expectError(t, c.Run(ctx, token, now, run), ErrClaimed)
	if effects != 2 {
		t.Fatalf("accepted %d effects, want 2", effects)
	}
}

func TestS3ActivationSkewAndPendingRecovery(t *testing.T) {
	emu := newEmulator()
	now := time.Unix(2000, 0)
	const ttl, bound = 30 * time.Second, 2 * time.Second
	a := testS3(t, emu, "first", "tenant", ttl, bound, func() time.Time { return now })
	b := testS3(t, emu, "second", "tenant", ttl, bound, func() time.Time { return now.Add(bound) })
	ctx := t.Context()
	_, err := a.AcquireActivated(ctx, "group", now, func(eval context.Context, candidate Token, tick time.Time) error {
		expectError(t, a.Run(eval, candidate, tick, func(context.Context) { t.Error("candidate ran before ACK") }), ErrExpired)
		return context.DeadlineExceeded
	})
	expectError(t, err, context.DeadlineExceeded)
	first, err := a.AcquireActivated(ctx, "group", now, acknowledged)
	check(t, err)
	if first.Epoch != 1 {
		t.Fatal(first)
	}

	// Simulate a process stalling immediately after it reserves a tick.
	tick := now.Add(time.Second)
	now = now.Add(time.Second)
	expectError(t, a.Run(ctx, first, tick, func(eval context.Context) {
		now = now.Add(ttl - bound - time.Second - time.Nanosecond)
		_, err := b.AcquireActivated(ctx, "group", now, acknowledged)
		expectError(t, err, ErrHeld)
		now = now.Add(time.Nanosecond)
		second, err := b.AcquireActivated(ctx, "group", now, func(_ context.Context, candidate Token, activation time.Time) error {
			if !activation.Equal(tick) || candidate.Epoch != first.Epoch+1 {
				t.Fatalf("activation = %v, %v, expected tick %v", candidate, activation, tick)
			}
			expectError(t, BeforeEffect(eval), ErrExpired)
			return nil
		})
		check(t, err)
		expectError(t, BeforeEffect(eval), ErrExpired)
		pending, _, err := b.Recovery(ctx, second)
		check(t, err)
		if !pending.Equal(tick) {
			t.Fatalf("pending = %v, want %v", pending, tick)
		}
		check(t, b.Run(ctx, second, tick, func(eval context.Context) { check(t, BeforeEffect(eval)) }))
		expectError(t, b.Run(ctx, second, tick, func(context.Context) { t.Error("sealed tick replayed") }), ErrClaimed)
	}), ErrExpired)
}

func TestS3RosterRestartPartitionAndRetirement(t *testing.T) {
	emu := newEmulator()
	now := time.Unix(3000, 0)
	newReplica := func(name, tenant string) *S3 {
		return testS3(t, emu, name, tenant, time.Second, 0, func() time.Time { return now })
	}
	a, b := newReplica("first", "tenant"), newReplica("second", "tenant")
	ctx := t.Context()
	_, err := a.Heartbeat(ctx)
	check(t, err)
	roster, err := b.Heartbeat(ctx)
	check(t, err)
	if len(roster.Members) != 2 || !slices.Contains(roster.Members, a.owner) {
		t.Fatal(roster)
	}
	isolated, err := newReplica("other", "other-tenant").Heartbeat(ctx)
	check(t, err)
	if len(isolated.Members) != 1 || isolated.Members[0] != isolated.Self {
		t.Fatal(isolated)
	}

	tick := now
	token, err := a.AcquireActivated(ctx, "group", tick, acknowledged)
	check(t, err)
	check(t, a.Run(ctx, token, tick, func(context.Context) {}))
	emu.isolated["first.example.invalid"] = true
	_, err = a.Heartbeat(ctx)
	expectError(t, err, context.DeadlineExceeded)
	expectError(t, a.Run(ctx, token, tick.Add(time.Second), func(context.Context) { t.Error("partitioned replica ran") }), context.DeadlineExceeded)
	_, err = b.AcquireActivated(ctx, "group", tick, acknowledged)
	expectError(t, err, ErrHeld)

	// A restarted process uses a different identity and no local lease state.
	now = now.Add(time.Second)
	b = newReplica("restarted", "tenant")
	roster, err = b.Heartbeat(ctx)
	check(t, err)
	if len(roster.Members) != 1 || !roster.Prefers("group") {
		t.Fatal(roster)
	}
	successor, err := b.AcquireActivated(ctx, "group", now, acknowledged)
	check(t, err)
	if successor.Epoch != token.Epoch+1 {
		t.Fatal(successor)
	}

	deleteEffects := 0
	retire := func(eval context.Context, _ time.Time) {
		check(t, BeforeEffect(eval))
		deleteEffects++
	}
	deleteTick := now
	check(t, b.RetireAt(ctx, successor, deleteTick, retire))
	emu.isolated["first.example.invalid"] = false
	roster, err = a.Heartbeat(ctx)
	check(t, err)
	if len(roster.Members) != 2 {
		t.Fatal(roster)
	}
	expectError(t, a.RetireAt(ctx, token, deleteTick, retire), ErrExpired)
	check(t, b.Release(ctx, successor))
	newOwner, err := a.AcquireActivated(ctx, "group", now, acknowledged)
	check(t, err)
	expectError(t, a.RetireAt(ctx, newOwner, deleteTick, retire), ErrClaimed)
	now = now.Add(time.Millisecond)
	check(t, a.Run(ctx, newOwner, now, func(eval context.Context) { check(t, BeforeEffect(eval)) }))
	now = now.Add(time.Millisecond)
	check(t, a.RetireAt(ctx, newOwner, now, retire))
	if deleteEffects != 2 {
		t.Fatalf("got %d retirement effects over two lifecycles", deleteEffects)
	}
}

func TestS3NineReplicasAcceptOneWritePerTick(t *testing.T) {
	const count = 9
	rng := mathrand.New(mathrand.NewPCG(12, 3263))
	emu := newEmulator()
	now := time.Now().Truncate(time.Millisecond)
	peers := make([]*S3, count)
	for i := range peers {
		peers[i] = testS3(t, emu, fmt.Sprintf("replica%d", i), "tenant", time.Second, 0, func() time.Time { return now })
	}
	ctx := t.Context()
	admission := newTestAdmission(t)
	for tickIndex := range 12 {
		now = now.Add(2 * time.Second)
		tick := now
		order := rng.Perm(count)
		for i := range peers {
			emu.isolated[fmt.Sprintf("replica%d.example.invalid", i)] = false
		}
		for _, i := range order[:2] {
			emu.isolated[fmt.Sprintf("replica%d.example.invalid", i)] = true
		}
		restart := order[2]
		peers[restart] = testS3(t, emu, fmt.Sprintf("replica%d", restart), "tenant", time.Second, 0, func() time.Time { return now })
		for _, i := range order[2:] {
			_, err := peers[i].Heartbeat(ctx)
			check(t, err)
		}
		for group := range 3 {
			key := fmt.Sprintf("group_%d", group)
			replicas := append([]int(nil), order[2:]...)
			rng.Shuffle(len(replicas), func(i, j int) { replicas[i], replicas[j] = replicas[j], replicas[i] })
			holder := peers[replicas[0]]
			token, err := holder.AcquireActivated(ctx, key, tick, admission.activate)
			check(t, err)
			for _, i := range replicas[1:] {
				_, err := peers[i].AcquireActivated(ctx, key, tick, admission.activate)
				expectError(t, err, ErrHeld)
			}
			if group == tickIndex%3 {
				former := token
				expectError(t, holder.Run(ctx, token, tick, func(context.Context) {
					now = now.Add(time.Second)
				}), ErrExpired)
				holder = peers[replicas[1]]
				token, err = holder.AcquireActivated(ctx, key, tick, admission.activate)
				check(t, err)
				status, body := admission.send(former, tick, 1)
				if status != 409 || body != "ruler generation is stale\n" {
					t.Fatalf("former epoch: %d %q", status, body)
				}
			}
			accepted := 0
			write := func(eval context.Context) {
				check(t, BeforeEffect(eval))
				status, body := admission.send(token, tick, 1)
				if status != 200 || body != "" {
					t.Fatalf("write: %d %q", status, body)
				}
				accepted++
			}
			check(t, holder.Run(ctx, token, tick, write))
			expectError(t, holder.Run(ctx, token, tick, write), ErrClaimed)
			if accepted != 1 {
				t.Fatalf("accepted %d writes for group %s tick %v", accepted, key, tick)
			}
		}
	}
}

func TestS3NotificationDeadline(t *testing.T) {
	emu := newEmulator()
	now := time.Unix(1000, 0)
	const ttl, skew = time.Minute, time.Second
	old := testS3(t, emu, "old", "tenant", ttl, skew, func() time.Time { return now })
	next := testS3(t, emu, "next", "tenant", ttl, skew, func() time.Time { return now })
	ctx := t.Context()
	token, err := old.AcquireActivated(ctx, "group", now, acknowledged)
	check(t, err)
	expires, err := old.NotificationDeadline(ctx, token)
	check(t, err)
	if want := now.Add(ttl - skew); !expires.Equal(want) {
		t.Fatalf("notification deadline %v, want %v", expires, want)
	}

	emu.isolated["old.example.invalid"] = true
	_, err = old.NotificationDeadline(ctx, token)
	expectError(t, err, context.DeadlineExceeded)
	delete(emu.isolated, "old.example.invalid")
	now = expires
	_, err = old.NotificationDeadline(ctx, token)
	expectError(t, err, ErrExpired)

	now = now.Add(skew)
	successor, err := next.AcquireActivated(ctx, "group", now, func(ctx context.Context, token Token, _ time.Time) error {
		_, err := next.NotificationDeadline(ctx, token)
		expectError(t, err, ErrExpired)
		return nil
	})
	check(t, err)
	_, err = old.NotificationDeadline(ctx, token) // The partition healed after takeover.
	expectError(t, err, ErrExpired)
	_, err = next.NotificationDeadline(ctx, successor)
	check(t, err)
	check(t, next.RetireAt(ctx, successor, now, func(ctx context.Context, _ time.Time) {
		check(t, BeforeEffect(ctx))
	}))
	_, err = next.NotificationDeadline(ctx, successor)
	expectError(t, err, ErrExpired)
}

func TestS3RuntimeRosterUsesLiveTenantMembers(t *testing.T) {
	emu := newEmulator()
	now := time.Unix(4000, 0)
	replica := func(name, tenant string) *S3 {
		return testS3(t, emu, name, tenant, time.Second, 0, func() time.Time { return now })
	}
	a, b := replica("a", "tenant"), replica("b", "tenant")
	isolated := replica("other", "other-tenant")
	ctx := t.Context()
	_, err := a.HeartbeatRuntime(ctx, "http://127.0.0.1:8001")
	check(t, err)
	_, err = b.HeartbeatRuntime(ctx, "http://127.0.0.1:8002")
	check(t, err)
	_, err = isolated.HeartbeatRuntime(ctx, "http://127.0.0.1:8003")
	check(t, err)

	got, err := a.RuntimeRoster(ctx)
	check(t, err)
	if len(got.Members) != 2 || got.Self != a.owner || got.RuntimeURLs[a.owner] != "http://127.0.0.1:8001" ||
		got.RuntimeURLs[b.owner] != "http://127.0.0.1:8002" {
		t.Fatal(got)
	}
	now = now.Add(500 * time.Millisecond)
	_, err = a.RuntimeRoster(ctx)
	check(t, err)
	_, err = b.HeartbeatRuntime(ctx, "http://127.0.0.1:8004")
	check(t, err)
	now = now.Add(500 * time.Millisecond)
	got, err = b.RuntimeRoster(ctx)
	check(t, err)
	if !slices.Equal(got.Members, []string{b.owner}) || len(got.RuntimeURLs) != 1 ||
		got.RuntimeURLs[b.owner] != "http://127.0.0.1:8004" {
		t.Fatalf("read must not extend the expired peer: %+v", got)
	}
	check(t, b.Leave(ctx))
	got, err = a.RuntimeRoster(ctx)
	check(t, err)
	if len(got.Members) != 0 || len(got.RuntimeURLs) != 0 {
		t.Fatalf("routes survived expiry and leave: %+v", got)
	}
}
