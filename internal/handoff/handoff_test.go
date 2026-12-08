//go:build unix

package handoff

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestMain(m *testing.M) {
	if len(os.Args) == 2 && os.Args[1] == "-handoff-protocol" {
		switch os.Getenv("GO_CARBON_HANDOFF_TEST_PROTOCOL") {
		case "supported":
			fmt.Println(Protocol)
			os.Exit(0)
		case "unsupported":
			fmt.Fprintln(os.Stderr, "flag provided but not defined")
			os.Exit(2)
		}
	}
	if len(os.Args) == 2 && os.Args[1] == "-store-input-handoff-protocol" {
		switch filepath.Base(os.Args[0]) {
		case "store":
			fmt.Println(StoreInputProtocol)
			os.Exit(0)
		case "input":
			fmt.Println(InputProtocol)
			os.Exit(0)
		case "unsupported":
			fmt.Fprintln(os.Stderr, "flag provided but not defined")
			os.Exit(2)
		case "stalled":
			time.Sleep(5 * time.Second)
			os.Exit(2)
		}
	}
	// Protocol probes use short deadlines. The race runtime's exit delay in
	// child processes would otherwise be included in the probe time.
	raceOptions := strings.TrimSpace(os.Getenv("GORACE") + " atexit_sleep_ms=0")
	if err := os.Setenv("GORACE", raceOptions); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	os.Exit(m.Run())
}

func TestHandoffKeepsSocketAccepting(t *testing.T) {
	path := socketPath(t)
	old, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	addr := old.Addr().(*net.TCPAddr)
	serve := func(ln net.Listener, body string, state func(net.Conn, http.ConnState)) (*http.Server, <-chan struct{}) {
		srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, body) }), ConnState: state}
		done := make(chan struct{})
		go func() { defer close(done); _ = srv.Serve(ln) }()
		t.Cleanup(func() { _ = srv.Close() })
		return srv, done
	}
	// Drain connections accepted before the old listener closed. ConnState
	// wakes the waiter after every transition, including the final close.
	idle := sync.NewCond(new(sync.Mutex))
	conns := make(map[net.Conn]http.ConnState)
	oldSrv, oldDone := serve(old, "old", func(c net.Conn, s http.ConnState) {
		idle.L.Lock()
		defer idle.L.Unlock()
		if s == http.StateClosed || s == http.StateHijacked {
			delete(conns, c)
		} else {
			conns[c] = s
		}
		idle.Broadcast()
	})
	offer, err := NewOffer(path)
	if err != nil {
		t.Fatal(err)
	}
	defer offer.Close()
	var stopped atomic.Bool
	result := make(chan bool, 1)
	go func() {
		taken, err := offer.Serve(5*time.Second, old, func() {
			oldSrv.SetKeepAlivesEnabled(false)
			_ = old.Close()
			stopped.Store(true)
		}, nil, 0)
		if err != nil {
			t.Error(err)
		}
		result <- taken
	}()

	// Keep making requests across all three phases, and wait for completed
	// requests instead of assuming the client ran during a fixed sleep.
	type response struct {
		phase int32
		body  string
	}
	responses := make(chan response, 1)
	var phase atomic.Int32
	var failures, served atomic.Int32
	done, clientDone := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(clientDone)
		transport := &http.Transport{DisableKeepAlives: true}
		defer transport.CloseIdleConnections()
		client := &http.Client{Transport: transport, Timeout: 2 * time.Second}
		for {
			select {
			case <-done:
				return
			default:
			}
			current := phase.Load()
			resp, err := client.Get("http://" + addr.String())
			if err != nil {
				failures.Add(1)
				continue
			}
			body, err := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if err != nil {
				failures.Add(1)
				continue
			}
			served.Add(1)
			select {
			case responses <- response{current, string(body)}:
			default:
			}
		}
	}()
	var stopClient sync.Once
	stop := func() { stopClient.Do(func() { close(done); <-clientDone }) }
	defer stop()
	waitResponse := func(wantPhase int32, wantBody string) {
		t.Helper()
		timer := time.NewTimer(5 * time.Second)
		defer timer.Stop()
		for {
			select {
			case got := <-responses:
				if got.phase == wantPhase && got.body == wantBody {
					return
				}
			case <-timer.C:
				t.Fatalf("no %s response during handoff phase %d", wantBody, wantPhase)
			}
		}
	}
	waitResponse(0, "old")
	claim := Register(path)
	if claim == nil {
		t.Fatal("register")
	}
	defer claim.Close()
	phase.Store(1)
	waitResponse(1, "old") // a registered successor can delay requesting
	ln, commit, err := claim.Take(&net.TCPAddr{Port: addr.Port, IP: addr.IP})
	if err != nil || ln == nil {
		t.Fatal("take", err)
	}
	_, _ = serve(ln, "new", nil)
	if err = commit(); err != nil || !stopped.Load() {
		t.Fatal("commit", err)
	}
	if !<-result {
		t.Fatal("offer not taken")
	}
	<-oldDone // no more connections can enter conns
	idle.L.Lock()
	for {
		busy := false
		for _, s := range conns {
			busy = busy || s != http.StateIdle
		}
		if !busy {
			break
		}
		idle.Wait()
	}
	idle.L.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err = oldSrv.Shutdown(ctx); err != nil && !errors.Is(err, net.ErrClosed) {
		t.Fatal(err)
	}
	phase.Store(2)
	waitResponse(2, "new")
	stop()
	if failures.Load() != 0 || served.Load() == 0 {
		t.Fatal("requests failed during handoff", failures.Load(), served.Load())
	}
	resp, err := http.Get("http://" + addr.String())
	if err != nil {
		t.Fatal(err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if string(body) != "new" {
		t.Fatal("old instance still serving", string(body))
	}
}

func TestUnclaimedAndAbandonedOffers(t *testing.T) {
	path := socketPath(t)
	if Register(path) != nil {
		t.Fatal("registered without offer")
	}
	old, _ := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	defer old.Close()
	addr := old.Addr().(*net.TCPAddr)
	result := make(chan bool, 1)
	offer := func() {
		o, err := NewOffer(path)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			taken, _ := o.Serve(5*time.Second, old, func() { t.Error("stopped without commit") }, nil, 0)
			result <- taken
		}()
	}

	// A successor without handoff support never registers.
	saved := RegisterTimeout
	RegisterTimeout = 100 * time.Millisecond
	offer()
	if <-result {
		t.Fatal("unregistered offer reported taken")
	}
	RegisterTimeout = saved

	// A successor that dies before requesting leaves the old instance in charge.
	offer()
	Register(path).Close()
	if <-result {
		t.Fatal("abandoned offer reported taken")
	}

	// A mismatched address is refused rather than served under the wrong name.
	offer()
	if ln, _, err := Register(path).Take(&net.TCPAddr{Port: addr.Port + 1}); ln != nil || err == nil {
		t.Fatal("mismatched listener accepted")
	}
	if <-result {
		t.Fatal("mismatched offer reported taken")
	}
}

// socketPath stays below the 104-byte unix socket limit on macOS.
func socketPath(t *testing.T) string {
	base := os.TempDir()
	if len(filepath.Join(base, "ho4294967295", "h.sock")) >= 104 {
		base = "/tmp"
	}
	dir, err := os.MkdirTemp(base, "ho")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	return filepath.Join(dir, "h.sock")
}

func TestSuccessorSupported(t *testing.T) {
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("GO_CARBON_HANDOFF_TEST_PROTOCOL", "supported")
	if !SuccessorSupported(binary) {
		t.Fatal("capable successor rejected")
	}
	t.Setenv("GO_CARBON_HANDOFF_TEST_PROTOCOL", "unsupported")
	if SuccessorSupported(binary) {
		t.Fatal("old successor accepted")
	}
	if SuccessorSupported(filepath.Join(t.TempDir(), "missing")) {
		t.Fatal("missing successor accepted")
	}
}

type inputFunc func() (*Input, error)

func (f inputFunc) Detach() (*Input, error) { return f() }

// TestInputHandoff hands over more connections than fit in one message, each
// with its own unparsed bytes, after the read listener.
func TestInputHandoff(t *testing.T) {
	path := socketPath(t)
	reads, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer reads.Close()
	input, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()

	const conns = 450
	var writers []*os.File
	detach := func() (*Input, error) {
		listener, err := input.File()
		if err != nil {
			return nil, err
		}
		in := &Input{Receivers: []InputReceiver{{Name: "tcp", Listener: listener}}}
		for i := range conns {
			r, w, err := os.Pipe()
			if err != nil {
				return nil, err
			}
			writers = append(writers, w)
			in.Receivers[0].Conns = append(in.Receivers[0].Conns, InputConn{File: r, Leftover: []byte(fmt.Sprintf("left %d", i))})
		}
		return in, nil
	}
	offer, err := NewOffer(path)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		taken, err := offer.Serve(5*time.Second, reads, func() {}, inputFunc(detach), 5*time.Second)
		if !taken {
			err = errors.Join(err, errors.New("reads not taken"))
		}
		result <- err
	}()

	claim := Register(path)
	if claim == nil {
		t.Fatal("register")
	}
	ln, commit, err := claim.Take(reads.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if err = commit(); err != nil || !claim.InputOffered() {
		t.Fatal("commit", err, claim.InputOffered())
	}
	in, err := claim.TakeInput()
	if err != nil || in == nil {
		t.Fatal("take input", err, <-result)
	}
	defer in.Close()
	if err = <-result; err != nil {
		t.Fatal(err)
	}
	if len(in.Receivers) != 1 || in.Receivers[0].Name != "tcp" || len(in.Receivers[0].Conns) != conns {
		t.Fatalf("received %+v", in.Receivers)
	}
	got, err := net.FileListener(in.Receivers[0].Listener)
	if err != nil || got.Addr().String() != input.Addr().String() {
		t.Fatal("listener", err)
	}
	got.Close()
	for i, c := range in.Receivers[0].Conns {
		if string(c.Leftover) != fmt.Sprintf("left %d", i) {
			t.Fatalf("conn %d leftover %q", i, c.Leftover)
		}
		// Each file is the matching socket, not just any descriptor.
		if _, err = fmt.Fprintf(writers[i], "%d", i); err != nil {
			t.Fatal(err)
		}
		buf := make([]byte, 8)
		n, err := c.File.Read(buf)
		if err != nil || string(buf[:n]) != fmt.Sprint(i) {
			t.Fatalf("conn %d read %q %v", i, buf[:n], err)
		}
	}
	for _, w := range writers {
		w.Close()
	}
}

// TestInputAlreadyStopped answers a late request without files.
func TestInputAlreadyStopped(t *testing.T) {
	path := socketPath(t)
	reads, _ := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	defer reads.Close()
	offer, err := NewOffer(path)
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, err := offer.Serve(5*time.Second, reads, func() {}, inputFunc(func() (*Input, error) { return nil, nil }), 5*time.Second)
		result <- err
	}()
	claim := Register(path)
	ln, commit, err := claim.Take(reads.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if err = commit(); err != nil {
		t.Fatal(err)
	}
	if in, err := claim.TakeInput(); in != nil || err != nil {
		t.Fatal("took stopped input", in, err)
	}
	if err = <-result; err != nil {
		t.Fatal(err)
	}
}

// A successor can die after it accepts reads but before it requests input.
// The offer must return promptly without detaching the still-owned input.
func TestInputRequestAbandoned(t *testing.T) {
	path := socketPath(t)
	reads, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer reads.Close()
	offer, err := NewOffer(path)
	if err != nil {
		t.Fatal(err)
	}
	var detached atomic.Bool
	done := make(chan error, 1)
	go func() {
		_, err := offer.Serve(time.Second, reads, func() {}, inputFunc(func() (*Input, error) {
			detached.Store(true)
			return nil, nil
		}), time.Second)
		done <- err
	}()
	claim := Register(path)
	if claim == nil {
		t.Fatal("register")
	}
	ln, commit, err := claim.Take(reads.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	if err = commit(); err != nil {
		t.Fatal(err)
	}
	_ = claim.Close()
	select {
	case err = <-done:
		if err == nil || detached.Load() {
			t.Fatalf("abandoned input request: error=%v detached=%v", err, detached.Load())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("offer hung after successor disconnected")
	}
}

// TestStoreInputHandoff hands input over without a read listener: the
// successor's listener request is answered with "input only", it binds reads
// itself and takes input afterwards.
func TestStoreInputHandoff(t *testing.T) {
	// The registered successor is this test binary, which knows no
	// handoff flags: stand in a capable binary for it.
	peerIs(t, protocolPeer(t, "store"))
	path := socketPath(t)
	input, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer input.Close()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	detached := false
	detach := func() (*Input, error) {
		detached = true
		listener, err := input.File()
		if err != nil {
			return nil, err
		}
		return &Input{Receivers: []InputReceiver{{Name: "tcp", Listener: listener,
			Conns: []InputConn{{File: r, Leftover: []byte("partial lin")}}}}}, nil
	}
	offer, err := NewOffer(path)
	if err != nil {
		t.Fatal(err)
	}
	type served struct {
		taken bool
		err   error
	}
	result := make(chan served, 1)
	go func() {
		taken, err := offer.ServeInput(inputFunc(detach), 5*time.Second)
		result <- served{taken, err}
	}()

	claim := Register(path)
	if claim == nil {
		t.Fatal("register")
	}
	ln, commit, err := claim.Take(&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1})
	if err != nil || ln != nil || commit != nil {
		t.Fatal("input-only offer returned a listener", ln, err)
	}
	if !claim.InputOffered() {
		t.Fatal("input not offered")
	}
	if detached {
		t.Fatal("input detached before the successor asked for it")
	}
	in, err := claim.TakeInput()
	if err != nil || in == nil {
		t.Fatal("take input", err)
	}
	defer in.Close()
	if got := <-result; !got.taken || got.err != nil {
		t.Fatalf("serve input: %+v", got)
	}
	if len(in.Receivers) != 1 || len(in.Receivers[0].Conns) != 1 || string(in.Receivers[0].Conns[0].Leftover) != "partial lin" {
		t.Fatalf("received %+v", in.Receivers)
	}
	got, err := net.FileListener(in.Receivers[0].Listener)
	if err != nil || got.Addr().String() != input.Addr().String() {
		t.Fatal("listener", err)
	}
	got.Close()
	if _, err = w.WriteString("e 1 2\n"); err != nil {
		t.Fatal(err)
	}
	buf := make([]byte, 16)
	if n, err := in.Receivers[0].Conns[0].File.Read(buf); err != nil || string(buf[:n]) != "e 1 2\n" {
		t.Fatalf("connection read %q %v", buf[:n], err)
	}
}

// TestStoreInputAbandoned covers a successor that dies before taking input
// and one that never asks: the stopping instance keeps its input either way.
func TestStoreInputAbandoned(t *testing.T) {
	peerIs(t, protocolPeer(t, "store"))
	for _, abandonAfterTake := range []bool{false, true} {
		path := socketPath(t)
		offer, err := NewOffer(path)
		if err != nil {
			t.Fatal(err)
		}
		detached := false
		result := make(chan error, 1)
		go func() {
			taken, err := offer.ServeInput(inputFunc(func() (*Input, error) { detached = true; return nil, nil }), time.Second)
			if taken {
				err = errors.Join(err, errors.New("taken"))
			}
			result <- err
		}()
		claim := Register(path)
		if claim == nil {
			t.Fatal("register")
		}
		if abandonAfterTake {
			if _, _, err := claim.Take(&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 1}); err != nil {
				t.Fatal(err)
			}
		}
		_ = claim.Close()
		if err := <-result; err == nil {
			t.Fatal("abandoned handoff reported no error")
		}
		if detached {
			t.Fatal("input detached for an abandoned claim")
		}
	}
}

// protocolPeer runs the already-loaded test executable under a name that
// selects its protocol response. Each probe still uses a real subprocess.
func protocolPeer(t *testing.T, name string) string {
	t.Helper()
	binary, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), name)
	if err := os.Symlink(binary, path); err != nil {
		t.Fatal(err)
	}
	return path
}

// peerIs makes every registered successor run binary.
func peerIs(t *testing.T, binary string) {
	t.Helper()
	saved := PeerExecutable
	PeerExecutable = func(*net.UnixConn) (string, error) { return binary, nil }
	t.Cleanup(func() { PeerExecutable = saved })
}

// TestStoreInputChecksRegisteredBinary covers a successor that registers but
// runs a binary without store input handoff, as after a rollback through a
// service override: the offer gives input up as soon as it registers, without
// waiting for a request that never comes. A binary that cannot be run says
// nothing about support, so the offer waits as before.
func TestStoreInputChecksRegisteredBinary(t *testing.T) {
	const requestTimeout = 100 * time.Millisecond
	for _, tc := range []struct {
		name    string
		binary  string
		refused bool
	}{
		{"binary without support", protocolPeer(t, "unsupported"), true},
		{"older protocol", protocolPeer(t, "input"), true},
		{"capable binary", protocolPeer(t, "store"), false},
		{"binary not executable", filepath.Join(t.TempDir(), "missing"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			peerIs(t, tc.binary)
			path := socketPath(t)
			offer, err := NewOffer(path)
			if err != nil {
				t.Fatal(err)
			}
			detached := false
			type served struct {
				stats ServeInputStats
				taken bool
				err   error
			}
			result := make(chan served, 1)
			go func() {
				stats, taken, err := offer.ServeInputStats(inputFunc(func() (*Input, error) { detached = true; return nil, nil }), requestTimeout)
				result <- served{stats, taken, err}
			}()
			// The server starts its request deadline when it accepts the registration,
			// before Register returns here: measure from before Register.
			started := time.Now()
			claim := Register(path)
			if claim == nil {
				t.Fatal("register")
			}
			defer claim.Close()
			got := <-result
			elapsed := time.Since(started)
			if got.taken || detached {
				t.Fatalf("input taken: %+v detached %v", got, detached)
			}
			if got.stats.Peer != tc.binary || got.stats.Registered.IsZero() {
				t.Fatalf("stats %+v", got.stats)
			}
			if refused := errors.Is(got.err, ErrSuccessorCannotTakeInput); refused != tc.refused {
				t.Fatalf("refused %v, want %v: %v", refused, tc.refused, got.err)
			}
			if tc.refused && elapsed > time.Second {
				t.Fatalf("refusal waited %v for a request", elapsed)
			}
			if !tc.refused {
				var timeout net.Error
				if elapsed < requestTimeout || !errors.As(got.err, &timeout) || !timeout.Timeout() {
					t.Fatalf("did not wait for the request deadline: elapsed %v, error %v", elapsed, got.err)
				}
			}
		})
	}
}

// retainedSource models a store that has sealed its tail and released storage.
// Failed transfers must leave its descriptors available for a fresh claim.
type retainedSource struct {
	in       *Input
	retained chan struct{}
	retry    atomic.Bool
}

func (s *retainedSource) Detach() (*Input, error) { return s.in, nil }
func (s *retainedSource) RetainInput(*Input) {
	s.retry.Store(true)
	select {
	case s.retained <- struct{}{}:
	default:
	}
}
func (s *retainedSource) RetryInput() bool { return s.retry.Load() }

func TestFailedTransferRetainsUnreadInput(t *testing.T) {
	peerIs(t, protocolPeer(t, "store"))
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	listener, err := ln.File()
	if err != nil {
		t.Fatal(err)
	}
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	state := make([]byte, 4<<20)
	for i := range state {
		state[i] = byte(i)
	}
	s := &retainedSource{in: &Input{Receivers: []InputReceiver{{Name: "tcp", Listener: listener, Conns: []InputConn{{File: r, Leftover: state}}}}}, retained: make(chan struct{}, 1)}
	offer, err := NewOffer(socketPath(t))
	if err != nil {
		t.Fatal(err)
	}
	defer offer.Close()
	done := make(chan error, 1)
	go func() { _, err := offer.ServeInput(s, time.Second); done <- err }()
	c := Register(offer.path)
	if c == nil {
		t.Fatal("register")
	}
	if _, _, err = c.Take(&net.TCPAddr{}); err != nil {
		t.Fatal(err)
	}
	if _, err = c.conn.Write([]byte{msgInputRequest}); err != nil {
		t.Fatal(err)
	}
	var header [5]byte
	if _, err = io.ReadFull(c.conn, header[:]); err != nil {
		t.Fatal(err)
	}
	_ = c.Close() // fail with the state transfer in progress, before any FD ownership
	select {
	case <-s.retained:
	case <-time.After(3 * time.Second):
		t.Fatal("input not retained")
	}
	if _, err = w.WriteString("unread kernel bytes"); err != nil {
		t.Fatal("original socket closed", err)
	}
	next := Register(offer.path)
	if next == nil {
		t.Fatal("retry register")
	}
	if _, _, err = next.Take(&net.TCPAddr{}); err != nil {
		t.Fatal(err)
	}
	in, err := next.TakeInput()
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	got := in.Receivers[0].Conns[0]
	if !bytes.Equal(got.Leftover, state) {
		t.Fatal("state changed on retry")
	}
	b := make([]byte, len("unread kernel bytes"))
	if _, err = io.ReadFull(got.File, b); err != nil || string(b) != "unread kernel bytes" {
		t.Fatalf("unread input: %q %v", b, err)
	}
}

func TestClaimRetriesInterruptedStoreTransfer(t *testing.T) {
	peerIs(t, protocolPeer(t, "store"))
	offer, err := NewOffer(socketPath(t))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		uc, err := offer.ln.AcceptUnix()
		if err != nil {
			done <- err
			return
		}
		var b [1]byte
		_, err = io.ReadFull(uc, b[:])
		if err == nil {
			_, err = uc.Write([]byte{msgInputOnly})
		}
		if err == nil {
			_, err = io.ReadFull(uc, b[:])
		}
		_ = uc.Close()
		if err != nil {
			done <- err
			return
		}
		_, err = offer.ServeInput(inputFunc(func() (*Input, error) { return &Input{}, nil }), time.Second)
		done <- err
	}()
	c := Register(offer.path)
	if c == nil {
		t.Fatal("register")
	}
	if _, _, err = c.Take(&net.TCPAddr{}); err != nil {
		t.Fatal(err)
	}
	in, err := c.TakeInput()
	if err != nil || in == nil {
		t.Fatal("retry", err)
	}
	defer in.Close()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
}

func TestTransferBudgetStartsAfterDetach(t *testing.T) {
	peerIs(t, protocolPeer(t, "store"))
	offer, err := NewOffer(socketPath(t))
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() {
		_, err := offer.ServeInput(inputFunc(func() (*Input, error) { time.Sleep(80 * time.Millisecond); return &Input{}, nil }), 50*time.Millisecond)
		done <- err
	}()
	c := Register(offer.path)
	if c == nil {
		t.Fatal("register")
	}
	if _, _, err = c.Take(&net.TCPAddr{}); err != nil {
		t.Fatal(err)
	}
	in, err := c.TakeInput()
	if err != nil || in == nil {
		t.Fatal("transfer inherited expired tail deadline", err)
	}
	in.Close()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
}
