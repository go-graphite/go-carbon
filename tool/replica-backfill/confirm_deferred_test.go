package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestDeferredConfirmationKeepsScanningWithoutResending(t *testing.T) {
	local, replica, o := confirmationFixture(t)
	const later = "replay.z"
	replica.set(later, base, 42)
	local.set(later, base, math.NaN())
	o.batch, o.flushPt, o.confirmRetries = 1, 1, 0
	o.confirmDelay, o.confirmSettle = 5*time.Millisecond, 120*time.Millisecond
	// The first archive is invisible to render until a second batch writes.
	// With one scan worker this cannot happen if settlement blocks that worker.
	stashed := make(map[int64]float64)
	in := newIngest(t, func(name string, ts int64, value float64) {
		if name == later {
			for ts, value := range stashed {
				local.set("replay.metric", ts, value)
			}
			local.set(name, ts, value)
			return
		}
		stashed[ts] = value
	})
	o.ingest = in.ln.Addr().String()
	r := runOK(t, o)
	if r.Write["points_sent"] != 10 || r.Write["points_unconfirmed"] != 0 ||
		r.Write["points_written_socket"] != 10 || r.Write["resent_batches"] != 0 ||
		r.Write["unconfirmed_point_observations"] == 0 || !checkpointFor(t, o.checkpoint).Complete {
		t.Fatalf("did not await exact writeout: %+v", r)
	}
}

func TestDeferredConfirmationPreservesCheckpointOnWrongValueOrCancellation(t *testing.T) {
	for _, cancelDuringWriteout := range []bool{false, true} {
		local, _, o := confirmationFixture(t)
		o.confirmRetries = 0
		o.confirmDelay, o.confirmSettle = 5*time.Millisecond, 25*time.Millisecond
		firstWrite := make(chan struct{}, 1)
		in := newIngest(t, func(name string, ts int64, value float64) {
			local.set(name, ts, value+1)
			select {
			case firstWrite <- struct{}{}:
			default:
			}
		})
		o.ingest = in.ln.Addr().String()
		ctx, cancel := context.WithCancel(context.Background())
		if cancelDuringWriteout {
			o.confirmSettle = time.Hour
			go func() {
				select {
				case <-firstWrite:
					cancel()
				case <-ctx.Done():
				}
			}()
		}
		r, err := run(ctx, o, time.Now())
		cancel()
		if err == nil || r.Write["points_sent"] != 0 || checkpointFor(t, o.checkpoint).Complete {
			t.Fatalf("checkpoint accepted an unresolved value: %+v, %v", r, err)
		}
		if cancelDuringWriteout && !errors.Is(err, context.Canceled) {
			t.Fatalf("expected cancellation, got %v", err)
		}
		if !cancelDuringWriteout && (!errors.Is(err, errUnconfirmed) || r.Write["points_written_socket"] != 9) {
			t.Fatalf("expected one send and a confirmation failure: %+v, %v", r, err)
		}
		local.mu.Lock()
		clear(local.data["replay.metric"])
		local.mu.Unlock()
		good := newIngest(t, local.set)
		o.ingest = good.ln.Addr().String()
		o.confirmSettle = 25 * time.Millisecond
		if resumed := runOK(t, o); resumed.Write["points_sent"] != 9 ||
			!checkpointFor(t, o.checkpoint).Complete {
			t.Fatalf("could not resume: %+v", resumed)
		}
	}
}

func TestDeferredConfirmationDoesNotCheckpointIncompatibleArchives(t *testing.T) {
	local, replica, o := confirmationFixture(t)
	replica.step = 2 * step
	o.confirmRetries = 0
	o.confirmSettle = 20 * time.Millisecond
	in := newIngest(t, local.set)
	o.ingest = in.ln.Addr().String()
	r, err := run(context.Background(), o, time.Now())
	ckpt := checkpointFor(t, o.checkpoint)
	if !errors.Is(err, errUnconfirmed) || r.Metrics["step_mismatch"] != 1 ||
		len(in.got()) != 0 || ckpt.Complete || ckpt.DoneThrough != "" {
		t.Fatalf("archive mismatch advanced the checkpoint: %+v %+v %v", r, ckpt, err)
	}
}

func TestDeferredConfirmationListsNamesTheTargetRefused(t *testing.T) {
	local, replica, o := confirmationFixture(t)
	const refused = "replay.refused"
	for i := range 9 {
		replica.set(refused, int64(base+i*step), float64(i)+0.5)
	}
	names := filepath.Join(t.TempDir(), "names")
	if err := os.WriteFile(names, []byte("replay.metric\n"+refused+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	o.namesFile = names
	o.confirmRetries = 0
	o.confirmDelay, o.confirmSettle = 5*time.Millisecond, 25*time.Millisecond
	// The store never creates the refused name, as with a full namespace quota.
	in := newIngest(t, func(name string, ts int64, value float64) {
		if name != refused {
			local.set(name, ts, value)
		}
	})
	o.ingest = in.ln.Addr().String()
	otlp := newOTLPReceiver(t)
	o.otlpEndpoint = otlp.srv.URL
	o.otlpInterval = time.Hour
	o.otlpLabels = labelList{"carbon_cluster": "c1", "carbon_location": "region_a", "carbon_ring": "override"}
	r := runOK(t, o)
	if r.Write["absent_names"] != 1 || r.Write["absent_name_points"] == 0 || r.Write["points_unconfirmed"] != 0 ||
		r.Write["points_resent_after_settle"] != 0 ||
		!checkpointFor(t, o.checkpoint).Complete {
		t.Fatalf("refused name not set aside: %+v", r)
	}
	listed, err := os.ReadFile(o.checkpoint + ".absent-names")
	if err != nil || !strings.HasPrefix(string(listed), refused+"\t") {
		t.Fatalf("absent-names list = %q, %v", listed, err)
	}
	otlp.mu.Lock()
	defer otlp.mu.Unlock()
	if len(otlp.pushes) == 0 {
		t.Fatal("no OTLP pushes")
	}
	final := otlp.pushes[len(otlp.pushes)-1]
	if got, ok := final["replica_backfill_points_unconfirmed"]; !ok || got != float64(r.Write["points_unconfirmed"]) {
		t.Fatalf("final OTLP unconfirmed points = %v (present %t), JSON report = %d", got, ok, r.Write["points_unconfirmed"])
	}
}

// The first flush succeeds at the socket, but only its first point is read
// before the connection drops. The next flush discovers the broken pipe.
type droppedSocketBuffer struct {
	capConnection
	local *fakeServer
}

func (c *droppedSocketBuffer) Write(b []byte) (int, error) {
	c.calls++
	if c.calls > 1 {
		return 0, syscall.EPIPE
	}
	line, _, _ := bytes.Cut(b, []byte("\n"))
	var name string
	var value float64
	var ts int64
	if _, err := fmt.Sscan(string(line), &name, &value, &ts); err != nil {
		return 0, err
	}
	c.local.set(name, ts, value)
	return len(b), nil
}

func TestResendRecoversPointsLostFromSocketBuffer(t *testing.T) {
	t.Parallel()
	local, replica, o := confirmationFixture(t)
	const name = "replay.metric"
	replica.set(name, base+step, 0)
	in := newIngest(t, local.set)
	w := newWriter(in.ln.Addr().String(), 0, 3, nil, 1, time.Millisecond, time.Millisecond)
	w.conn = &droppedSocketBuffer{local: local}
	ckpt, err := loadCheckpoint(o.checkpoint, base, base+10*step)
	if err != nil {
		t.Fatal(err)
	}
	e := &engine{
		cfg: engineConfig{
			from: base, until: base + 10*step, batch: 1, workers: 1, checkpoint: o.checkpoint,
			confirmDelay: o.confirmDelay, confirmTimeout: o.confirmTimeout, confirmSettle: 25 * time.Millisecond,
		},
		local: newClient(o.local, o, nil), replicas: []*client{newClient(o.replicas[0], o, nil)}, out: w, ckpt: ckpt,
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	writerDone := make(chan error, 1)
	go func() { writerDone <- w.run(ctx) }()
	defer func() {
		cancel()
		<-writerDone
	}()
	began := time.Now()
	err = e.run(ctx, []string{name})
	r := e.report(base, base+10*step, began, err)
	if err != nil || r.Write["reconnects"] != 1 || r.Write["points_sent"] != 9 ||
		r.Write["points_unconfirmed"] != 0 || r.Write["points_written_socket"] != 11 || r.Write["points_attempted"] != 14 ||
		r.Write["points_resent_after_settle"] != 2 || r.Write["points_confirmed_after_resend"] != 2 ||
		!checkpointFor(t, o.checkpoint).Complete {
		t.Fatalf("socket losses were not recovered exactly: %+v, %v", r, err)
	}
}

func TestResendOnlyMissingValuesOnceAndLeavesUnconfirmedBatch(t *testing.T) {
	t.Parallel()
	local, _, o := confirmationFixture(t)
	o.confirmRetries, o.flushPt = 0, 1
	o.confirmDelay, o.confirmSettle = 5*time.Millisecond, 25*time.Millisecond
	reads := make(chan time.Time, 4)
	local.fail = func(_ []string, _ int) int {
		select {
		case reads <- time.Now():
		default:
		}
		return 0
	}
	attempts := 0
	in := newIngest(t, func(name string, ts int64, value float64) {
		switch ts {
		case base:
			local.set(name, ts, value+1)
		case base + step:
			attempts++
			if attempts == 2 {
				local.set(name, ts, value)
			}
		case base + 2*step:
			// The receiver loses this point on both attempts.
		default:
			local.set(name, ts, value)
		}
	})
	o.ingest = in.ln.Addr().String()
	r, err := run(t.Context(), o, time.Now())
	if !errors.Is(err, errUnconfirmed) || !strings.Contains(err.Error(), "2 unconfirmed points after resend") ||
		r.Write["points_sent"] != 7 || r.Write["points_unconfirmed"] != 2 || r.Write["points_written_socket"] != 11 ||
		r.Write["points_resent_after_settle"] != 2 || r.Write["points_confirmed_after_resend"] != 1 ||
		checkpointFor(t, o.checkpoint).DoneThrough != "" {
		t.Fatalf("attempted more than one resend or accepted unresolved values: %+v, %v", r, err)
	}
	if got := len(local.renders()); got != 4 {
		t.Fatalf("got %d reads, want scan, initial check, and both settled checks", got)
	}
	<-reads // scan
	<-reads // initial check
	firstSettle, secondSettle := <-reads, <-reads
	if secondSettle.Sub(firstSettle) < o.confirmSettle {
		t.Fatalf("second read came %s after the first, before the resend settled", secondSettle.Sub(firstSettle))
	}
}

func TestResendReopensIdleSocketBeforeWriting(t *testing.T) {
	t.Parallel()
	in := newIngest(t, nil)
	w := newWriter(in.ln.Addr().String(), 0, 1, nil, 0, 0, 0)
	stale := &capConnection{}
	w.conn = stale
	w.lastWrite = time.Now().Add(-2 * time.Minute)
	w.stats.flushes.Store(1)
	w.buf, w.bufPts = []byte("a 1 1\n"), 1
	if err := w.flush(t.Context()); err != nil {
		t.Fatal(err)
	}
	defer w.conn.Close()
	if stale.calls != 0 || w.stats.reconnects.Load() != 1 || w.stats.attempted.Load() != 1 {
		t.Fatal("resend used the idle socket")
	}
}
