package rulelease

import (
	"bytes"
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon"
	"github.com/go-graphite/go-carbon/internal/prom/rulergen"
	receiver "github.com/go-graphite/go-carbon/receiver/prometheus"
)

type testAdmission struct {
	t        *testing.T
	receiver *receiver.Receiver
}

func newTestAdmission(t *testing.T) testAdmission {
	t.Helper()
	owner, err := v2daemon.OpenPrometheusStore(t.Context(), v2daemon.PrometheusConfig{
		Path: t.TempDir(), RulerGenerations: true, SealInterval: time.Hour,
	})
	check(t, err)
	t.Cleanup(func() { check(t, owner.Close()) })
	token := filepath.Join(t.TempDir(), "token")
	check(t, os.WriteFile(token, []byte("emulator-publisher\n"), 0600))
	rcv, err := receiver.New(receiver.Options{
		Listen: "127.0.0.1:0",
		RulerGenerations: &receiver.RulerGenerationOptions{
			TokenFiles: map[string]string{"tenant": token},
		},
	}, owner)
	check(t, err)
	t.Cleanup(rcv.Stop)
	return testAdmission{t, rcv}
}

func (a testAdmission) request(token Token, tick time.Time, batch uint64) *http.Request {
	a.t.Helper()
	var raw []byte
	if batch != 0 {
		msg := prompb.WriteRequest{Timeseries: []prompb.TimeSeries{{
			Labels:  []prompb.Label{{Name: "__name__", Value: token.Key}},
			Samples: []prompb.Sample{{Timestamp: tick.UnixMilli(), Value: 12}},
		}}}
		var err error
		raw, err = msg.Marshal()
		check(a.t, err)
	}
	stamp := rulergen.Stamp{
		Group: sha256.Sum256([]byte(token.Key)), Epoch: token.Epoch, Tick: tick.UnixNano(),
		Batch: batch, Expires: time.Now().Add(10 * time.Second).UnixNano(),
	}
	r := httptest.NewRequestWithContext(a.t.Context(), http.MethodPost, "/api/v1/push",
		bytes.NewReader(snappy.Encode(nil, raw)))
	r.Header.Set("X-Scope-OrgID", "tenant")
	r.Header.Set("Content-Type", "application/x-protobuf")
	r.Header.Set("Content-Encoding", "snappy")
	r.Header.Set("Authorization", "Bearer emulator-publisher")
	r.Header.Set(rulergen.Header, stamp.String())
	return r
}

func (a testAdmission) serve(r *http.Request) (int, string) {
	out := httptest.NewRecorder()
	a.receiver.ServeHTTP(out, r)
	return out.Code, out.Body.String()
}

func (a testAdmission) send(token Token, tick time.Time, batch uint64) (int, string) {
	return a.serve(a.request(token, tick, batch))
}

func (a testAdmission) activate(_ context.Context, token Token, tick time.Time) error {
	if status, body := a.send(token, tick, 0); status != 200 || body != "" {
		return fmt.Errorf("activation: HTTP %d %q", status, body)
	}
	return nil
}

func TestS3QueuedBatchFencedByWritableOwner(t *testing.T) {
	emu := newEmulator()
	now := time.Now().Truncate(time.Millisecond)
	fakeClock := func() time.Time { return now }
	a := testS3(t, emu, "old", "tenant", time.Second, 0, fakeClock)
	b := testS3(t, emu, "new", "tenant", time.Second, 0, fakeClock)
	admission := newTestAdmission(t)
	ctx := t.Context()

	tick := now
	old, err := a.AcquireActivated(ctx, "group", tick, admission.activate)
	check(t, err)
	// Reserve and queue the first batch, but hold it before delivery.
	var delayed *http.Request
	check(t, a.Run(ctx, old, tick, func(eval context.Context) {
		check(t, BeforeEffect(eval))
		delayed = admission.request(old, tick, 1)
	}))
	now = now.Add(time.Second)
	successor, err := b.AcquireActivated(ctx, "group", now, admission.activate)
	check(t, err)
	// The old wire request still has a valid deadline. The actual R11
	// receiver and durable owner reject it because the epoch changed.
	if status, body := admission.serve(delayed); status != 409 || body != rulergen.ErrStale.Error()+"\n" {
		t.Fatalf("delayed old batch: %d %q", status, body)
	}
	expectError(t, b.Run(ctx, successor, tick, func(context.Context) { t.Error("sealed slot replayed") }), ErrClaimed)
	check(t, b.Run(ctx, successor, now, func(eval context.Context) {
		check(t, BeforeEffect(eval))
		if status, body := admission.send(successor, now, 1); status != 200 || body != "" {
			t.Fatalf("current batch: %d %q", status, body)
		}
	}))
}
