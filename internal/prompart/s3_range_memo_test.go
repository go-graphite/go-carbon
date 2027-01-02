package prompart

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestS3RangeMemoSequential(t *testing.T) {
	var gets atomic.Int32
	o, raw := s3RangeFixture(t, 2, func(http.ResponseWriter, *http.Request, string, []byte) bool {
		gets.Add(1)
		return false
	})
	o.source.ranges.budget = s3RangeMemoBytes
	check := func(o s3FrameObject, ids ...uint64) {
		t.Helper()
		for i, got := range o.readFrames(t.Context(), nil, ids) {
			f := o.frame(ids[i])
			if got.err != nil || !bytes.Equal(got.data, raw[f.offset:f.end]) {
				t.Fatalf("frame %d: unexpected bytes or error: %v", ids[i], got.err)
			}
		}
	}
	check(o, 0, 1)
	check(o, 0, 1)
	if n := gets.Load(); n != 1 {
		t.Fatalf("sequential duplicate GETs = %d, want 1", n)
	}
	check(o, 1, 2)
	if n := gets.Load(); n != 2 {
		t.Fatalf("overlapping ranges GETs = %d, want 2", n)
	}
	o.publication[0]++
	check(o, 0, 1)
	if n := gets.Load(); n != 3 {
		t.Fatalf("new publication at same key GETs = %d, want 3", n)
	}
	o.key = "second"
	check(o, 0, 1)
	if n := gets.Load(); n != 4 {
		t.Fatalf("different object key GETs = %d, want 4", n)
	}
}

type s3WaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *s3WaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

// spec: Concurrent Prometheus queries for the same verified S3 range share 1 GET.
func TestPerfS3RangeMemoConcurrent(t *testing.T) {
	var gets atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	o, raw := s3RangeFixture(t, 2, func(_ http.ResponseWriter, req *http.Request, _ string, _ []byte) bool {
		if gets.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
		case <-req.Context().Done():
		}
		return false
	})
	o.source.ranges.budget = s3RangeMemoBytes
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	finished := make(chan s3FrameResult, 2)
	read := func(ctx context.Context) { finished <- o.readFrames(ctx, nil, []uint64{0})[0] }
	go read(ctx)
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal("first GET did not start")
	}
	waiter := &s3WaitContext{Context: ctx, waiting: make(chan struct{})}
	go read(waiter)
	select {
	case <-waiter.waiting:
	case <-ctx.Done():
		t.Fatal("second reader did not wait")
	}
	close(release)
	f := o.frame(0)
	for range 2 {
		select {
		case got := <-finished:
			if got.err != nil || !bytes.Equal(got.data, raw[f.offset:f.end]) {
				t.Fatalf("unexpected range or error: %v", got.err)
			}
		case <-ctx.Done():
			t.Fatal("reader did not finish")
		}
	}
	if n := gets.Load(); n != 1 {
		t.Fatalf("concurrent duplicate GETs = %d, want 1", n)
	}
}

func TestS3RangeMemoExpirationAndCancellation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var m s3RangeMemo
		m.budget = s3RangeMemoBytes
		key := s3RangeKey{object: "object", size: 2, end: 2}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		first := make(chan error, 1)
		go func() {
			_, err := m.read(ctx, key, func() ([]byte, error) {
				<-ctx.Done()
				return nil, ctx.Err()
			})
			first <- err
		}()
		synctest.Wait()
		var loads int
		read := func() {
			t.Helper()
			got, err := m.read(t.Context(), key, func() ([]byte, error) {
				loads++
				return []byte("ok"), nil
			})
			if err != nil || string(got) != "ok" {
				t.Errorf("replacement read = %q, %v", got, err)
			}
		}
		go read()
		synctest.Wait()
		cancel()
		if err := <-first; !errors.Is(err, context.Canceled) {
			t.Fatalf("first read: %v", err)
		}
		synctest.Wait()
		read()
		if loads != 1 {
			t.Fatalf("replacement loaded %d times, want 1", loads)
		}
		time.Sleep(s3RangeMemoTTL)
		read()
		if loads != 2 {
			t.Fatalf("expired range loaded %d times, want 2", loads)
		}
	})
}

func TestS3RangeMemoRetriesUnverifiedBytes(t *testing.T) {
	var gets atomic.Int32
	o, raw := s3RangeFixture(t, 1, func(w http.ResponseWriter, req *http.Request, key string, b []byte) bool {
		if gets.Add(1) != 1 {
			return false
		}
		corrupt := bytes.Clone(b)
		corrupt[0] ^= 0x80
		http.ServeContent(w, req, key, time.Time{}, bytes.NewReader(corrupt))
		return true
	})
	o.source.ranges.budget = s3RangeMemoBytes
	first := o.readFrames(t.Context(), nil, []uint64{0})[0]
	if !errors.Is(first.err, ErrS3Corrupt) || first.data != nil {
		t.Fatalf("unverified result: %v", first.err)
	}
	for range 2 {
		next := o.readFrames(t.Context(), nil, []uint64{0})[0]
		f := o.frame(0)
		if next.err != nil || !bytes.Equal(next.data, raw[f.offset:f.end]) {
			t.Fatalf("good retry: %v", next.err)
		}
	}
	if n := gets.Load(); n != 2 {
		t.Fatalf("GETs after corrupt first result = %d, want 2", n)
	}
}
