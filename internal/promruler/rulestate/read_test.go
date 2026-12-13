package rulestate

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/prometheus/prompb"
)

func TestReadCancellation(t *testing.T) {
	began := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, req *http.Request) {
		_, _ = io.Copy(io.Discard, req.Body)
		close(began)
		<-req.Context().Done()
	}))
	defer server.Close()
	reader := NewReader(server.URL, "owner", time.Second)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	errs := make(chan error, 1)
	go func() {
		_, err := reader.read(ctx, &prompb.Query{})
		errs <- err
	}()
	select {
	case <-began:
		cancel()
	case <-time.After(time.Second):
		t.Fatal("read did not reach the endpoint")
	}
	select {
	case err := <-errs:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("read returned %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("read did not cancel")
	}
}

func TestReadRedirectDoesNotForwardTenant(t *testing.T) {
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("remote read followed redirect")
		w.WriteHeader(http.StatusBadRequest)
	}))
	defer target.Close()
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL, http.StatusTemporaryRedirect)
	}))
	defer source.Close()
	reader := NewReader(source.URL, "owner", time.Second)
	_, err := reader.read(t.Context(), &prompb.Query{})
	if err == nil || !strings.Contains(err.Error(), "HTTP 307") {
		t.Fatalf("want redirect status, got %v", err)
	}
}
