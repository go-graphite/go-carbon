package prometheus

import (
	"context"
	"crypto/sha256"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/rulergen"
	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
)

func TestRulerGenerationBearerRole(t *testing.T) {
	dir := t.TempDir()
	secret := func(name string) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, []byte(name+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	cfg := Options{
		Listen: "127.0.0.1:0", TokenFiles: map[string]string{"tenant": secret("ordinary")},
		RulerGenerations: &RulerGenerationOptions{TokenFiles: map[string]string{"tenant": secret("ruler")}},
	}
	now := time.Now()
	stamp := rulergen.Stamp{Group: sha256.Sum256([]byte("group")), Epoch: 1, Tick: now.UnixNano(), Batch: 1, Expires: now.Add(time.Minute).UnixNano()}
	body := remoteWrite(t, prompb.TimeSeries{Labels: []prompb.Label{{Name: "__name__", Value: "metric"}},
		Samples: []prompb.Sample{{Timestamp: now.UnixMilli(), Value: 3}}})
	raw, err := snappy.Decode(nil, body)
	if err != nil {
		t.Fatal(err)
	}
	sink := &rulerTestSink{}
	rcv, err := New(cfg, sink)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rcv.Stop)
	for _, tc := range []struct {
		name, token string
		headers     []string
		status      int
		text        string
	}{
		{"ordinary", "ordinary", nil, http.StatusOK, ""},
		{"ordinary cannot claim epoch", "ordinary", []string{stamp.String()}, http.StatusForbidden, "ruler generation stamp requires the ruler writer role\n"},
		{"invalid bearer", "wrong", []string{stamp.String()}, http.StatusUnauthorized, "invalid bearer token\n"},
		{"ruler must stamp", "ruler", nil, http.StatusBadRequest, rulergen.ErrStamp.Error() + "\n"},
		{"duplicate header", "ruler", []string{stamp.String(), stamp.String()}, http.StatusBadRequest, rulergen.ErrStamp.Error() + "\n"},
		{"invalid header", "ruler", []string{"invalid"}, http.StatusBadRequest, rulergen.ErrStamp.Error() + "\n"},
		{"ruler", "ruler", []string{stamp.String()}, http.StatusOK, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := writeRequest("tenant", tc.token, body)
			for _, value := range tc.headers {
				req.Header.Add(rulergen.Header, value)
			}
			out := httptest.NewRecorder()
			rcv.ServeHTTP(out, req)
			if out.Code != tc.status || out.Body.String() != tc.text {
				t.Fatalf("HTTP %d: %q, want %d: %q", out.Code, out.Body.String(), tc.status, tc.text)
			}
		})
	}
	if sink.stamp != stamp || sink.digest != sha256.Sum256(raw) || sink.batchCount != 1 || sink.ordinary != 1 {
		t.Fatalf("unexpected sink calls: %+v", sink)
	}

	sink.rejection = rulergen.ErrStale
	req := writeRequest("tenant", "ruler", body)
	req.Header.Set(rulergen.Header, stamp.String())
	out := httptest.NewRecorder()
	rcv.ServeHTTP(out, req)
	if out.Code != http.StatusConflict || out.Body.String() != rulergen.ErrStale.Error()+"\n" {
		t.Fatalf("stale generation HTTP %d: %q", out.Code, out.Body.String())
	}

	cfg.RulerGenerations = nil
	cfg.TokenFiles["tenant"] = secret("legacy")
	plain, err := New(cfg, sink)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(plain.Stop)
	for _, header := range []string{"", stamp.String()} {
		req := writeRequest("tenant", "legacy", body)
		if header != "" {
			req.Header.Set(rulergen.Header, header)
		}
		out := httptest.NewRecorder()
		plain.ServeHTTP(out, req)
		if out.Code != http.StatusOK || out.Body.Len() != 0 {
			t.Fatalf("switch-off HTTP %d: %q", out.Code, out.Body.String())
		}
	}
	if sink.ordinary != 3 {
		t.Fatalf("ordinary write count = %d, want 3", sink.ordinary)
	}
	cfg.RulerGenerations = &RulerGenerationOptions{TokenFiles: cfg.TokenFiles}
	if duplicate, err := New(cfg, sink); err == nil {
		duplicate.Stop()
		t.Fatal("ordinary bearer token also authorized for ruler generations")
	}
}

type rulerTestSink struct {
	ordinary, batchCount int
	stamp                rulergen.Stamp
	digest               [sha256.Size]byte
	rejection            error
}

func (s *rulerTestSink) AppendPrometheus(_ context.Context, _ string, _ []prom.WriteSeries) (error, error) {
	s.ordinary++
	return nil, nil
}

func (s *rulerTestSink) AppendPrometheusRuler(_ context.Context, _ string, batch []prom.WriteSeries, _ time.Time, stamp rulergen.Stamp, digest [sha256.Size]byte, _ error) (error, error) {
	s.stamp, s.digest, s.batchCount = stamp, digest, len(batch)
	return s.rejection, nil
}
