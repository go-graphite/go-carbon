package prometheus

import (
	"bytes"
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/golang/snappy"
	"github.com/prometheus/prometheus/prompb"
)

type appendFunc func(context.Context, string, []prom.FloatSeries) (error, error)

func (f appendFunc) AppendPrometheus(ctx context.Context, tenant string, batch []prom.FloatSeries) (error, error) {
	return f(ctx, tenant, batch)
}

func remoteWrite(t *testing.T, series ...prompb.TimeSeries) []byte {
	t.Helper()
	req := prompb.WriteRequest{Timeseries: series}
	raw, err := req.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	return snappy.Encode(nil, raw)
}

func writeRequest(tenant, token string, body []byte) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/api/v1/push", bytes.NewReader(body))
	req.Header.Set("X-Scope-OrgID", tenant)
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "snappy")
	return req
}

func TestRemoteWriteFloatAcknowledgement(t *testing.T) {
	started, durable := make(chan []prom.FloatSeries, 1), make(chan struct{})
	tokenFile := filepath.Join(t.TempDir(), "tenant")
	if err := os.WriteFile(tokenFile, []byte("secret\n"), 0600); err != nil {
		t.Fatal(err)
	}
	receiver, err := New(Options{Listen: "127.0.0.1:0", TokenFiles: map[string]string{"tenant": tokenFile}},
		appendFunc(func(_ context.Context, tenant string, batch []prom.FloatSeries) (error, error) {
			if tenant != "tenant" {
				return nil, errors.New("unexpected tenant")
			}
			started <- batch
			<-durable
			return nil, nil
		}))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(receiver.Stop)
	t.Cleanup(func() { close(durable) })
	now := time.Unix(10000, 0)
	receiver.now = func() time.Time { return now }
	bits := uint64(0x7ff0000000000002)
	series := prompb.TimeSeries{Labels: []prompb.Label{{Name: "z", Value: "value"}, {Name: "__name__", Value: "test"}},
		Samples: []prompb.Sample{{Timestamp: now.UnixMilli(), Value: math.Float64frombits(bits)}}}
	body := remoteWrite(t, series)
	bad := series
	bad.Labels = append(append([]prompb.Label{}, series.Labels...), prompb.Label{Name: "z", Value: "other"})
	for _, tc := range []struct {
		name, tenant, token string
		body                []byte
		status              int
		text                string
	}{
		{"missing tenant", "", "secret", body, 401, "no org id"},
		{"invalid tenant", "../no", "secret", body, 401, "unsupported character"},
		{"multiple tenants", "tenant|two", "secret", body, 500, "multiple org IDs"},
		{"wrong token", "tenant", "invalid", body, 401, "invalid bearer token"},
		{"duplicate label", "tenant", "secret", remoteWrite(t, bad), 400, "err-mimir-duplicate-label-names"},
		{"bad snappy", "tenant", "secret", []byte("broken"), 400, "snappy"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			out := httptest.NewRecorder()
			receiver.server.Handler.ServeHTTP(out, writeRequest(tc.tenant, tc.token, tc.body))
			if out.Code != tc.status || !strings.Contains(out.Body.String(), tc.text) {
				t.Fatalf("got %d %q, want %d %q", out.Code, out.Body.String(), tc.status, tc.text)
			}
		})
	}
	out := httptest.NewRecorder()
	done := make(chan struct{})
	go func() {
		defer close(done)
		receiver.server.Handler.ServeHTTP(out, writeRequest("tenant", "secret", body))
	}()
	select {
	case batch := <-started:
		if len(batch) != 1 || len(batch[0].Data) != 1 || math.Float64bits(batch[0].Data[0].Value) != bits {
			t.Fatalf("decoded %#v", batch)
		}
	case <-done:
		t.Fatalf("returned before sink: %d %s", out.Code, out.Body)
	}
	select {
	case <-done:
		t.Fatal("ACK before sink durability")
	default:
	}
	durable <- struct{}{}
	<-done
	if out.Code != 200 || out.Body.Len() != 0 {
		t.Fatalf("got %d %q", out.Code, out.Body.String())
	}
}
