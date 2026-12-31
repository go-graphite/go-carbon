package carbonserver

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/NYTimes/gziphandler"
	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
)

const promTestWriteTimeout = 100 * time.Millisecond

// The delay runs inside the source, after the handler has decoded the request.
func waitPromRead(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return ctx.Err()
	case <-ctx.Done():
		return ctx.Err()
	}
}

type promTimeoutTestSource struct {
	promReadSource
	selectRows func(context.Context) ([]prom.SelectSeries, error)
	delay      time.Duration
}

func (s promTimeoutTestSource) SelectWithLimits(ctx context.Context, _ prom.SelectRequest, _ promwire.QueryLimits) ([]prom.SelectSeries, error) {
	return s.selectRows(ctx)
}

func (s promTimeoutTestSource) DiscoverLabels(ctx context.Context, _ prom.SelectRequest, _ promwire.QueryLimits) ([]string, error) {
	return []string{"test"}, waitPromRead(ctx, s.delay)
}

func promTimeoutTestMux(l *CarbonserverListener, source promReadSource) *http.ServeMux {
	mux := http.NewServeMux()
	l.registerPromSelect(mux, func(string) promReadSource { return source })
	return mux
}

func newPromTimeoutTestServer(t *testing.T, l *CarbonserverListener, h http.Handler) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(gziphandler.GzipHandler(h))
	srv.Config.WriteTimeout = l.writeTimeout
	l.httpServer = srv.Config
	t.Cleanup(srv.Close)
	return srv
}

func promTimeoutTestRequest(t *testing.T, ctx context.Context, base, path, coding string) *http.Request {
	t.Helper()
	req := prom.SelectRequest{Tenant: selectFixtureTenant, Start: 1, End: 500}
	if path == promLabelValuesPath {
		req.Label = "job"
	}
	r, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, bytes.NewReader(prom.EncodeSelectRequest(req)))
	selectMust(t, err)
	r.Header.Set("Accept-Encoding", coding)
	return r
}

func readPromTimeoutTestResponse(t *testing.T, client *http.Client, r *http.Request) (int, string, []byte) {
	t.Helper()
	res, err := client.Do(r)
	selectMust(t, err)
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	selectMust(t, err)
	return res.StatusCode, res.Header.Get("Content-Encoding"), body
}

func TestPromWriteTimeoutSlowSelect(t *testing.T) {
	points := make([]prom.SelectSample, 500)
	for i := range points {
		points[i] = prom.SelectSample{Timestamp: int64(i + 1), Value: float64(i)}
	}
	rows := []prom.SelectSeries{{Labels: selectFixtureLabels("test"), Samples: points}}
	start := func(timeout, delay time.Duration) *httptest.Server {
		listener := NewCarbonserverListener(nil)
		listener.SetWriteTimeout(timeout)
		source := promTimeoutTestSource{delay: delay, selectRows: func(ctx context.Context) ([]prom.SelectSeries, error) {
			return rows, waitPromRead(ctx, delay)
		}}
		srv := newPromTimeoutTestServer(t, listener, promTimeoutTestMux(listener, source))
		srv.Start()
		return srv
	}
	control := start(0, 0)
	timed := start(promTestWriteTimeout, 2*promTestWriteTimeout)
	client := &http.Client{Timeout: 3 * time.Second}
	t.Cleanup(client.CloseIdleConnections)
	for _, tc := range []struct{ path, accept, encoding string }{
		{promSelectPath, "identity", ""},
		{promSelectPath, "gzip", "gzip"},
		{promSelectPath, "zstd", "zstd"},
		{promLabelsPath, "identity", ""},
		{promLabelValuesPath, "identity", ""},
	} {
		t.Run(tc.path+"/"+tc.accept, func(t *testing.T) {
			baseline := promTimeoutTestRequest(t, t.Context(), control.URL, tc.path, tc.accept)
			wantStatus, wantEncoding, wantBody := readPromTimeoutTestResponse(t, client, baseline)
			if wantStatus != http.StatusOK || wantEncoding != tc.encoding || len(wantBody) == 0 {
				t.Fatalf("control status=%d encoding=%q body length=%d", wantStatus, wantEncoding, len(wantBody))
			}
			request := promTimeoutTestRequest(t, t.Context(), timed.URL, tc.path, tc.accept)
			status, encoding, body := readPromTimeoutTestResponse(t, client, request)
			if status != wantStatus || encoding != wantEncoding || !bytes.Equal(body, wantBody) {
				t.Fatalf("timed status=%d encoding=%q body length=%d, control body length=%d", status, encoding, len(body), len(wantBody))
			}
		})
	}
}

func TestPromWriteTimeoutSelectCancellation(t *testing.T) {
	for _, name := range []string{"client cancel", "request timeout"} {
		t.Run(name, func(t *testing.T) {
			listener := NewCarbonserverListener(nil)
			listener.SetWriteTimeout(promTestWriteTimeout)
			if name == "request timeout" {
				listener.SetRequestTimeout(2 * promTestWriteTimeout)
			}
			entered := make(chan struct{})
			finished := make(chan error, 1)
			source := promTimeoutTestSource{selectRows: func(ctx context.Context) ([]prom.SelectSeries, error) {
				close(entered)
				<-ctx.Done()
				finished <- ctx.Err()
				return nil, ctx.Err()
			}}
			srv := newPromTimeoutTestServer(t, listener, promTimeoutTestMux(listener, source))
			srv.Start()
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
			defer cancel()
			req := promTimeoutTestRequest(t, ctx, srv.URL, promSelectPath, "identity")
			if name == "request timeout" {
				status, _, body := readPromTimeoutTestResponse(t, srv.Client(), req)
				if status != http.StatusGatewayTimeout || string(body) != "per-tenant limit exceeded: query_timeout (limit: request deadline)\n" {
					t.Fatalf("request timeout response = %d %q", status, body)
				}
				return
			}
			clientErr := make(chan error, 1)
			go func() {
				res, err := srv.Client().Do(req)
				if err == nil {
					res.Body.Close()
				}
				clientErr <- err
			}()
			select {
			case <-entered:
				cancel()
			case <-ctx.Done():
				t.Fatal("Select did not start")
			}
			select {
			case err := <-finished:
				if !errors.Is(err, context.Canceled) {
					t.Fatalf("Select stopped with %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("Select did not observe client cancellation")
			}
			if err := <-clientErr; !errors.Is(err, context.Canceled) {
				t.Fatalf("client returned %v", err)
			}
		})
	}
}

func TestPromWriteTimeoutStalledClient(t *testing.T) {
	listener := NewCarbonserverListener(nil)
	listener.SetWriteTimeout(promTestWriteTimeout)
	// The identity response exceeds both socket buffers even if the kernel
	// grows them. Reuse the label data so the fixture itself stays small.
	rows := make([]prom.SelectSeries, 32)
	key := labels.FromStrings("__name__", "test", "job", strings.Repeat("x", 64<<10))
	for i := range rows {
		rows[i] = prom.SelectSeries{Labels: key, Samples: []prom.SelectSample{{Timestamp: 1, Value: 1}}}
	}
	source := promTimeoutTestSource{selectRows: func(ctx context.Context) ([]prom.SelectSeries, error) {
		return rows, waitPromRead(ctx, 2*promTestWriteTimeout)
	}}
	srv := newPromTimeoutTestServer(t, listener, promTimeoutTestMux(listener, source))
	closed := make(chan struct{})
	srv.Config.ConnContext = func(ctx context.Context, conn net.Conn) context.Context {
		if err := conn.(*net.TCPConn).SetWriteBuffer(4 << 10); err != nil {
			t.Error(err)
		}
		return ctx
	}
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			close(closed)
		}
	}
	srv.Start()
	conn, err := net.DialTimeout("tcp", srv.Listener.Addr().String(), time.Second)
	selectMust(t, err)
	defer conn.Close()
	selectMust(t, conn.(*net.TCPConn).SetReadBuffer(4<<10))
	selectMust(t, conn.SetDeadline(time.Now().Add(3*time.Second)))
	req := promTimeoutTestRequest(t, t.Context(), srv.URL, promSelectPath, "identity")
	selectMust(t, req.Write(conn))
	// Leave the socket unread until the server has terminated the write.
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("server left the response blocked on the stalled reader")
	}
	res, err := http.ReadResponse(bufio.NewReader(conn), req)
	selectMust(t, err)
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("response did not start successfully: %s", res.Status)
	}
	if _, err := io.Copy(io.Discard, res.Body); !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("truncated response returned %v", err)
	}
}

type promTimeoutTestPipeWriter struct {
	*httptest.ResponseRecorder
	conn net.Conn
}

func (w promTimeoutTestPipeWriter) SetWriteDeadline(deadline time.Time) error {
	return w.conn.SetWriteDeadline(deadline)
}

func (w promTimeoutTestPipeWriter) Write(body []byte) (int, error) {
	return w.conn.Write(body)
}

func TestPromWriteTimeoutProgressingSelect(t *testing.T) {
	key := labels.FromStrings("__name__", "test", "job", strings.Repeat("x", 48<<10))
	rows := make([]prom.SelectSeries, 8)
	for i := range rows {
		rows[i] = prom.SelectSeries{Labels: key, Samples: []prom.SelectSample{{Timestamp: 1, Value: 1}}}
	}
	var want bytes.Buffer
	selectMust(t, promwire.WriteSelectResponse(t.Context(), &want, rows))
	source := promTimeoutTestSource{selectRows: func(context.Context) ([]prom.SelectSeries, error) {
		return rows, nil
	}}

	for _, tc := range []struct {
		name           string
		requestTimeout time.Duration
	}{
		{name: "progressing reader"},
		{name: "request deadline", requestTimeout: 2 * promTestWriteTimeout},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				listener := NewCarbonserverListener(nil)
				listener.SetWriteTimeout(promTestWriteTimeout)
				listener.SetRequestTimeout(tc.requestTimeout)
				server := &http.Server{}
				listener.httpServer = server
				handler := promTimeoutTestMux(listener, source)
				ctx := context.WithValue(t.Context(), http.ServerContextKey, server)
				req := promTimeoutTestRequest(t, ctx, "http://localhost", promSelectPath, "identity")
				client, conn := net.Pipe()
				defer client.Close()
				stopped := make(chan any, 1)
				go func() {
					defer conn.Close()
					defer func() { stopped <- recover() }()
					handler.ServeHTTP(promTimeoutTestPipeWriter{httptest.NewRecorder(), conn}, req)
				}()

				started := time.Now()
				var got bytes.Buffer
				buf := make([]byte, 16<<10)
				for {
					time.Sleep(promTestWriteTimeout / 8)
					n, err := client.Read(buf)
					got.Write(buf[:n])
					if err == io.EOF {
						break
					}
					selectMust(t, err)
				}
				stoppedWith := <-stopped
				if tc.requestTimeout == 0 {
					if stoppedWith != nil || !bytes.Equal(got.Bytes(), want.Bytes()) {
						t.Fatalf("Select returned %d of %d bytes, panic = %v", got.Len(), want.Len(), stoppedWith)
					}
					if time.Since(started) <= promTestWriteTimeout {
						t.Fatal("response completed within the initial write deadline")
					}
					return
				}
				if stoppedWith != http.ErrAbortHandler || got.Len() == 0 ||
					got.Len() >= want.Len() || !bytes.HasPrefix(want.Bytes(), got.Bytes()) {
					t.Fatalf("request deadline returned %d of %d bytes, panic = %v", got.Len(), want.Len(), stoppedWith)
				}
				if elapsed := time.Since(started); elapsed < tc.requestTimeout || elapsed > tc.requestTimeout+promTestWriteTimeout/8 {
					t.Fatalf("response stopped at %v, request deadline %v", elapsed, tc.requestTimeout)
				}
			})
		})
	}
}

type promTimeoutTestAccounting struct{ promOwnerTestAccounting }

func (a promTimeoutTestAccounting) ReadPromCardinality(ctx context.Context, tenant string, mode prom.CardinalityMode, visit func(prom.CardinalitySeries) error) error {
	if err := waitPromRead(ctx, 2*promTestWriteTimeout); err != nil {
		return err
	}
	return a.promOwnerTestAccounting.ReadPromCardinality(ctx, tenant, mode, visit)
}

func (a promTimeoutTestAccounting) ReadPromUserStats(ctx context.Context, tenant string) (prom.UserStats, error) {
	if err := waitPromRead(ctx, 2*promTestWriteTimeout); err != nil {
		return prom.UserStats{}, err
	}
	return a.promOwnerTestAccounting.ReadPromUserStats(ctx, tenant)
}

func TestPromWriteTimeoutCardinality(t *testing.T) {
	listener := NewCarbonserverListener(nil)
	listener.SetWriteTimeout(promTestWriteTimeout)
	listener.SetPromParts(new(prompart.Reader))
	listener.SetPromAuxiliaryEnabled(true)
	listener.SetPromOwnerAccounting(promTimeoutTestAccounting{promOwnerTestAccounting{
		{Labels: labels.FromStrings("__name__", "test", "job", "query"), Active: true},
	}})
	srv := newPromTimeoutTestServer(t, listener, listener.newHTTPMux())
	srv.Start()
	client := srv.Client()
	client.Timeout = 3 * time.Second
	request := func(path string) *http.Request {
		r, err := http.NewRequestWithContext(t.Context(), http.MethodGet, srv.URL+path, nil)
		selectMust(t, err)
		r.Header.Set("X-Scope-OrgID", selectFixtureTenant)
		return r
	}
	for _, tc := range []struct{ path, body string }{
		{promCardinalityPath, "[{\"labels\":{\"__name__\":\"test\",\"job\":\"query\"},\"active\":true}\n]"},
		{promNativeCardinalityPrefix + "active_series?selector=test", `{"data":[{"__name__":"test","job":"query"}]}`},
	} {
		status, _, body := readPromTimeoutTestResponse(t, client, request(tc.path))
		if status != http.StatusOK || string(body) != tc.body {
			t.Fatalf("%s = %d %q, want 200 %q", tc.path, status, body, tc.body)
		}
	}
	// Reuse the connection on a route with the original server deadline.
	res, err := client.Do(request(promUserStatsPath))
	if err == nil {
		res.Body.Close()
	}
	if !errors.Is(err, io.EOF) {
		t.Fatalf("user stats should still time out before headers, got %v", err)
	}
}
