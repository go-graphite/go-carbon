package buckyd

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"
	"time"
)

// spec: An archive-anchor maintenance request accepts at most 32 metric names.
func TestPerfArchiveAnchorRequestNameLimit(t *testing.T) {
	service, _ := testService(t)
	service.secret = []byte("anchor-secret")
	names := make([]string, 33)
	for index := range names {
		names[index] = "fixture." + strconv.Itoa(index)
	}
	for _, fixture := range []struct{ count, want int }{{32, http.StatusOK}, {33, http.StatusBadRequest}} {
		body, err := json.Marshal(map[string][]string{"names": names[:fixture.count]})
		if err != nil {
			t.Fatal(err)
		}
		request := httptest.NewRequest(http.MethodPost, "/v1/maintenance/archive-anchors", bytes.NewReader(body))
		request.Header.Set(authHeader, token(t, service.secret, []string{"*"}, []string{"read"}))
		response := httptest.NewRecorder()
		service.Handler().ServeHTTP(response, request)
		if response.Code != fixture.want {
			t.Fatalf("maintenance request for %d names got HTTP %d, want %d", fixture.count, response.Code, fixture.want)
		}
	}
}

// spec: An archive-anchor maintenance request reads at most 128 KiB of JSON.
func TestPerfArchiveAnchorRequestBodyLimit(t *testing.T) {
	service, _ := testService(t)
	service.secret = []byte("anchor-secret")
	const payload = `{"names":["fixture"]}`
	for _, fixture := range []struct{ size, want int }{{128 << 10, http.StatusOK}, {128<<10 + 1, http.StatusRequestEntityTooLarge}} {
		body := append(bytes.Repeat([]byte{' '}, fixture.size-len(payload)), payload...)
		request := httptest.NewRequest(http.MethodPost, "/v1/maintenance/archive-anchors", bytes.NewReader(body))
		request.Header.Set(authHeader, token(t, service.secret, []string{"*"}, []string{"read"}))
		response := httptest.NewRecorder()
		service.Handler().ServeHTTP(response, request)
		if response.Code != fixture.want {
			t.Fatalf("maintenance body of %d bytes got HTTP %d, want %d", fixture.size, response.Code, fixture.want)
		}
	}
}

func TestArchiveAnchorMaintenanceAuthorizationAndLimits(t *testing.T) {
	s, _ := testService(t)
	secret := []byte("anchor-secret")
	s.secret = secret
	invoke := func(body, op string) int {
		req := httptest.NewRequest(http.MethodPost, "/v1/maintenance/archive-anchors", bytes.NewBufferString(body))
		req.Header.Set(authHeader, token(t, secret, []string{"*"}, []string{op}))
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, req)
		return w.Code
	}
	if got := invoke(`{"names":["m"],"apply":true}`, "read"); got != 403 {
		t.Fatalf("read token applied: %d", got)
	}
	if got := invoke(`{"names":["m"]}`, "update"); got != 403 {
		t.Fatalf("dry-run needs read: %d", got)
	}
	if got := invoke(`{"names":[]}`, "read"); got != 400 {
		t.Fatalf("empty pass accepted: %d", got)
	}
	if got := invoke(`{"names":["m"],"unknown":1}`, "read"); got != 400 {
		t.Fatalf("unknown field accepted: %d", got)
	}
	if got := invoke(`{"names":["m"]}`, "read"); got != 200 {
		t.Fatalf("dry-run rejected: %d", got)
	}
}

// A complete maintenance request must be admitted even when copies consume
// every MaxTransfers slot; it must never invoke the export/cache-flush hook.
func TestArchiveAnchorAdmissionIndependentOfCopyPool(t *testing.T) {
	s, _ := testService(t)
	secret := []byte("anchor-secret")
	s.secret = secret
	for s.acquireTransfer() {
		defer s.releaseTransfer()
	}
	s.SetTransferFlush(func(context.Context, []string) error { t.Fatal("maintenance flushed cache input"); return nil })
	req := httptest.NewRequest(http.MethodPost, "/v1/maintenance/archive-anchors", bytes.NewBufferString(`{"names":["m"]}`))
	req.Header.Set(authHeader, token(t, secret, []string{"*"}, []string{"read"}))
	w := httptest.NewRecorder()
	s.Handler().ServeHTTP(w, req)
	if w.Code != 200 {
		t.Fatalf("full copy pool starved maintenance: %d %s", w.Code, w.Body)
	}
	if len(s.maintenance) != 0 {
		t.Fatal("maintenance slot leaked")
	}
}

type heldMaintenanceReply struct {
	*httptest.ResponseRecorder
	started chan<- struct{}
	release <-chan struct{}
}

func (w heldMaintenanceReply) Write(data []byte) (int, error) {
	w.started <- struct{}{}
	<-w.release
	return w.ResponseRecorder.Write(data)
}

func TestArchiveAnchorMaintenanceConcurrencyIsBoundedAndReleases(t *testing.T) {
	s, _ := testService(t)
	secret := []byte("anchor-secret")
	s.secret = secret
	handler := s.Handler()
	invoke := func(writer http.ResponseWriter, op string) {
		req := httptest.NewRequest(http.MethodPost, "/v1/maintenance/archive-anchors", bytes.NewBufferString(`{"names":["m"]}`))
		req.Header.Set(authHeader, token(t, secret, []string{"*"}, []string{op}))
		handler.ServeHTTP(writer, req)
	}
	started := make(chan struct{}, 2)
	release := make(chan struct{})
	var once sync.Once
	unblock := func() { once.Do(func() { close(release) }) }
	defer unblock()
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			invoke(heldMaintenanceReply{httptest.NewRecorder(), started, release}, "read")
		}()
	}
	for range 2 {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
			t.Fatal("two maintenance requests were not admitted")
		}
	}
	rejected := httptest.NewRecorder()
	invoke(rejected, "read")
	if rejected.Code != 429 {
		t.Fatalf("third maintenance request admitted: %d", rejected.Code)
	}
	unauthorized := httptest.NewRecorder()
	invoke(unauthorized, "update")
	if unauthorized.Code != 403 {
		t.Fatal("admission changed authorization")
	}
	if !s.acquireTransfer() {
		t.Fatal("maintenance consumed copy admission")
	}
	s.releaseTransfer()
	unblock()
	wg.Wait()
	next := httptest.NewRecorder()
	invoke(next, "read")
	if next.Code != 200 || len(s.maintenance) != 0 {
		t.Fatalf("maintenance capacity was not released: %d len=%d", next.Code, len(s.maintenance))
	}
}
