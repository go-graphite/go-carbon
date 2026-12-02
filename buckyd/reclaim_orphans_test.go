package buckyd

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	store "github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/golang-jwt/jwt/v5"
)

func TestOnlineReclaimAdminAuth(t *testing.T) {
	db := anchorStore(t)
	for _, name := range []string{"reclaim.a", "reclaim.b"} {
		if _, err := db.Create(context.Background(), store.MetricConfig{Name: name, Retentions: []store.Retention{{Step: 60, Count: 60}}, AggregationMethod: store.Average}); err != nil {
			t.Fatal(err)
		}
	}
	s, err := New(Config{TmpDir: t.TempDir()}, db)
	if err != nil {
		t.Fatal(err)
	}
	s.secret = []byte("test-reclaim-secret")
	call := func(method, action string, apply bool, ns, ops []string) int {
		t.Helper()
		body, _ := json.Marshal(struct {
			Action  string
			Options store.OnlineReclaimOptions
		}{action, store.OnlineReclaimOptions{UnreferencedOptions: store.UnreferencedOptions{Below: 2, Apply: apply}}})
		req := httptest.NewRequest(method, "/v1/maintenance/reclaim-orphans", bytes.NewReader(body))
		if ops != nil {
			token, e := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{"exp": time.Now().Add(time.Hour).Unix(), "namespaces": ns, "ops": ops}).SignedString(s.secret)
			if e != nil {
				t.Fatal(e)
			}
			req.Header.Set("X-Buckyd-Authorization", token)
		}
		w := httptest.NewRecorder()
		s.Handler().ServeHTTP(w, req)
		return w.Code
	}
	root := []string{"*"}
	read := []string{"read"}
	update := []string{"read", "update"}
	for _, tt := range []struct {
		method, action string
		apply          bool
		ns, ops        []string
		want           int
	}{
		{"GET", "", false, root, nil, 403}, {"GET", "", false, []string{"reclaim.*"}, read, 403}, {"GET", "", false, root, read, 200},
		{"POST", "start", true, root, read, 403}, {"POST", "start", true, root, update, 200},
		{"POST", "step", false, root, read, 403}, {"POST", "resume", false, root, read, 403}, {"POST", "cancel", false, root, read, 403},
		{"POST", "cancel", false, root, update, 200}, {"POST", "start", false, root, read, 200}, {"POST", "step", false, root, read, 200},
		{"POST", "invalid", false, root, read, 400}, {"DELETE", "", false, root, update, 405},
	} {
		if got := call(tt.method, tt.action, tt.apply, tt.ns, tt.ops); got != tt.want {
			t.Fatalf("%s %s apply=%v got %d want %d", tt.method, tt.action, tt.apply, got, tt.want)
		}
	}
}
