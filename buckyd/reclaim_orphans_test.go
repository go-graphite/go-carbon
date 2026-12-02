package buckyd

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"reflect"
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
			Options *store.OnlineReclaimOptions `json:",omitempty"`
		}{action, func() *store.OnlineReclaimOptions {
			if action == "start" {
				return &store.OnlineReclaimOptions{UnreferencedOptions: store.UnreferencedOptions{Below: 2, Apply: apply}}
			}
			return nil
		}()})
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
		{"POST", "step", false, root, read, 403}, {"POST", "resume", false, root, read, 403}, {"POST", "set-rate", false, root, read, 403}, {"POST", "cancel", false, root, read, 403},
		{"POST", "cancel", false, root, update, 200}, {"POST", "start", false, root, read, 200}, {"POST", "step", false, root, read, 200},
		{"POST", "invalid", false, root, read, 400}, {"DELETE", "", false, root, update, 405},
	} {
		if got := call(tt.method, tt.action, tt.apply, tt.ns, tt.ops); got != tt.want {
			t.Fatalf("%s %s apply=%v got %d want %d", tt.method, tt.action, tt.apply, got, tt.want)
		}
	}
}

func TestOnlineReclaimRateAPI(t *testing.T) {
	for _, apply := range []bool{false, true} {
		db := anchorStore(t)
		for _, name := range []string{"a", "b"} {
			if _, err := db.Create(context.Background(), store.MetricConfig{Name: name, Retentions: []store.Retention{{Step: 60, Count: 60}}, AggregationMethod: store.Average}); err != nil {
				t.Fatal(err)
			}
		}
		s, err := New(Config{TmpDir: t.TempDir()}, db)
		if err != nil {
			t.Fatal(err)
		}
		before, err := db.StartOnlineReclaim(context.Background(), store.OnlineReclaimOptions{UnreferencedOptions: store.UnreferencedOptions{Below: 2, Apply: apply}})
		if err != nil {
			t.Fatal(err)
		}
		call := func(body string, want int) {
			t.Helper()
			w := httptest.NewRecorder()
			s.Handler().ServeHTTP(w, httptest.NewRequest("POST", "/v1/maintenance/reclaim-orphans", bytes.NewBufferString(body)))
			if w.Code != want {
				t.Fatalf("%s: %d %s", body, w.Code, w.Body.String())
			}
		}
		for _, action := range []string{"resume", "set-rate"} {
			for _, options := range []string{`"Rate":{"Below":0}`, `"Rate":{"From":0}`, `"Rate":{"Apply":false}`, `"Rate":{"NextID":1}`, `"Rate":{"Space":0}`, `"Rate":{"Margin":0}`, `"Rate":{"CountKeys":false}`, `"Rate":{"MinRunIDs":1}`, `"Options":{"Below":0}`, `"Options":{"Apply":false}`, `"options":{"Apply":true}`} {
				call(`{"Action":"`+action+`",`+options+`}`, 400)
				got, e := db.OnlineReclaimStatus()
				if e != nil || !reflect.DeepEqual(got, before) {
					t.Fatalf("rejected override mutated job: %+v %v", got, e)
				}
			}
		}
		call(`{"Action":"set-rate","Rate":{"BytesPerSecond":0,"MaxIDs":128,"L0Threshold":8}}`, 200)
		got, err := db.OnlineReclaimStatus()
		before.Options.BytesPerSecond, before.Options.MaxIDs, before.Options.L0Threshold = 0, 128, 8
		if err != nil || !reflect.DeepEqual(got, before) {
			t.Fatalf("set-rate changed cursor/mode: %+v %v", got, err)
		}
		call(`{"Action":"cancel"}`, 200)
		call(`{"Action":"resume","Rate":{"MaxBytes":134217728}}`, 200)
		got, err = db.OnlineReclaimStatus()
		if err != nil || got.Options.BytesPerSecond != 0 || got.Options.MaxIDs != 128 || got.Options.MaxBytes != 128<<20 || got.Options.UnreferencedOptions != before.Options.UnreferencedOptions {
			t.Fatalf("resume lost limits/fence/mode: %+v %v", got, err)
		}
	}
}
