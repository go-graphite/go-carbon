package reclaim

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/buckyd"
	store "github.com/go-graphite/go-carbon/internal/chunkstore"
)

func TestOnlineCommandUsesOpenDaemon(t *testing.T) {
	dir := t.TempDir()
	db, err := store.Open(dir, store.Options{ExactBlocks: true, SyncInterval: time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, name := range []string{"a", "b", "c"} {
		if _, err = db.Create(context.Background(), store.MetricConfig{Name: name, Retentions: []store.Retention{{Step: 60, Count: 60}}, AggregationMethod: store.Average}); err != nil {
			t.Fatal(err)
		}
	}
	secret := filepath.Join(t.TempDir(), "secret")
	if err = os.WriteFile(secret, []byte("online-test-secret"), 0600); err != nil {
		t.Fatal(err)
	}
	service, err := buckyd.New(buckyd.Config{TmpDir: t.TempDir(), JWTSecretFile: secret}, db)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(service.Handler())
	defer server.Close()
	base := []string{"-online", "-host", server.URL, "-secret-file", secret, "-below-id", "3", "-margin-ids", "0"}
	for _, extra := range [][]string{nil, {"-apply"}, {"-action", "status"}, {"-action", "cancel"}} {
		if err = Main(append(append([]string{}, base...), extra...)); err != nil {
			t.Fatalf("%v: %v", extra, err)
		}
	}
	if _, err = db.Metadata(context.Background(), "a"); err != nil {
		t.Fatal("online command closed daemon DB", err)
	}
}
