package reclaim

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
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
	// Retune a running apply job without repeating its fence/mode. Omitted
	// flags retain saved limits rather than the command's start defaults.
	if _, err = db.StartOnlineReclaim(context.Background(), store.OnlineReclaimOptions{UnreferencedOptions: store.UnreferencedOptions{Below: 3, Apply: true}}); err != nil {
		t.Fatal(err)
	}
	control := []string{"-online", "-host", server.URL, "-secret-file", secret}
	if err = Main(append(append([]string{}, control...), "-action", "set-rate", "-bytes-per-second", "0", "-batch-ids", "128", "-batch-bytes", "134217728", "-l0-threshold", "8")); err != nil {
		t.Fatal(err)
	}
	st, err := db.OnlineReclaimStatus()
	if err != nil || st.State != "running" || !st.Options.Apply || st.Options.Below != 3 || st.Options.BytesPerSecond != 0 || st.Options.MaxIDs != 128 || st.Options.MaxBytes != 128<<20 || st.Options.L0Threshold != 8 {
		t.Fatalf("set-rate: %+v %v", st, err)
	}
	for _, action := range []string{"resume", "set-rate"} {
		for _, flag := range []string{"-apply=false", "-below-id=0", "-from-id=1", "-margin-ids=0", "-min-run-ids=1", "-count-keys=false"} {
			if err = Main(append(append([]string{}, control...), "-action", action, flag)); err == nil || !strings.Contains(err.Error(), "immutable") {
				t.Fatalf("%s %s accepted: %v", action, flag, err)
			}
		}
	}
	if err = Main(append(append([]string{}, control...), "-action", "resume")); err != nil {
		t.Fatal(err)
	}
	st, err = db.OnlineReclaimStatus()
	if err != nil || st.State != "done" || st.Options.BytesPerSecond != 0 || st.Options.MaxIDs != 128 || !st.Options.Apply {
		t.Fatalf("resume reset saved options: %+v %v", st, err)
	}
	if err = Main(append(append([]string{}, base...), "-bytes-per-second", "0")); err != nil {
		t.Fatal(err)
	}
	st, err = db.OnlineReclaimStatus()
	if err != nil || st.Options.BytesPerSecond != 0 {
		t.Fatalf("explicit start zero was defaulted: %+v %v", st, err)
	}
}
