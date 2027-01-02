package carbon

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

// spec: Switching native sealed-group range pruning on or off keeps the existing store open.
func TestPerfStoreRangeReadsConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "go-carbon.conf")
	defaultPolicy := NewConfig().Whisper.StoreRangeReads
	if err := os.WriteFile(path, []byte(fmt.Sprintf("[whisper]\nstore-range-reads = %t\n", !defaultPolicy)), 0600); err != nil {
		t.Fatal(err)
	}
	after, err := ReadConfig(path)
	if err != nil {
		t.Fatal(err)
	}
	if after.Whisper.StoreRangeReads == defaultPolicy || len(after.unknownKeys) != 0 {
		t.Fatal("range-reads config was not consumed")
	}
	before := *after
	before.Whisper.StoreRangeReads = defaultPolicy
	before.Whisper.StorageBackend = "pebble-chunk"
	after.Whisper.StorageBackend = "pebble-chunk"
	if storageSettingsChanged(&before, after) {
		t.Fatalf("switching range reads to %t requires reopening the store", !defaultPolicy)
	}
	if storageSettingsChanged(after, &before) {
		t.Fatalf("switching range reads to %t requires reopening the store", defaultPolicy)
	}
}

// ReloadConfig is the SIGHUP handler's normal reload path. The existing store
// and its readers stay open while the immutable policy snapshot changes.
func TestStoreRangeReadsReload(t *testing.T) {
	if isolatedTestProcess(t) {
		return
	}
	path, cfg := sharedAppConfig(t)
	cfg.Whisper.Enabled = false
	cfg.Buckyd.Enabled, cfg.Carbonserver.Enabled = false, false
	writeSharedConfig(t, path, cfg)
	app := New(path)
	if err := app.ParseConfig(); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(); err != nil {
		t.Fatal(err)
	}
	defer app.Stop()
	db := app.MetricStore
	if db == nil {
		t.Fatal("missing shared store")
	}
	for _, enabled := range []bool{true, false, true, false} {
		cfg.Whisper.StoreRangeReads = enabled
		writeSharedConfig(t, path, cfg)
		if err := app.ReloadConfig(); err != nil {
			t.Fatal(err)
		}
		if app.MetricStore != db || app.readPolicyConfig.Load().Whisper.StoreRangeReads != enabled {
			t.Fatalf("range policy %v not published to existing store", enabled)
		}
	}
}
