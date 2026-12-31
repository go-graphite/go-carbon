package downsize

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSyncRateControlLiveAndResume(t *testing.T) {
	t.Parallel()
	state := unsyncedStateDir(t)
	if err := SyncRateMain([]string{"--state", state, "100"}, &bytes.Buffer{}); err == nil {
		t.Fatal("rate accepted a directory without a sync config")
	}
	if err := os.WriteFile(filepath.Join(state, "config.json"), []byte("{}"), 0o600); err != nil {
		t.Fatal(err)
	}
	limiter := &syncRateLimit{bytesPerSecond: 300}
	stop := watchRateControl(context.Background(), state, limiter, 5*time.Millisecond)
	var out bytes.Buffer
	if err := SyncRateMain([]string{"--state", state, "200"}, &out); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		limiter.mu.Lock()
		got := limiter.bytesPerSecond
		limiter.mu.Unlock()
		if got == 200 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("running sync kept rate %d", got)
		}
		time.Sleep(5 * time.Millisecond)
	}
	stop()
	if err := SyncRateMain([]string{"--state", state, "-1"}, &out); err == nil {
		t.Fatal("negative rate accepted")
	}
	out.Reset()
	if err := SyncRateMain([]string{"--state", state}, &out); err != nil || !strings.Contains(out.String(), "rate 200 ") {
		t.Fatalf("status: %q %v", out.String(), err)
	}
	// A resume without --rate keeps the live value and records it in config.json.
	c := syncCommand{rate: 300, explicit: map[string]bool{}, config: savedSyncConfig{Flags: map[string]string{"rate": "300"}}}
	c.sync.state = state
	if err := c.adoptRateControl(); err != nil || c.rate != 200 || c.config.Flags["rate"] != "200" {
		t.Fatalf("resume rate %d flags %v err %v", c.rate, c.config.Flags, err)
	}
	// An explicit --rate on resume wins and replaces the live control.
	c = syncCommand{rate: 500, explicit: map[string]bool{"rate": true}, config: savedSyncConfig{Flags: map[string]string{"rate": "500"}}}
	c.sync.state = state
	if err := c.adoptRateControl(); err != nil || c.rate != 500 {
		t.Fatalf("explicit rate lost: %d %v", c.rate, err)
	}
	if ctl, err := readSyncRateControl(state); err != nil || ctl.Rate != 500 || ctl.By != "--rate" {
		t.Fatalf("control not replaced: %+v %v", ctl, err)
	}
}
