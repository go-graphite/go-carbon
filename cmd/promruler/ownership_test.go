package main

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/promruler/rulenotify"
	"github.com/go-graphite/go-carbon/internal/promruler/ruler"
)

func TestOwnershipFlags(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "owners")
	opts := ruler.Options{Tenant: "example", PollInterval: time.Minute}
	f := &ownershipFlags{ttl: defaultOwnershipTTL}
	if err := f.configure(&opts); err != nil || opts.Ownership != nil || opts.PollInterval != time.Minute {
		t.Fatalf("default flags changed evaluator: %+v, %v", opts, err)
	}
	for _, bad := range []ownershipFlags{
		{dir: dir, ttl: defaultOwnershipTTL},
		{mode: "other", dir: dir, ttl: defaultOwnershipTTL},
		{mode: "local", ttl: defaultOwnershipTTL},
		{mode: "local", dir: dir, ttl: time.Millisecond},
	} {
		if err := bad.configure(&opts); err == nil {
			t.Errorf("accepted flags %+v", bad)
		}
	}
	f.mode, f.dir, f.ttl = "local", dir, time.Second
	opts.Notification = &rulenotify.Config{}
	if err := f.configure(&opts); err == nil {
		t.Fatal("accepted notifications in local ownership mode")
	}
	opts.Notification = nil
	if err := f.configure(&opts); err != nil || opts.Ownership == nil || opts.PollInterval != 250*time.Millisecond {
		t.Fatalf("local flags did not configure ownership: %+v, %v", opts, err)
	}
}
