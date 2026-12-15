package main

import (
	"flag"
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

func TestS3OwnershipFlags(t *testing.T) {
	for _, tc := range []struct {
		name, bucket                      string
		flags                             []string
		generations, notifications, valid bool
	}{
		{name: "both explicit", bucket: "rules", flags: []string{"-ownership-ttl=4s", "-ownership-max-clock-skew=0s"}, generations: true, valid: true},
		{name: "missing TTL", bucket: "rules", flags: []string{"-ownership-max-clock-skew=5ms"}, generations: true},
		{name: "missing skew", bucket: "rules", flags: []string{"-ownership-ttl=4s"}, generations: true},
		{name: "skew too large", bucket: "rules", flags: []string{"-ownership-ttl=4s", "-ownership-max-clock-skew=2s"}, generations: true},
		{name: "missing bucket", flags: []string{"-ownership-ttl=4s", "-ownership-max-clock-skew=0s"}, generations: true},
		{name: "missing admission", bucket: "rules", flags: []string{"-ownership-ttl=4s", "-ownership-max-clock-skew=0s"}},
		{name: "notifications", bucket: "rules", flags: []string{"-ownership-ttl=4s", "-ownership-max-clock-skew=0s"}, generations: true, notifications: true, valid: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			flags := flag.NewFlagSet("s3 ownership", flag.ContinueOnError)
			ownership := bindOwnership(flags)
			if err := flags.Parse(append([]string{"-ownership=s3"}, tc.flags...)); err != nil {
				t.Fatal(err)
			}
			opts := ruler.Options{PollInterval: time.Minute, WriteRulerGenerations: tc.generations, WriteBearerTokenFile: "test"}
			if tc.notifications {
				opts.Notification = &rulenotify.Config{}
			}
			if err := ownership.validateS3(flags, tc.bucket, &opts); (err == nil) != tc.valid {
				t.Fatalf("validation = %v, valid = %v", err, tc.valid)
			}
			if tc.valid && opts.PollInterval != time.Second {
				t.Fatalf("poll interval = %v, want 1s", opts.PollInterval)
			}
		})
	}
}
