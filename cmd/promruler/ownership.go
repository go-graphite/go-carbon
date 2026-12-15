package main

import (
	"errors"
	"flag"
	"time"

	"github.com/go-graphite/go-carbon/internal/promruler/rulelease"
	"github.com/go-graphite/go-carbon/internal/promruler/ruler"
)

const defaultOwnershipTTL = 30 * time.Second

type ownershipFlags struct {
	mode, dir string
	ttl, skew time.Duration
}

func bindOwnership(flags *flag.FlagSet) *ownershipFlags {
	f := new(ownershipFlags)
	flags.StringVar(&f.mode, "ownership", "", "group assignment mode: local (same host) or s3 (across hosts)")
	flags.StringVar(&f.dir, "ownership-dir", "", "shared private directory for local ownership state")
	flags.DurationVar(&f.ttl, "ownership-ttl", defaultOwnershipTTL, "time before a stopped replica's claims expire")
	flags.DurationVar(&f.skew, "ownership-max-clock-skew", 0, "maximum pairwise clock difference, including the write endpoint (required with -ownership s3)")
	return f
}

func hasFlag(flags *flag.FlagSet, name string) bool {
	set := false
	flags.Visit(func(value *flag.Flag) {
		set = set || value.Name == name
	})
	return set
}

func (f *ownershipFlags) validateS3(flags *flag.FlagSet, bucket string, opts *ruler.Options) error {
	switch {
	case bucket == "" || f.dir != "":
		return errors.New("S3 ownership requires -bucket and cannot use -ownership-dir")
	case !hasFlag(flags, "ownership-ttl") || !hasFlag(flags, "ownership-max-clock-skew") ||
		f.ttl < 4*time.Millisecond || f.skew < 0 || f.skew >= f.ttl/2:
		return errors.New("S3 ownership requires explicit -ownership-ttl of at least 4ms and -ownership-max-clock-skew below half the TTL")
	case !opts.WriteRulerGenerations || opts.WriteBearerTokenFile == "":
		return errors.New("S3 ownership requires -write-ruler-generations and -write-bearer-token-file")
	}
	opts.PollInterval = min(opts.PollInterval, f.ttl/4)
	return nil
}

func (f *ownershipFlags) configure(opts *ruler.Options) error {
	switch {
	case f.mode == "" && f.dir == "" && f.ttl == defaultOwnershipTTL:
		return nil
	case f.mode != "local":
		return errors.New("ownership settings require -ownership local")
	case f.dir == "" || f.ttl < 4*time.Millisecond:
		return errors.New("local ownership requires -ownership-dir and -ownership-ttl of at least 4ms")
	case opts.Notification != nil:
		return errors.New("local ownership is for shadow writeback and requires disabled notifications")
	}
	store, err := rulelease.OpenLocal(f.dir, opts.Tenant, f.ttl)
	if err != nil {
		return err
	}
	opts.Ownership = store
	opts.PollInterval = min(opts.PollInterval, f.ttl/4)
	return nil
}
