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
	ttl       time.Duration
}

func bindOwnership(flags *flag.FlagSet) *ownershipFlags {
	f := new(ownershipFlags)
	flags.StringVar(&f.mode, "ownership", "", "group assignment mode: local shares groups among same-host shadow evaluators")
	flags.StringVar(&f.dir, "ownership-dir", "", "shared private directory for local ownership state")
	flags.DurationVar(&f.ttl, "ownership-ttl", defaultOwnershipTTL, "time before a stopped local replica's claims expire")
	return f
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
