package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertsapi"
	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
	"github.com/go-graphite/go-carbon/internal/promalertmanager/amruntime"
)

func runServe(ctx context.Context, args []string, out, stderr io.Writer) error {
	flags := flag.NewFlagSet("promalertmanager serve", flag.ContinueOnError)
	flags.SetOutput(stderr)
	dir := flags.String("bucket-dir", "", "Alertmanager filesystem bucket directory")
	listen := flags.String("listen", "127.0.0.1:8080", "loopback address and port")
	tenants := flags.String("tenants", "", "comma-separated tenant allowlist, or * to serve any tenant")
	external := flags.String("external-url", "", "external Alertmanager URL for notification templates")
	shadow := flags.String("shadow-webhook-address", "", "allow webhooks to this loopback address and port")
	poll := flags.Duration("poll-interval", time.Second, "configuration polling interval")
	persist := flags.Duration("persist-interval", 15*time.Minute, "checkpoint interval")
	retention := flags.Duration("retention", 120*time.Hour, "silence and notification log retention")
	owned := flags.Bool("checkpoint-ownership", false, "grant one replica per tenant checkpoint and delivery authority")
	ttl := flags.Duration("ownership-ttl", 30*time.Second, "checkpoint ownership time to live")
	skew := flags.Duration("ownership-skew-margin", 2*time.Second, "minimum wait after another owner's expiry")
	bucketTimeout := flags.Duration("bucket-timeout", 2*time.Second, "timeout per ownership bucket operation")
	var s3 s3Options
	s3.bind(flags)
	if err := flags.Parse(args); err != nil {
		return err
	}
	if s3.bucket == "" && (flags.NArg() != 0 || *dir == "" || *tenants == "") {
		return errors.New("serve requires -bucket-dir DIR and -tenants ID[,ID...] or -tenants '*'")
	}
	if s3.bucket != "" && (!*owned || *dir != "" || *tenants == "" || flags.NArg() != 0) {
		return errors.New("-bucket requires -checkpoint-ownership and -tenants, and is mutually exclusive with -bucket-dir")
	}
	if s3.bucket == "" && (s3.endpoint != "" || s3.region != "" || s3.prefix != "" || s3.pathStyle) {
		return errors.New("S3 options require -bucket NAME")
	}
	var ownership *amruntime.OwnershipOptions
	if *owned {
		ownership = &amruntime.OwnershipOptions{TTL: *ttl, SkewMargin: *skew, BucketTimeout: *bucketTimeout}
		if err := ownership.Validate(); err != nil {
			return err
		}
	}
	address, err := netip.ParseAddrPort(*listen)
	if err != nil || !address.Addr().IsLoopback() {
		return fmt.Errorf("-listen must be a loopback IP address and port, got %q", *listen)
	}
	var bucket alertstore.Bucket
	if s3.bucket != "" {
		bucket, err = s3.open(ctx, *bucketTimeout)
		if err != nil {
			return err
		}
	} else {
		if err := os.MkdirAll(*dir, 0750); err != nil {
			return err
		}
		filesystem, err := alertstore.OpenFilesystem(*dir, true)
		if err != nil {
			return err
		}
		defer filesystem.Close()
		bucket = filesystem
	}
	listener, err := net.Listen("tcp", address.String())
	if err != nil {
		return err
	}
	defer listener.Close()

	externalURL := &url.URL{Scheme: "http", Host: listener.Addr().String(), Path: amruntime.Prefix}
	if *external != "" {
		externalURL, err = url.Parse(*external)
		if err != nil || (externalURL.Scheme != "http" && externalURL.Scheme != "https") ||
			externalURL.Host == "" || externalURL.User != nil {
			return errors.New("-external-url must be an absolute HTTP or HTTPS URL without credentials")
		}
	}
	allTenants := *tenants == "*"
	var allowlist []string
	if !allTenants {
		allowlist = strings.Split(*tenants, ",")
	}
	runtime, err := amruntime.New(amruntime.Options{
		Store: alertstore.Store{Bucket: bucket}, Tenants: allowlist, AllTenants: allTenants,
		ExternalURL: externalURL, ShadowAddress: *shadow,
		PollInterval: *poll, PersistInterval: *persist, Retention: *retention, Ownership: ownership,
	})
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler:     runtime.Handler(alertsapi.Limits{}),
		ReadTimeout: 30 * time.Second, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute,
	}

	runCtx, stopRuntime := context.WithCancel(ctx)
	runtimeDone := make(chan struct{})
	go func() {
		defer close(runtimeDone)
		runtime.Run(runCtx)
	}()
	fmt.Fprintln(out, "Listening on", listener.Addr())
	serverDone := make(chan error, 1)
	go func() { serverDone <- server.Serve(listener) }()

	var serveErr error
	select {
	case serveErr = <-serverDone:
	case <-ctx.Done():
	}
	stopRuntime()
	shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	shutdownErr := server.Shutdown(shutdown)
	cancel()
	if shutdownErr != nil {
		shutdownErr = errors.Join(shutdownErr, server.Close())
	}
	<-runtimeDone
	flush, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return errors.Join(serveErr, shutdownErr, runtime.Close(flush))
}
