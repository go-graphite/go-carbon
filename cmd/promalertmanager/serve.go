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
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *dir == "" || *tenants == "" {
		return errors.New("serve requires -bucket-dir DIR and -tenants ID[,ID...] or -tenants '*'")
	}
	address, err := netip.ParseAddrPort(*listen)
	if err != nil || !address.Addr().IsLoopback() {
		return fmt.Errorf("-listen must be a loopback IP address and port, got %q", *listen)
	}
	if err := os.MkdirAll(*dir, 0750); err != nil {
		return err
	}
	bucket, err := alertstore.OpenFilesystem(*dir, true)
	if err != nil {
		return err
	}
	defer bucket.Close()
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
		PollInterval: *poll, PersistInterval: *persist, Retention: *retention,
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
