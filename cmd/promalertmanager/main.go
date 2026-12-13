// promalertmanager runs tenant Alertmanagers and manages their configuration
// and checkpoints in a Mimir filesystem bucket.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertsapi"
	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
)

const usage = `Usage:
  promalertmanager serve -bucket-dir DIR -tenants ID[,ID...] [-listen 127.0.0.1:PORT]
  promalertmanager config -bucket-dir DIR [-listen 127.0.0.1:PORT]
  promalertmanager check-state -bucket-dir DIR -tenant ID
`

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, out, stderr io.Writer) error {
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		_, err := io.WriteString(out, usage)
		return err
	}
	if len(args) == 0 {
		return errors.New(usage)
	}
	var err error
	switch args[0] {
	case "serve":
		err = runServe(ctx, args[1:], out, stderr)
	case "config":
		err = runConfig(ctx, args[1:], out, stderr)
	case "check-state":
		err = runCheckState(ctx, args[1:], out, stderr)
	default:
		return errors.New(usage)
	}
	if errors.Is(err, flag.ErrHelp) {
		return nil
	}
	return err
}

func runConfig(ctx context.Context, args []string, out, stderr io.Writer) error {
	flags := flag.NewFlagSet("promalertmanager config", flag.ContinueOnError)
	flags.SetOutput(stderr)
	dir := flags.String("bucket-dir", "", "Alertmanager filesystem bucket directory")
	listen := flags.String("listen", "127.0.0.1:8080", "loopback address and port")
	var limits alertsapi.Limits
	flags.IntVar(&limits.ConfigBytes, "max-config-bytes", 0, "maximum bytes per request body (0 disables)")
	flags.IntVar(&limits.TemplateCount, "max-template-count", 0, "maximum template files per tenant (0 disables)")
	flags.IntVar(&limits.TemplateBytes, "max-template-bytes", 0, "maximum bytes per template file (0 disables)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *dir == "" {
		return errors.New("config requires -bucket-dir DIR and accepts no positional arguments")
	}
	address, err := netip.ParseAddrPort(*listen)
	if err != nil || !address.Addr().IsLoopback() {
		return fmt.Errorf("-listen must be a loopback IP address and port, got %q", *listen)
	}
	if limits.ConfigBytes < 0 || limits.TemplateBytes < 0 || limits.TemplateCount < 0 {
		return errors.New("config limits must be nonnegative")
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

	server := &http.Server{
		Handler:           alertsapi.New(alertstore.Store{Bucket: bucket}, limits),
		ReadTimeout:       30 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       time.Minute,
	}
	fmt.Fprintln(out, "Listening on", listener.Addr())
	stopped := make(chan error, 1)
	go func() { stopped <- server.Serve(listener) }()
	select {
	case err := <-stopped:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := server.Shutdown(shutdown); err != nil {
			return errors.Join(err, server.Close())
		}
		<-stopped
		return nil
	}
}

func runCheckState(ctx context.Context, args []string, out, stderr io.Writer) error {
	flags := flag.NewFlagSet("promalertmanager check-state", flag.ContinueOnError)
	flags.SetOutput(stderr)
	dir := flags.String("bucket-dir", "", "existing Alertmanager filesystem bucket directory")
	tenant := flags.String("tenant", "", "tenant ID")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *dir == "" || *tenant == "" {
		return errors.New("check-state requires -bucket-dir DIR and -tenant ID and accepts no positional arguments")
	}
	bucket, err := alertstore.OpenFilesystem(*dir, false)
	if err != nil {
		return err
	}
	defer bucket.Close()
	state, err := (alertstore.Store{Bucket: bucket}).GetFullState(ctx, *tenant)
	if err != nil {
		return err
	}
	summary, err := alertsapi.InspectState(state, *tenant, time.Now())
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(summary)
}
