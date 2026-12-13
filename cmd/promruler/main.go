// promruler serves the configuration API for a local ruler bucket.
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
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-graphite/go-carbon/internal/promruler/rulesapi"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// A bucket has one designated configuration writer. An authenticating proxy
// can forward requests to the loopback listener with a verified tenant header.
func run(ctx context.Context, args []string, output io.Writer) error {
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		fmt.Fprintln(output, "Usage: promruler config -bucket-dir DIR [-listen 127.0.0.1:PORT]")
		return nil
	}
	if len(args) == 0 || args[0] != "config" {
		return errors.New("usage: promruler config -bucket-dir DIR [-listen 127.0.0.1:PORT]")
	}

	flags := flag.NewFlagSet("promruler config", flag.ContinueOnError)
	flags.SetOutput(output)
	dir := flags.String("bucket-dir", "", "filesystem ruler bucket directory")
	listen := flags.String("listen", "127.0.0.1:8080", "loopback address and port")
	opts := rulesapi.Options{}
	flags.BoolVar(&opts.RuleFederation, "rule-federation", false, "allow source_tenants in YAML groups")
	flags.BoolVar(&opts.RequestFederation, "request-federation", false, "enable federated request validation")
	flags.IntVar(&opts.MaxRequestTenants, "max-request-tenants", 0, "maximum tenant IDs in a federated request (0 disables this limit)")
	limits := flags.String("limits-file", "", "YAML file of limits keyed by tenant")
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || *dir == "" {
		return errors.New("config requires -bucket-dir DIR and accepts no positional arguments")
	}
	address, err := netip.ParseAddrPort(*listen)
	if err != nil || !address.Addr().IsLoopback() {
		return fmt.Errorf("-listen must be a loopback IP address and port, got %q", *listen)
	}
	if opts.MaxRequestTenants < 0 {
		return errors.New("-max-request-tenants must be nonnegative")
	}
	if *limits != "" {
		opts.Limits, err = loadLimits(*limits)
		if err != nil {
			return fmt.Errorf("load limits: %w", err)
		}
	}

	if err := os.MkdirAll(*dir, 0o750); err != nil {
		return err
	}
	bucket, err := rulestore.OpenFilesystem(*dir)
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
		Handler:           rulesapi.New(rulestore.Store{Bucket: bucket}, opts),
		ReadTimeout:       30 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       time.Minute,
	}
	fmt.Fprintln(output, "Listening on", listener.Addr())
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
