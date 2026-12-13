// promruler serves the ruler configuration API or evaluates one tenant's rules.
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
	const usage = "promruler config (-bucket-dir DIR | -bucket NAME) [-listen 127.0.0.1:PORT]\n       " + evaluateUsage
	if len(args) == 1 && (args[0] == "-h" || args[0] == "--help") {
		fmt.Fprintln(output, "Usage:", usage)
		return nil
	}
	if len(args) > 0 && args[0] == "evaluate" {
		return evaluate(ctx, args[1:], output)
	}
	if len(args) == 0 || args[0] != "config" {
		return errors.New("usage: " + usage)
	}

	flags := flag.NewFlagSet("promruler config", flag.ContinueOnError)
	flags.SetOutput(output)
	dir := flags.String("bucket-dir", "", "filesystem ruler bucket directory")
	var s3Config s3Flags
	s3Config.bind(flags)
	listen := flags.String("listen", "127.0.0.1:8080", "loopback address and port")
	opts := rulesapi.Options{}
	grants := bindRuleFederation(flags, &opts.RuleFederation, "allow authorized source_tenants in YAML groups")
	flags.BoolVar(&opts.RequestFederation, "request-federation", false, "enable federated request validation")
	flags.BoolVar(&opts.RequestFederation, "tenant-federation", false, "enable federated request validation")
	flags.IntVar(&opts.MaxRequestTenants, "max-request-tenants", 0, "maximum tenant IDs in a federated request (0 disables this limit)")
	limits := flags.String("limits-file", "", "YAML file of limits keyed by tenant")
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("config accepts no positional arguments")
	}
	if err := s3Config.validate("config", *dir); err != nil {
		return err
	}
	address, err := netip.ParseAddrPort(*listen)
	if err != nil || !address.Addr().IsLoopback() {
		return fmt.Errorf("-listen must be a loopback IP address and port, got %q", *listen)
	}
	if opts.MaxRequestTenants < 0 {
		return errors.New("-max-request-tenants must be nonnegative")
	}
	opts.FederationGrants, err = loadFederationGrants(opts.RuleFederation, *grants)
	if err != nil {
		return fmt.Errorf("load rule federation grants: %w", err)
	}
	if *limits != "" {
		opts.Limits, err = loadLimits(*limits)
		if err != nil {
			return fmt.Errorf("load limits: %w", err)
		}
	}

	var bucket interface {
		rulestore.Bucket
		io.Closer
	}
	if *dir != "" {
		if err := os.MkdirAll(*dir, 0o750); err != nil {
			return err
		}
		bucket, err = rulestore.OpenFilesystem(*dir)
	} else {
		bucket, err = s3Config.open(ctx)
	}
	if err != nil {
		return err
	}
	defer bucket.Close()
	listener, err := net.Listen("tcp", address.String())
	if err != nil {
		return err
	}
	defer listener.Close()

	handler := rulesapi.New(rulestore.Store{Bucket: bucket}, opts)
	if s3Config.bucket != "" {
		// Cap the full request as well as individual S3 operations. A list
		// can load several objects and namespace deletion issues several calls.
		configHandler := handler
		handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
			defer cancel()
			configHandler.ServeHTTP(w, r.WithContext(ctx))
		})
	}
	server := &http.Server{
		Handler:           handler,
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
