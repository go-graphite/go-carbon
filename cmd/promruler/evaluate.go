package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/netip"
	"time"

	"github.com/go-graphite/go-carbon/internal/promruler/rulelease"
	"github.com/go-graphite/go-carbon/internal/promruler/ruler"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestate"
	"github.com/go-graphite/go-carbon/internal/promruler/rulestore"
)

const evaluateUsage = "promruler evaluate (-bucket-dir DIR | -bucket NAME) -tenant T -query-url URL -write-url URL [-read-url URL] [-notification-config FILE] [-rule-federation [-rule-federation-grants FILE]] [-tenant-federation] [-ownership local -ownership-dir DIR | -ownership s3 -ownership-ttl DURATION -ownership-max-clock-skew DURATION] [-owner-routing -owner-routing-url URL] [-listen 127.0.0.1:PORT]"

func evaluate(ctx context.Context, args []string, output io.Writer) error {
	flags := flag.NewFlagSet("promruler evaluate", flag.ContinueOnError)
	flags.SetOutput(output)
	flags.Usage = func() {
		fmt.Fprintln(output, evaluateUsage)
		fmt.Fprintln(output, "Runs one replica for one tenant. Supports scalar and float-vector query results. Native histograms require protobuf.")
		fmt.Fprintln(output, "Set -read-url to restore alert state from the owner tenant and -notification-config to send notifications. Enable -rule-federation to query authorized source tenants through the frontend.")
		flags.PrintDefaults()
	}
	notification := bindNotifications(flags)
	ownership := bindOwnership(flags)
	var s3Config s3Flags
	s3Config.bind(flags)
	dir := flags.String("bucket-dir", "", "existing filesystem ruler bucket directory")
	listen := flags.String("listen", "127.0.0.1:8080", "loopback address and port for runtime reads")
	ownerRouting := flags.Bool("owner-routing", false, "serve fleet-wide runtime reads with S3 ownership")
	ownerURL := flags.String("owner-routing-url", "", "per-replica origin for authenticated runtime reads (HTTPS or loopback HTTP)")
	opts := ruler.Options{Logger: slog.New(slog.NewTextHandler(output, nil))}
	flags.StringVar(&opts.Tenant, "tenant", "", "owner tenant ID used for rule storage, ordinary queries, restores and writes")
	grants := bindRuleFederation(flags, &opts.RuleFederation, "evaluate authorized federated groups through the query frontend")
	flags.BoolVar(&opts.TenantFederation, "tenant-federation", false, "enable federated request validation on the runtime API")
	flags.IntVar(&opts.MaxRequestTenants, "max-request-tenants", 0, "maximum tenant IDs in a federated runtime request (0 disables this limit)")
	flags.StringVar(&opts.QueryURL, "query-url", "", "full Prometheus instant-query URL, for example https://reader.example/api/v1/query")
	flags.StringVar(&opts.QueryResultFormat, "query-result-format", "json", "instant-query result format: json or protobuf (requires a capability probe)")
	flags.StringVar(&opts.WriteURL, "write-url", "", "full Prometheus remote-write URL, for example https://writer.example/api/v1/push")
	flags.StringVar(&opts.WriteBearerTokenFile, "write-bearer-token-file", "", "bearer token file for the write endpoint")
	flags.BoolVar(&opts.WriteRulerGenerations, "write-ruler-generations", false, "stamp writeback for an owner configured with ruler generation admission")
	flags.StringVar(&opts.ReadURL, "read-url", "", "full Prometheus remote-read URL for the owner's ALERTS_FOR_STATE samples")
	flags.DurationVar(&opts.ForOutageTolerance, "for-outage-tolerance", rulestate.DefaultOutageTolerance, "maximum outage lookback for alert state recovery")
	flags.DurationVar(&opts.ForGracePeriod, "for-grace-period", rulestate.DefaultGracePeriod, "minimum pending time after recovery and minimum for duration eligible for recovery")
	flags.DurationVar(&opts.ResendDelay, "resend-delay", rulestate.DefaultResendDelay, "minimum interval between repeated sends in the rule engine")
	flags.IntVar(&opts.WriteBatchSamples, "write-batch-samples", ruler.DefaultWriteBatchSamples, "maximum samples per remote-write request (0 disables the sample limit)")
	flags.IntVar(&opts.WriteBatchBytes, "write-batch-bytes", ruler.DefaultWriteBatchBytes, "maximum protobuf and Snappy bytes per remote-write request")
	flags.StringVar(&opts.RulePath, "rule-path", "data-ruler", "logical Mimir rule path used to match the scheduling hash")
	flags.DurationVar(&opts.Interval, "evaluation-interval", time.Minute, "evaluation interval for groups without an interval")
	flags.DurationVar(&opts.QueryOffset, "query-offset", time.Minute, "default query offset for groups without an offset")
	flags.DurationVar(&opts.PollInterval, "poll-interval", time.Minute, "rule bucket refresh interval")
	flags.DurationVar(&opts.Timeout, "request-timeout", 30*time.Second, "query, write, restore and bucket refresh timeout")

	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("evaluate accepts no positional arguments")
	}
	if opts.WriteBatchSamples < 0 || opts.WriteBatchBytes <= 0 {
		return errors.New("-write-batch-samples must be nonnegative and -write-batch-bytes must be positive")
	}
	if err := s3Config.validate("evaluate", *dir); err != nil {
		return err
	}
	var err error
	opts.Notification, err = notification.load()
	if err != nil {
		return err
	}
	address, err := netip.ParseAddrPort(*listen)
	if err != nil || !address.Addr().IsLoopback() {
		return fmt.Errorf("-listen must be a loopback IP address and port, got %q", *listen)
	}
	if opts.MaxRequestTenants < 0 {
		return errors.New("-max-request-tenants must be nonnegative")
	}
	if *ownerRouting != (*ownerURL != "") || (*ownerRouting && ownership.mode != "s3") {
		return errors.New("-owner-routing requires -owner-routing-url and -ownership s3")
	}
	opts.OwnerRoutingURL = *ownerURL
	opts.FederationGrants, err = loadFederationGrants(opts.RuleFederation, *grants)
	if err != nil {
		return fmt.Errorf("load rule federation grants: %w", err)
	}
	if ownership.mode == "s3" {
		if err := ownership.validateS3(flags, s3Config.bucket, &opts); err != nil {
			return err
		}
	} else {
		if hasFlag(flags, "ownership-max-clock-skew") {
			return errors.New("-ownership-max-clock-skew requires -ownership s3")
		}
		if err := ownership.configure(&opts); err != nil {
			return err
		}
	}
	var bucket interface {
		rulestore.Bucket
		io.Closer
	}
	switch {
	case *dir != "":
		bucket, err = rulestore.OpenFilesystem(*dir)
	case ownership.mode == "s3":
		client, clientErr := s3Config.client(ctx)
		if clientErr != nil {
			return clientErr
		}
		opts.Ownership, err = rulelease.OpenS3(client, s3Config.bucket, s3Config.prefix, opts.Tenant, ownership.ttl, ownership.skew)
		if err != nil {
			return err
		}
		bucket, err = rulestore.OpenS3(client, s3Config.bucket, s3Config.prefix, s3Config.cache)
	default:
		bucket, err = s3Config.open(ctx)
	}
	if err != nil {
		return err
	}
	defer bucket.Close()

	opts.Store = rulestore.Store{Bucket: bucket}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	evaluator, err := ruler.New(ctx, opts)
	if err != nil {
		return err
	}
	defer evaluator.Close()

	listener, err := net.Listen("tcp", address.String())
	if err != nil {
		return err
	}
	defer listener.Close()
	if err := evaluator.Refresh(ctx); err != nil {
		return fmt.Errorf("load initial rule configuration: %w", err)
	}

	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		evaluator.Poll()
	}()
	defer func() {
		cancel()
		<-pollDone
	}()
	server := &http.Server{
		Handler: evaluator.Handler(), ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 30 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: time.Minute,
	}
	fmt.Fprintln(output, "Listening on", listener.Addr())
	stopped := make(chan error, 1)
	go func() { stopped <- server.Serve(listener) }()
	select {
	case err := <-stopped:
		return err
	case <-ctx.Done():
		shutdown, stop := context.WithTimeout(context.Background(), 5*time.Second)
		defer stop()
		if err := server.Shutdown(shutdown); err != nil {
			return errors.Join(err, server.Close())
		}
		<-stopped
		return nil
	}
}
