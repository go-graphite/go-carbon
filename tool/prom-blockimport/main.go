package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/go-graphite/go-carbon/internal/prompart"
)

var BuildVersion = "(development version)"

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, out, stderr io.Writer) int {
	usage := func() {
		fmt.Fprintln(stderr, "Usage: prom-blockimport verify -tenant TENANT BLOCK_DIR")
		fmt.Fprintln(stderr, "       prom-blockimport -version")
	}
	if len(args) == 1 {
		switch args[0] {
		case "-version":
			fmt.Fprintln(out, BuildVersion)
			return 0
		case "-h", "-help", "--help":
			usage()
			return 0
		}
	}
	if len(args) == 0 || args[0] != "verify" {
		usage()
		return 2
	}
	flags := flag.NewFlagSet("verify", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.Usage = func() {
		usage()
		flags.PrintDefaults()
	}
	tenant := flags.String("tenant", "", "Tenant to assign to block series (required)")
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	dir := flags.Arg(0)
	if *tenant == "" || flags.NArg() != 1 || dir == "" {
		flags.Usage()
		return 2
	}
	report, err := prompart.VerifySourceBlock(ctx, dir, *tenant)
	if err != nil {
		fmt.Fprintf(stderr, "verify %q for tenant %q: %v\n", dir, *tenant, err)
		return 1
	}
	if err := json.NewEncoder(out).Encode(report); err != nil {
		fmt.Fprintf(stderr, "write verification report: %v\n", err)
		return 1
	}
	return 0
}
