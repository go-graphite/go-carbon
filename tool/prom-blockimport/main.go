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
		fmt.Fprintln(stderr, "       prom-blockimport import -tenant TENANT -dest PART_DIR BLOCK_DIR")
		fmt.Fprintln(stderr, "       prom-blockimport select -tenant TENANT -start MS -end MS [-match NAME=VALUE] PART_DIR DESCRIPTOR_SHA256 [...]")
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
	if len(args) > 0 && args[0] == "select" {
		return runSelect(ctx, args[1:], out, stderr)
	}
	if len(args) == 0 || (args[0] != "verify" && args[0] != "import") {
		usage()
		return 2
	}
	command := args[0]
	flags := flag.NewFlagSet(command, flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.Usage = func() {
		usage()
		flags.PrintDefaults()
	}
	tenant := flags.String("tenant", "", "Tenant to assign to block series (required)")
	var dest string
	if command == "import" {
		flags.StringVar(&dest, "dest", "", "New local part directory (required)")
	}
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	dir := flags.Arg(0)
	if *tenant == "" || flags.NArg() != 1 || dir == "" || (command == "import" && dest == "") {
		flags.Usage()
		return 2
	}
	var report any
	var err error
	switch command {
	case "verify":
		report, err = prompart.VerifySourceBlock(ctx, dir, *tenant)
	case "import":
		report, err = prompart.ImportBlock(ctx, dir, *tenant, dest)
	}
	if err != nil {
		fmt.Fprintf(stderr, "%s %q for tenant %q: %v\n", command, dir, *tenant, err)
		return 1
	}
	if err := json.NewEncoder(out).Encode(report); err != nil {
		fmt.Fprintf(stderr, "write %s report: %v\n", command, err)
		return 1
	}
	return 0
}
