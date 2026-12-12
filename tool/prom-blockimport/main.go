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
		fmt.Fprintln(stderr, "       prom-blockimport import -tenant TENANT -root STORE_ROOT [-batch-series N] [-part-bytes N] [-prepare-index-images] [-skip-index-images] [-build-sparse-index] [-compact-source-data=false] BLOCK_DIR")
		fmt.Fprintln(stderr, "       prom-blockimport import -tenant TENANT -dest PART_DIR [-compact-source-data=false] BLOCK_DIR")
		fmt.Fprintln(stderr, "       prom-blockimport select -tenant TENANT -start MS -end MS [-match NAME=VALUE] PART_DIR DESCRIPTOR_SHA256 [...]")
		fmt.Fprintln(stderr, "       prom-blockimport select -tenant TENANT -start MS -end MS [-match NAME=VALUE] -inventory INVENTORY_DIR")
		fmt.Fprintln(stderr, "       prom-blockimport prepare-indexes -inventory INVENTORY_DIR -output IMAGE_DIR")
		fmt.Fprintln(stderr, "       prom-blockimport verify-indexes -inventory INVENTORY_DIR -receipt-dir RECEIPT_DIR [-image-dir IMAGE_DIR]")
		fmt.Fprintln(stderr, "       prom-blockimport prepare-sparse-indexes -inventory INVENTORY_DIR")
		fmt.Fprintln(stderr, "       prom-blockimport export-s3 -inventory INVENTORY_DIR -dest OUTPUT_DIR -shard NAME")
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
	if len(args) > 0 {
		switch args[0] {
		case "select":
			return runSelect(ctx, args[1:], out, stderr)
		case "prepare-sparse-indexes":
			return runPrepareSparseIndexes(ctx, args[1:], out, stderr)
		case "prepare-indexes":
			return runPrepareIndexes(ctx, args[1:], out, stderr)
		case "verify-indexes":
			return runVerifyIndexes(ctx, args[1:], out, stderr)
		case "export-s3":
			return runExportS3(ctx, args[1:], out, stderr)
		}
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
	var dest, root string
	var batchSeries int
	var partBytes uint64
	var prepareIndexes, skipIndexes, buildSparse, compactSourceData bool
	if command == "import" {
		flags.StringVar(&dest, "dest", "", "New single-part directory")
		flags.StringVar(&root, "root", "", "Store root for a resumable batch import")
		flags.IntVar(&batchSeries, "batch-series", prompart.DefaultBatchSeries, "Maximum source series per batch")
		flags.Uint64Var(&partBytes, "part-bytes", prompart.DefaultPartBytes, "Maximum sealed bytes per part")
		flags.BoolVar(&prepareIndexes, "prepare-index-images", false, "Prepare mmap images and verification receipts before publishing parts")
		flags.BoolVar(&buildSparse, "build-sparse-index", false, "Prepare authenticated sparse directories before publishing parts")
		flags.BoolVar(&compactSourceData, "compact-source-data", true, "Use compact framing for new imports (omitted preserves existing batch formats)")
		flags.BoolVar(&skipIndexes, "skip-index-images", false, "Skip preparation even when -prepare-index-images was set")
	}
	if err := flags.Parse(args[1:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	dir := flags.Arg(0)
	var batchOptionSet bool
	format := prompart.SourceDataDefault
	flags.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "batch-series", "part-bytes", "prepare-index-images", "skip-index-images", "build-sparse-index":
			batchOptionSet = true
		case "compact-source-data":
			format = prompart.SourceDataLegacy
			if compactSourceData {
				format = prompart.SourceDataCompact
			}
		}
	})
	badImport := command == "import" && ((root == "") == (dest == "") ||
		root == "" && batchOptionSet || batchSeries <= 0 || partBytes == 0)
	if *tenant == "" || flags.NArg() != 1 || dir == "" || badImport {
		flags.Usage()
		return 2
	}
	var report any
	var err error
	switch command {
	case "verify":
		report, err = prompart.VerifySourceBlock(ctx, dir, *tenant)
	case "import":
		if root == "" {
			report, err = prompart.ImportBlockWithFormat(ctx, dir, *tenant, dest, format)
		} else {
			report, err = prompart.ImportBatch(ctx, prompart.BatchImportOptions{
				Source: dir, Tenant: *tenant, Root: root, BatchSeries: batchSeries, PartBytes: partBytes,
				PrepareIndexImages: prepareIndexes && !skipIndexes,
				BuildSparseIndex:   buildSparse,
				SourceDataFormat:   format,
			})
		}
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

func runPrepareIndexes(ctx context.Context, args []string, out, stderr io.Writer) int {
	flags := flag.NewFlagSet("prepare-indexes", flag.ContinueOnError)
	flags.SetOutput(stderr)
	inventory := flags.String("inventory", "", "Sealed inventory directory or import root (required)")
	output := flags.String("output", "", "Existing directory for local index images (required)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 || *inventory == "" || *output == "" {
		flags.Usage()
		return 2
	}
	n, err := prompart.PrepareIndexImages(ctx, *inventory, *output)
	if err != nil {
		fmt.Fprintf(stderr, "prepare-indexes after %d parts: %v\n", n, err)
		return 1
	}
	if _, err := fmt.Fprintf(out, "Prepared %d index images\n", n); err != nil {
		fmt.Fprintf(stderr, "write prepare-indexes report: %v\n", err)
		return 1
	}
	return 0
}

func runVerifyIndexes(ctx context.Context, args []string, out, stderr io.Writer) int {
	flags := flag.NewFlagSet("verify-indexes", flag.ContinueOnError)
	flags.SetOutput(stderr)
	inventory := flags.String("inventory", "", "Sealed inventory directory or import root (required)")
	var options prompart.ReaderOptions
	options.UseImportedIndexes = true
	flags.StringVar(&options.IndexReceiptDir, "receipt-dir", "", "Existing absolute directory outside the inventory (required)")
	flags.StringVar(&options.MmapIndexDir, "image-dir", "", "Absolute fallback directory for separately prepared images")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 || *inventory == "" || options.IndexReceiptDir == "" {
		flags.Usage()
		return 2
	}
	if err := options.Validate(); err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	report, err := prompart.VerifyImportedIndexes(ctx, *inventory, options)
	if err != nil {
		fmt.Fprintf(stderr, "verify-indexes after %d parts: %v\n", report.Parts, err)
		return 1
	}
	if err := json.NewEncoder(out).Encode(report); err != nil {
		fmt.Fprintf(stderr, "write verify-indexes report: %v\n", err)
		return 1
	}
	return 0
}

func runPrepareSparseIndexes(ctx context.Context, args []string, out, stderr io.Writer) int {
	flags := flag.NewFlagSet("prepare-sparse-indexes", flag.ContinueOnError)
	flags.SetOutput(stderr)
	inventory := flags.String("inventory", "", "Writable offline sealed inventory directory or import root (required)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 || *inventory == "" {
		flags.Usage()
		return 2
	}
	n, err := prompart.PrepareSparseIndexes(ctx, *inventory)
	if err != nil {
		fmt.Fprintf(stderr, "prepare-sparse-indexes after %d parts: %v\n", n, err)
		return 1
	}
	if _, err := fmt.Fprintf(out, "Prepared %d sparse indexes\n", n); err != nil {
		fmt.Fprintf(stderr, "write prepare-sparse-indexes report: %v\n", err)
		return 1
	}
	return 0
}

func runExportS3(ctx context.Context, args []string, out, stderr io.Writer) int {
	flags := flag.NewFlagSet("export-s3", flag.ContinueOnError)
	flags.SetOutput(stderr)
	inventory := flags.String("inventory", "", "Completed block inventory directory (required)")
	dest := flags.String("dest", "", "New directory for the publication tree (required)")
	shard := flags.String("shard", "", "Publication name to use in S3 keys (required)")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if flags.NArg() != 0 || *inventory == "" || *dest == "" || *shard == "" {
		flags.Usage()
		return 2
	}
	pin, err := prompart.ExportS3Publication(ctx, *inventory, *dest, *shard)
	if err != nil {
		fmt.Fprintf(stderr, "export-s3: %v\n", err)
		return 1
	}
	if _, err := fmt.Fprintln(out, pin); err != nil {
		fmt.Fprintf(stderr, "write manifest pin: %v\n", err)
		return 1
	}
	return 0
}
