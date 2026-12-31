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

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2convert"
)

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("v2convert", flag.ContinueOnError)
	checkpoint := flags.String("checkpoint", "", "owned offline native checkpoint directory")
	dest := flags.String("dest", "", "absent or empty destination directory")
	dictionary := flags.String("dictionary", "", "optional persistent name dictionary directory")
	keyPolicy := flags.String("key-policy", "", "optional native key policy: packed")
	layout := flags.String("part-layout", v2convert.SingletonLayout, "sealed part layout: singleton or dense")
	planPath := flags.String("plan", "", "version 1 checkpoint inventory and conversion plan JSON")
	maxBytes := flags.Int64("max-row-bytes", 512<<20, "maximum bytes charged to materialized rows")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *checkpoint == "" || *dest == "" || *planPath == "" || flags.NArg() != 0 {
		return errors.New("usage: v2convert -checkpoint DIR -dest DIR -plan FILE [-dictionary DIR] [-part-layout singleton|dense] [-key-policy packed] [-max-row-bytes N]")
	}
	f, err := os.Open(*planPath)
	if err != nil {
		return err
	}
	defer f.Close()
	decoder := json.NewDecoder(f)
	decoder.DisallowUnknownFields()
	var plan v2convert.Plan
	if err := decoder.Decode(&plan); err != nil {
		return fmt.Errorf("decode conversion plan: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("trailing data after conversion plan")
	}
	_, err = v2convert.ConvertWithKeyPolicy(ctx, *checkpoint, *dest, *dictionary, *layout, *keyPolicy, plan, *maxBytes)
	return err
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx, os.Args[1:])
	stop()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
