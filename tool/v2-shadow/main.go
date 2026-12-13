// Command v2-shadow runs the owner of a private native archive.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"

	"github.com/go-graphite/go-carbon/internal/v2daemon"
)

func run(ctx context.Context, args []string, out, stderr io.Writer) (err error) {
	flags := flag.NewFlagSet("v2-shadow", flag.ContinueOnError)
	flags.SetOutput(stderr)
	root := flags.String("root", "", "private bootstrapped packed native root")
	input := flags.String("apply", "", "apply one JSON Lines archive batch from a regular file before readiness")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *root == "" || flags.NArg() != 0 {
		return errors.New("usage: v2-shadow -root DIR [-apply FILE]")
	}

	store, err := v2daemon.Open(ctx, *root)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, store.Close()) }()
	if *input != "" {
		if err := applyFile(ctx, store, *input); err != nil {
			return err
		}
	}
	if _, err := fmt.Fprintln(out, "native owner ready"); err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}

func applyFile(ctx context.Context, store *v2daemon.Store, path string) (err error) {
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return errors.New("native application input must be a regular file")
	}
	_, err = store.Apply(ctx, v2daemon.ReadApplication(file))
	return err
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdout, os.Stderr); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
