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

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon"
)

func runNative(ctx context.Context, args []string, out, stderr io.Writer) (err error) {
	flags := flag.NewFlagSet("v2-shadow", flag.ContinueOnError)
	flags.SetOutput(stderr)
	root := flags.String("root", "", "private bootstrapped packed native root")
	input := flags.String("apply", "", "apply one JSON Lines archive batch from a regular file before readiness")
	listen := flags.String("listen", "", "explicit native Graphite TCP address (plaintext is at-least-once, as in classic Graphite)")
	ackKey := flags.String("ack-key-file", "", "raw 32–4096 byte key for acknowledged intake frames")
	whisper := flags.String("whisper", "", "compare a quiesced classic Whisper directory to the native root")
	now := flags.Int64("now", 0, "Unix time defining retention windows for -whisper")
	catchUp := flags.String("catch-up", "", "resume the mirror from a checkpoint-anchored JSON Lines replay")
	checkpoint := flags.Bool("checkpoint", false, "recover and print the durable classic shadow prefix")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if *root == "" || flags.NArg() != 0 {
		return errors.New("usage: v2-shadow -root DIR [-apply FILE | -listen ADDRESS [-ack-key-file FILE] | -whisper DIR -now UNIX | -catch-up FILE | -checkpoint]")
	}

	if *listen == "" && *ackKey != "" || *listen != "" && *input != "" {
		return errors.New("ack-key-file requires listen, and listen and apply are mutually exclusive")
	}
	offline := 0
	for _, enabled := range []bool{*whisper != "", *catchUp != "", *checkpoint} {
		if enabled {
			offline++
		}
	}
	if offline > 1 || offline != 0 && (*listen != "" || *input != "") || *now != 0 && *whisper == "" {
		return errors.New("select one native owner or offline shadow operation")
	}
	if *whisper != "" {
		return runParity(ctx, *root, *whisper, *now, out)
	}
	if offline != 0 {
		return runReplay(ctx, *root, *catchUp, out)
	}

	var key []byte
	if *ackKey != "" {
		key, err = readAckKey(*ackKey)
		if err != nil {
			return err
		}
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
	if *listen != "" {
		server, err := store.Listen(ctx, *listen, key)
		if err != nil {
			return err
		}
		if _, err := fmt.Fprintf(out, "native intake listening on %s\n", server.Addr()); err != nil {
			return err
		}
		if _, err := fmt.Fprintln(out, "native owner ready"); err != nil {
			return err
		}
		select {
		case <-ctx.Done():
		case <-server.Done():
		}
		err = server.Close()
		stats := server.Stats()
		_, outputErr := fmt.Fprintf(out, "native intake stopped applied=%d rejected=%d parse_errors=%d partial_lines=%d retries=%d\n",
			stats.Applied, stats.Rejected, stats.ParseErrors, stats.PartialLines, stats.Retries)
		return errors.Join(err, outputErr)
	}
	if _, err := fmt.Fprintln(out, "native owner ready"); err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}

func readAckKey(path string) (key []byte, err error) {
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return nil, err
	}
	defer func() { err = errors.Join(err, file.Close()) }()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("native intake key must be a regular file")
	}
	key, err = io.ReadAll(io.LimitReader(file, 4097))
	if err == nil && (len(key) < 32 || len(key) > 4096) {
		return nil, errors.New("native intake key must contain 32–4096 bytes")
	}
	return key, err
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

func nativeMain() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := runNative(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
