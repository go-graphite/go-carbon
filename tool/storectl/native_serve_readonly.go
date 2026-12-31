package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"math"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-graphite/go-carbon/carbonserver"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon/moveadmin"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2read"
)

func serveNativeReadOnly(args []string) error {
	flags := flag.NewFlagSet("native serve-readonly", flag.ContinueOnError)
	root := flags.String("root", "", "packed offline native owner root")
	listen := flags.String("listen", "127.0.0.1:0", "loopback HTTP listen address")
	retirable := flags.Bool("retirable", false, "follow source retirement for this offline archive")
	findOrder := flags.String("find-order", "trie", "Find path matching and order (trie or trigram)")
	asOf := flags.Int64("as-of", 0, "archive selection clock (Unix seconds, 0 uses wall clock)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *root == "" || *asOf < 0 || *asOf > math.MaxInt32 {
		return errors.New("usage: storectl native serve-readonly -root DIR [-listen LOOPBACK:PORT] [-as-of UNIX] [-find-order trie|trigram] [-retirable]")
	}
	if *findOrder != "trie" && *findOrder != "trigram" {
		return errors.New("native Find order must be trie or trigram")
	}
	host, _, err := net.SplitHostPort(*listen)
	if err != nil || !net.ParseIP(host).IsLoopback() {
		return errors.New("native read-only listener requires a numeric loopback address")
	}
	var now func() time.Time
	if *asOf != 0 {
		now = func() time.Time { return time.Unix(*asOf, 0) }
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	trie := *findOrder == "trie"
	if *retirable {
		return runRetirableNativeReadOnly(ctx, *root, *listen, now, trie)
	}
	return runNativeReadOnly(ctx, *root, *listen, now, trie)
}

func runNativeReadOnly(ctx context.Context, root, address string, now func() time.Time, trieFind bool) (err error) {
	root, err = moveadmin.ReadGraphiteRoot(root)
	if err != nil {
		return err
	}
	owner, err := v2core.OpenReadOnly(ctx, root)
	if err != nil {
		return fmt.Errorf("snapshot: %w", err)
	}
	defer func() { err = errors.Join(err, owner.Close()) }()
	reader, err := v2read.New(ctx, owner)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, reader.Close()) }()

	return serveNativeHandler(ctx, address, carbonserver.NewNativeReadHandler(reader, now, trieFind))
}

func runRetirableNativeReadOnly(ctx context.Context, root, address string, now func() time.Time, trieFind bool) (err error) {
	handler, err := openRetirableGraphite(ctx, root, now, trieFind)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, handler.Close()) }()
	return serveNativeHandler(ctx, address, handler)
}

func serveNativeHandler(ctx context.Context, address string, handler http.Handler) error {
	var config net.ListenConfig
	listener, err := config.Listen(ctx, "tcp", address)
	if err != nil {
		return err
	}
	srv := &http.Server{
		Handler: handler,
		BaseContext: func(net.Listener) context.Context {
			return ctx
		},
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       30 * time.Second,
	}
	fmt.Fprintf(os.Stderr, "storectl native read-only listening on %s\n", listener.Addr())
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		err := srv.Shutdown(shutdown)
		if err != nil {
			err = errors.Join(err, srv.Close())
		}
		if serveErr := <-done; !errors.Is(serveErr, http.ErrServerClosed) {
			err = errors.Join(err, serveErr)
		}
		return err
	}
}
