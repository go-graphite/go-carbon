// Package storeinspect reads immutable SSTs or the daemon's read APIs. It never
// opens a Pebble database, acquires LOCK, pins files, or writes store paths.
package storeinspect

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
)

func Main(args []string, out io.Writer) error {
	if len(args) == 0 {
		return errors.New("usage: storectl inspect ids|names|bytes|disk|compare-names|compare-bytes [flags]")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	switch args[0] {
	case "ids", "names":
		return scanMain(ctx, args[0], args[1:], out)
	case "disk":
		return diskMain(ctx, args[1:], out)
	case "compare-names", "compare-bytes":
		return compareMain(ctx, args[0], args[1:], out)
	case "bytes":
		return bytesMain(ctx, args[1:], out)
	case "-h", "--help":
		_, err := fmt.Fprintln(out, "usage: storectl inspect ids|names|bytes|disk|compare-names|compare-bytes [flags]; immutable SST estimates are not a live snapshot")
		return errors.Join(flag.ErrHelp, err)
	default:
		return fmt.Errorf("unknown inspect command %q", args[0])
	}
}
