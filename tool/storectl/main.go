package main

import (
	"errors"
	"flag"
	"fmt"
	"os"
	"runtime/debug"

	"github.com/go-graphite/go-carbon/internal/downsize"
	"github.com/go-graphite/go-carbon/internal/mergepass"
	"github.com/go-graphite/go-carbon/internal/storeinspect"
)

// BuildVersion may be set by release builds; source builds use Go's VCS stamp.
var BuildVersion string

func version() string {
	if BuildVersion != "" {
		return BuildVersion
	}
	if info, ok := debug.ReadBuildInfo(); ok {
		revision := ""
		dirty := false
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" {
				revision = setting.Value
			}
			if setting.Key == "vcs.modified" {
				dirty = setting.Value == "true"
			}
		}
		if revision != "" {
			if dirty {
				revision += "-dirty"
			}
			return revision
		}
	}
	return "devel"
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "--version" {
		fmt.Println("storectl", version())
		return
	}
	if err := run(os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, err)
		if errors.Is(err, downsize.ErrSyncQuarantined) {
			os.Exit(3)
		}
		if errors.Is(err, downsize.ErrSyncNotReady) {
			os.Exit(2)
		}
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) > 0 {
		switch args[0] {
		case "inspect":
			return storeinspect.Main(args[1:], os.Stdout)
		case "serve-readonly":
			return serveReadOnly(args[1:])
		case "maintain":
			return maintain(args[1:])
		case "inventory":
			return inventoryMain(args[1:])
		case "clone":
			return cloneMain(args[1:])
		case "rate":
			// A control write, not a sync: never publish progress metrics for it.
			return downsize.SyncRateMain(args[1:], os.Stdout)
		case "merge":
			return mergepass.Main(args[1:])
		}
	}
	return downsize.MainWithMetrics(args, version())
}
