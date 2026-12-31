package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon"
)

func verifyPrometheusCheckpoint(args []string) error {
	flags := flag.NewFlagSet("verify-checkpoint", flag.ContinueOnError)
	root := flags.String("root", "", "stopped writable Prometheus owner root")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || !filepath.IsAbs(*root) {
		return errors.New("usage: storectl verify-checkpoint -root /absolute/path")
	}
	report, err := v2daemon.VerifyPrometheusCheckpoint(context.Background(), *root)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(report)
}
