package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/prometheus/prometheus/model/labels"
)

func runSelect(ctx context.Context, args []string, out, stderr io.Writer) int {
	flags := flag.NewFlagSet("select", flag.ContinueOnError)
	flags.SetOutput(stderr)
	tenant := flags.String("tenant", "", "Tenant assigned at import")
	start := flags.String("start", "", "Inclusive start in milliseconds")
	end := flags.String("end", "", "Inclusive end in milliseconds")
	inventory := flags.String("inventory", "", "Committed imported block directory")
	var matchers []*labels.Matcher
	flags.Func("match", "Exact label matcher NAME=VALUE (repeatable)", func(arg string) error {
		name, value, ok := strings.Cut(arg, "=")
		if !ok || name == "" {
			return errors.New("match must be NAME=VALUE")
		}
		m, err := labels.NewMatcher(labels.MatchEqual, name, value)
		if err == nil {
			matchers = append(matchers, m)
		}
		return err
	})
	flags.Usage = func() {
		fmt.Fprintln(stderr, "Usage: prom-blockimport select -tenant TENANT -start MS -end MS [-match NAME=VALUE] PART_DIR DESCRIPTOR_SHA256 [...]")
		fmt.Fprintln(stderr, "       prom-blockimport select -tenant TENANT -start MS -end MS [-match NAME=VALUE] -inventory INVENTORY_DIR")
		flags.PrintDefaults()
	}
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	mint, startErr := strconv.ParseInt(*start, 10, 64)
	maxt, endErr := strconv.ParseInt(*end, 10, 64)
	n := flags.NArg()
	badSource := *inventory == "" && (n == 0 || n%2 != 0) || *inventory != "" && n != 0
	if *tenant == "" || startErr != nil || endErr != nil || mint > maxt || badSource {
		flags.Usage()
		return 2
	}
	var result []prompart.RawSeries
	var err error
	if *inventory != "" {
		result, err = prompart.SelectInventory(ctx, *inventory, *tenant, mint, maxt, matchers...)
	} else {
		parts := make([]prompart.ImportedPart, 0, n/2)
		dirs := flags.Args()
		for i := 0; i < len(dirs); i += 2 {
			digest, err := hex.DecodeString(dirs[i+1])
			if dirs[i] == "" || err != nil || len(digest) != sha256.Size {
				fmt.Fprintln(stderr, "select requires a directory and SHA-256 digest for every part")
				return 2
			}
			parts = append(parts, prompart.ImportedPart{Dir: dirs[i], Digest: v2part.Digest(digest)})
		}
		result, err = prompart.SelectImported(ctx, parts, *tenant, mint, maxt, matchers...)
	}
	if err == nil {
		err = json.NewEncoder(out).Encode(result)
	}
	if err != nil {
		fmt.Fprintf(stderr, "select: %v\n", err)
		return 1
	}
	return 0
}
