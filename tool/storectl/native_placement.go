package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2placement"
)

func placementMain(args []string, out io.Writer) error {
	const usage = "usage: storectl placement derive|inspect|inventory [flags]"
	if len(args) == 0 {
		return errors.New(usage)
	}
	switch args[0] {
	case "derive":
		return derivePlacement(args[1:], out)
	case "inspect":
		return inspectPlacement(args[1:], out)
	case "inventory":
		return inventoryPlacement(context.Background(), args[1:], out)
	case "-h", "-help", "--help":
		fmt.Fprintln(os.Stderr, usage)
		return flag.ErrHelp
	default:
		return fmt.Errorf("unknown placement action %q; %s", args[0], usage)
	}
}

func derivePlacement(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("placement derive", flag.ContinueOnError)
	path := flags.String("spec", "", "bootstrap placement JSON")
	digest := flags.Bool("digest-only", false, "print the derived map digest")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *path == "" {
		return errors.New("usage: storectl placement derive --spec FILE [--digest-only]")
	}
	doc, err := readPlacementFile(*path, v2placement.Derive)
	if err != nil {
		return err
	}
	if *digest {
		_, err := fmt.Fprintln(out, doc.Digest())
		return err
	}
	return json.NewEncoder(out).Encode(doc)
}

type placementFlags struct {
	mapPath, replica, namespace, digest string
}

func (p *placementFlags) bind(flags *flag.FlagSet) {
	flags.StringVar(&p.mapPath, "map", "", "placement map JSON")
	flags.StringVar(&p.replica, "replica", "", "expected replica domain")
	flags.StringVar(&p.namespace, "namespace", "", "expected routing namespace")
	flags.StringVar(&p.digest, "expect-digest", "", "expected placement map digest")
}

func (p placementFlags) open() (v2placement.Document, error) {
	if p.mapPath == "" || p.replica == "" || p.namespace == "" || p.digest == "" {
		return v2placement.Document{}, errors.New("placement requires --map, --replica, --namespace and --expect-digest")
	}
	doc, err := readPlacementFile(p.mapPath, v2placement.Decode)
	if err != nil {
		return v2placement.Document{}, err
	}
	if doc.Digest() != p.digest {
		return v2placement.Document{}, fmt.Errorf("expected digest %s, map has %s: %w", p.digest, doc.Digest(), v2placement.ErrStaleEpoch)
	}
	for _, ns := range doc.Routing.Namespaces {
		if ns.ID == p.namespace {
			return doc, nil
		}
	}
	return v2placement.Document{}, fmt.Errorf("unknown placement namespace %q", p.namespace)
}

type placementInspection struct {
	v2placement.Selection
	Authority *v2placement.AuthorityInspection `json:"authority,omitempty"`
}

func inspectPlacement(args []string, out io.Writer) error {
	flags := flag.NewFlagSet("placement inspect", flag.ContinueOnError)
	var p placementFlags
	p.bind(flags)
	name := flags.String("name", "", "exact post-rewrite routing name")
	epoch := flags.Uint64("expect-epoch", 0, "expected write epoch")
	authority := flags.String("authority", "", "persisted placement authority JSON")
	store := flags.String("store", "", "expected authority store incarnation")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *name == "" || *epoch == 0 || (*authority == "") != (*store == "") {
		return errors.New("placement inspect requires --name and --expect-epoch; --authority and --store must be supplied together")
	}
	doc, err := p.open()
	if err != nil {
		return err
	}
	selection, err := doc.Select(*name, p.replica)
	if err != nil {
		return err
	}
	if selection.Namespace != p.namespace {
		return fmt.Errorf("name outside placement namespace %q", p.namespace)
	}
	if selection.Replica.Epoch != *epoch {
		return fmt.Errorf("expected epoch %d, map has %d: %w", *epoch, selection.Replica.Epoch, v2placement.ErrStaleEpoch)
	}
	report := placementInspection{Selection: selection}
	if *authority != "" {
		info, err := readPlacementFile(*authority, func(r io.Reader) (v2placement.AuthorityInspection, error) {
			return v2placement.InspectAuthority(r, selection, *store)
		})
		if err != nil {
			return err
		}
		report.Authority = &info
	}
	return json.NewEncoder(out).Encode(report)
}

func readPlacementFile[T any](path string, read func(io.Reader) (T, error)) (value T, err error) {
	f, err := os.Open(path)
	if err != nil {
		return value, err
	}
	defer func() { err = errors.Join(err, f.Close()) }()
	value, err = read(f)
	if err != nil {
		err = fmt.Errorf("%s: %w", path, err)
	}
	return value, err
}
