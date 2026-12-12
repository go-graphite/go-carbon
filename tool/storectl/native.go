package main

import (
	"context"
	"errors"
	"flag"
	"fmt"

	"github.com/go-graphite/go-carbon/internal/v2core"
)

func nativeMain(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: storectl native bootstrap|snapshot [flags]")
	}
	ctx := context.Background()
	switch args[0] {
	case "bootstrap":
		flags := flag.NewFlagSet("native bootstrap", flag.ContinueOnError)
		root := flags.String("root", "", "new offline native owner root")
		source := flags.String("from", "", "committed v2convert export directory")
		policy := flags.String("key-policy", "", "optional native key policy: packed")
		dict := flags.String("dictionary", "", "completed converter dictionary directory")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if flags.NArg() != 0 || *root == "" || *source == "" {
			return errors.New("usage: storectl native bootstrap -root DIR -from DIR [-dictionary DIR] [-key-policy packed]")
		}
		return v2core.BootstrapWithKeyPolicy(ctx, *root, *source, *dict, *policy)
	case "snapshot":
		flags := flag.NewFlagSet("native snapshot", flag.ContinueOnError)
		root := flags.String("root", "", "offline native owner root")
		dest := flags.String("dest", "", "new offline native snapshot root")
		if err := flags.Parse(args[1:]); err != nil {
			return err
		}
		if flags.NArg() != 0 || *root == "" || *dest == "" {
			return errors.New("usage: storectl native snapshot -root DIR -dest DIR")
		}
		return saveNativeSnapshot(ctx, *root, *dest)
	default:
		return fmt.Errorf("unknown native action %q; use bootstrap or snapshot", args[0])
	}
}

func saveNativeSnapshot(ctx context.Context, root, dest string) (err error) {
	owner, err := v2core.OpenReadOnly(ctx, root)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, owner.Close()) }()
	snap, err := owner.Snapshot()
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, snap.Close()) }()
	return snap.Save(ctx, dest)
}
