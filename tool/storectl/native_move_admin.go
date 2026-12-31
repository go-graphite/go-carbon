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
	"slices"
	"syscall"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon/moveadmin"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2placement"
)

func moveMain(args []string, out io.Writer) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if len(args) == 0 {
		return errors.New("usage: storectl move bind|stage|apply|verify|retire|progress|placement|discard [flags]")
	}
	switch args[0] {
	case "bind":
		return moveBind(ctx, args[1:], out)
	case "stage":
		return nativeMoveStage(ctx, args[1:], out)
	case "apply", "verify", "retire":
		return moveAdopt(ctx, args[0], args[1:], out)
	case "progress":
		return moveProgress(args[1:], out)
	case "placement":
		return movePlacement(args[1:], out)
	case "discard":
		return moveDiscard(ctx, args[1:], out)
	default:
		return fmt.Errorf("unknown move action %q (want bind, stage, apply, verify, retire, progress, placement or discard)", args[0])
	}
}

func moveBind(ctx context.Context, args []string, out io.Writer) (err error) {
	f := flag.NewFlagSet("move bind", flag.ContinueOnError)
	root := f.String("root", "", "existing offline writable native owner")
	mapPath := f.String("map", "", "placement map JSON")
	digest := f.String("expect-digest", "", "expected placement map digest")
	dest := f.String("destination", "", "destination store incarnation")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *root == "" || *mapPath == "" || *digest == "" || *dest == "" {
		return errors.New("move bind requires --root, --map, --expect-digest and --destination")
	}
	doc, err := readPlacementFile(*mapPath, v2placement.Decode)
	if err != nil {
		return err
	}
	if doc.Digest() != *digest {
		return v2placement.ErrStaleEpoch
	}
	if !slices.ContainsFunc(doc.Stores, func(s v2placement.Store) bool { return s.ID == *dest && !s.Blackhole }) {
		return fmt.Errorf("unknown live destination store %q", *dest)
	}
	a, err := moveadmin.OpenMoveAdmin(ctx, *root)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, a.Close()) }()
	created, err := a.Bind(*dest, *digest)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(struct {
		Created bool `json:"created"`
	}{created})
}

func moveDiscard(ctx context.Context, args []string, out io.Writer) (err error) {
	f := flag.NewFlagSet("move discard", flag.ContinueOnError)
	root := f.String("root", "", "existing offline writable native owner")
	id := f.String("id", "", "abandoned move ID")
	if err := f.Parse(args); err != nil {
		return err
	}
	if f.NArg() != 0 || *root == "" || *id == "" {
		return errors.New("move discard requires --root and --id")
	}
	a, err := moveadmin.OpenMoveAdmin(ctx, *root)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, a.Close()) }()
	removed, err := a.Discard(*id)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(struct {
		Removed bool `json:"removed"`
	}{removed})
}
