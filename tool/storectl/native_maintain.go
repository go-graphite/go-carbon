package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"time"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2convert"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

func nativeMaintain(ctx context.Context, args []string, out io.Writer) (err error) {
	flags := flag.NewFlagSet("native maintain", flag.ContinueOnError)
	root := flags.String("root", "", "bootstrapped offline packed owner root")
	retain := flags.Duration("retain-retired", time.Minute, "minimum time to retain replaced files")
	maxPart := flags.Uint64("max-part-bytes", 512<<20, "maximum encoded bytes per replacement part")
	group := flags.String("group", "", "group of one committed scope")
	shard := flags.Uint("vshard", 0, "virtual shard of the scope (65535 for a group-wide part)")
	partition := flags.Int64("partition", 0, "UTC month start in Unix seconds")
	part := flags.String("part", "", "32 hexadecimal digits of the part ID")
	rollup := flags.String("rollup-policy", "", "seal closed windows with classic-closed")
	through := flags.Int64("rollup-through", 0, "exclusive Unix-second rollup fence")
	workers := flags.Int("rollup-workers", 4, "number of rollup workers (1–8)")
	batches := flags.Int("rollup-max-batches", 0, "maximum number of rollup batches to commit (0 for all)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *root == "" || *retain < 0 || *maxPart == 0 {
		return errors.New("usage: storectl native maintain -root DIR [-retain-retired 1m] [-max-part-bytes N] [-group GROUP -vshard N -partition UNIX -part HEX] [-rollup-policy classic-closed -rollup-through UNIX]")
	}

	opts := v2core.MaintenanceOptions{RetainFor: *retain, MaxPartBytes: *maxPart}
	var scopeFlags, rollupFlags int
	flags.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "group", "vshard", "partition", "part":
			scopeFlags++
		case "rollup-policy", "rollup-through", "rollup-workers", "rollup-max-batches":
			rollupFlags++
		}
	})
	if scopeFlags != 0 {
		var id v2part.PartID
		data, err := hex.DecodeString(*part)
		if scopeFlags != 4 || *group == "" || (*shard >= v2part.VirtualShards && *shard != uint(v2part.GroupVShard)) ||
			err != nil || len(data) != len(id) || v2part.MonthPartition(*partition) != *partition {
			return errors.New("native maintain requires a complete committed scope")
		}
		copy(id[:], data)
		opts.Scope = &v2part.Scope{Group: v2part.Group(*group), VShard: uint16(*shard), Partition: *partition, Part: id}
	}

	if rollupFlags != 0 {
		if *rollup != v2convert.ClassicClosed || *through <= 0 || scopeFlags != 0 {
			return errors.New("native rollups require -rollup-policy classic-closed and -rollup-through UNIX for the whole owner")
		}
		opts.Rollup = &v2core.RollupOptions{Through: *through, Workers: *workers, MaxBatches: *batches}
	}

	owner, err := v2core.OpenMaintenance(ctx, *root)
	if err != nil {
		return err
	}
	defer func() { err = errors.Join(err, owner.Close()) }()
	stats, err := owner.Maintain(ctx, opts)
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(stats)
}
