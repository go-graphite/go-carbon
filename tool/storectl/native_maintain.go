package main

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"time"

	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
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
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 || *root == "" || *retain < 0 || *maxPart == 0 {
		return errors.New("usage: storectl native maintain -root DIR [-retain-retired 1m] [-max-part-bytes N] [-group GROUP -vshard N -partition UNIX -part HEX]")
	}

	opts := v2core.MaintenanceOptions{RetainFor: *retain, MaxPartBytes: *maxPart}
	var scopeFlags int
	flags.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "group", "vshard", "partition", "part":
			scopeFlags++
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
