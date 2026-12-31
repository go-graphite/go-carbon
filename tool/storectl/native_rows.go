package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2daemon"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

func replayNativeRows(ctx context.Context, root, path string, out io.Writer) (err error) {
	file := os.Stdin
	if path != "-" {
		file, err = os.Open(path)
		if err != nil {
			return err
		}
		defer func() { err = errors.Join(err, file.Close()) }()
	}
	stats, err := v2core.Replay(ctx, root, v2daemon.ReadApplication(file))
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(stats)
}

func scanNativeRows(ctx context.Context, root string, dataOnly bool, out io.Writer) (err error) {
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
	parts, err := snap.Parts()
	if err != nil {
		return err
	}
	buf := bufio.NewWriter(out)
	enc := json.NewEncoder(buf)
	for _, part := range parts {
		if err := snap.Scan(ctx, part.Scope, func(row v2part.Row) error {
			if dataOnly {
				key, err := v2part.Decode(row.Key)
				if err != nil {
					return err
				}
				if key.Archive == v2part.MetadataArchive {
					return nil
				}
			}
			return enc.Encode(row)
		}); err != nil {
			return err
		}
	}
	return buf.Flush()
}
