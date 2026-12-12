package main

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"

	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2part"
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
	stats, err := v2core.Replay(ctx, root, nativeRows(file))
	if err != nil {
		return err
	}
	return json.NewEncoder(out).Encode(stats)
}

func nativeRows(input io.Reader) iter.Seq2[v2part.Row, error] {
	return func(yield func(v2part.Row, error) bool) {
		const maxBatchInput = 64 << 20
		limited := &io.LimitedReader{R: input, N: maxBatchInput + 1}
		scanner := bufio.NewScanner(limited)
		scanner.Buffer(make([]byte, 4096), 4*v2part.MaxNameBytes)
		line := 0
		for scanner.Scan() {
			line++
			var row v2part.Row
			if err := json.Unmarshal(scanner.Bytes(), &row); err != nil {
				yield(v2part.Row{}, fmt.Errorf("native replay line %d: %w", line, err))
				return
			}
			if !yield(row, nil) {
				return
			}
		}
		if err := scanner.Err(); err != nil {
			yield(v2part.Row{}, err)
		} else if limited.N == 0 {
			yield(v2part.Row{}, errors.New("native replay batch exceeds input byte limit"))
		}
	}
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
