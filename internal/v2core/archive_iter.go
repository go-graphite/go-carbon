package v2core

import (
	"bytes"
	"context"
	"slices"

	"github.com/go-graphite/go-carbon/internal/v2part"
)

// mergeArchive streams a pinned part and its pending view in physical key
// order. A committed SST row always wins an exact key collision.
func mergeArchive(ctx context.Context, pin *v2part.PinnedPart, pending map[string][26]byte, visit func(v2part.Row) error) error {
	if len(pending) == 0 {
		return pin.Scan(ctx, visit)
	}
	keys := make([]string, 0, len(pending))
	for key := range pending {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	var keyBuf []byte
	emit := func(key string) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		keyBuf = append(keyBuf[:0], key...)
		value := pending[key]
		return visit(v2part.Row{Key: keyBuf, Value: value[:]})
	}
	if err := pin.Scan(ctx, func(row v2part.Row) error {
		for len(keys) > 0 {
			switch bytes.Compare([]byte(keys[0]), row.Key) {
			case -1:
				if err := emit(keys[0]); err != nil {
					return err
				}
				keys = keys[1:]
				continue
			case 0:
				keys = keys[1:]
			}
			break
		}
		return visit(row)
	}); err != nil {
		return err
	}
	for _, key := range keys {
		if err := emit(key); err != nil {
			return err
		}
	}
	return nil
}
