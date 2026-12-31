package v2core

import (
	"bytes"
	"context"
	"encoding/binary"
	"slices"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
)

// mergeArchive streams a pinned part and its pending view in physical key
// order. Original sealed rows win over offline replay. Durable Graphite
// corrections can replace them; folded rows preserve that version on disk.
func mergeArchive(ctx context.Context, pin *v2part.PinnedPart, pending map[string][26]byte, visit func(v2part.ArchiveRow) error) error {
	return mergeArchiveRows(ctx, pin.ScanArchive, pending, visit)
}

func mergeArchiveRows(ctx context.Context, scan func(context.Context, func(v2part.ArchiveRow) error) error, pending map[string][26]byte, visit func(v2part.ArchiveRow) error) error {
	if len(pending) == 0 {
		return scan(ctx, visit)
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
		return visit(v2part.ArchiveRow{Row: v2part.Row{Key: keyBuf, Value: value[:]}, Replayed: true})
	}
	if err := scan(ctx, func(row v2part.ArchiveRow) error {
		for len(keys) > 0 {
			switch bytes.Compare([]byte(keys[0]), row.Key) {
			case -1:
				if err := emit(keys[0]); err != nil {
					return err
				}
				keys = keys[1:]
				continue
			case 0:
				key := keys[0]
				keys = keys[1:]
				if pendingRecordWins(pending[key], row) {
					return emit(key)
				}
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

func replayRecordWins(candidate [26]byte, old []byte) bool {
	// All rows here are validated positive-clock singleton samples. The
	// first committed replay wins when all three rank fields are tied.
	if c := bytes.Compare(candidate[2:10], old[2:10]); c != 0 {
		return c > 0
	}
	if candidate[1] != old[1] {
		return candidate[1] > old[1]
	}
	return binary.BigEndian.Uint64(candidate[18:]) > binary.BigEndian.Uint64(old[18:])
}

func pendingRecordWins(candidate [26]byte, old v2part.ArchiveRow) bool {
	if old.Replayed {
		return replayRecordWins(candidate, old.Value)
	}
	// G41 records wire arrivals as corrections with a reserved order bit.
	// Keep the newest ring epoch, and let an arrival replace a baseline cell
	// at the same timestamp. Other replay still treats the baseline as final.
	return graphiteCorrection(binary.BigEndian.Uint64(candidate[18:]), candidate[1] == 1) &&
		len(old.Value) == len(candidate) && bytes.Compare(candidate[2:10], old.Value[2:10]) >= 0
}

func graphiteCorrection(order uint64, correction bool) bool {
	return correction && order>>63 != 0
}
