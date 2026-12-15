package prompart

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"maps"
	"math"
	"os"
	"slices"

	"github.com/go-graphite/go-carbon/internal/filesync"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

const floatLateMagic = "GCPLATE1"

var errFloatLate = errors.New("invalid float seal late sample object")

func floatLateName(digest v2part.Digest) string {
	return "late-" + hex.EncodeToString(digest[:]) + ".bin"
}

// After the magic, each row contains an unsigned ordinal gap (from -1
// initially), an unsigned timestamp count, and signed timestamp deltas (from
// zero at the start of each row). Keep the original order and duplicates.
func writeFloatLate(ctx context.Context, root *os.Root, late map[int][]int64) (blob, error) {
	raw := []byte(floatLateMagic)
	var prior uint64
	for _, row := range slices.Sorted(maps.Keys(late)) {
		if err := ctx.Err(); err != nil {
			return blob{}, err
		}
		times := late[row]
		next := uint64(row) + 1
		raw = binary.AppendUvarint(raw, next-prior)
		raw = binary.AppendUvarint(raw, uint64(len(times)))
		var previous int64
		for _, t := range times {
			raw = binary.AppendVarint(raw, t-previous)
			previous = t
		}
		prior = next
	}
	digest := sha256.Sum256(raw)
	ref := blob{Name: floatLateName(digest), Bytes: uint64(len(raw)), SHA256: digest}
	f, err := root.OpenFile(ref.Name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return blob{}, err
	}
	if _, err = f.Write(raw); err == nil {
		err = filesync.File(f)
	}
	return ref, errors.Join(err, f.Close())
}

func readFloatLate(ctx context.Context, root *os.Root, rows uint64, ref blob) (map[int][]int64, error) {
	f, err := root.Open(ref.Name)
	if err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(indexContextReader{ctx, f}, int64(ref.Bytes)+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	if uint64(len(raw)) != ref.Bytes || string(raw[:len(floatLateMagic)]) != floatLateMagic || sha256.Sum256(raw) != ref.SHA256 {
		return nil, errFloatLate
	}
	raw = raw[len(floatLateMagic):]
	late := make(map[int][]int64)
	var ordinal uint64
	for len(raw) != 0 {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		gap, n := binary.Uvarint(raw)
		if n <= 0 || gap == 0 || gap > rows-ordinal || gap > math.MaxInt-ordinal {
			return nil, errFloatLate
		}
		ordinal += gap
		raw = raw[n:]
		count, n := binary.Uvarint(raw)
		if n <= 0 || count == 0 || count > uint64(len(raw)-n) {
			return nil, errFloatLate
		}
		raw = raw[n:]
		times := make([]int64, int(count))
		var timestamp int64
		for i := range times {
			delta, n := binary.Varint(raw)
			if n <= 0 {
				return nil, errFloatLate
			}
			timestamp += delta
			times[i] = timestamp
			raw = raw[n:]
		}
		late[int(ordinal)-1] = times
	}
	return late, nil
}
