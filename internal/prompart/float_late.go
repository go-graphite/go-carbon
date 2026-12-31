package prompart

import (
	"bufio"
	"bytes"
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
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prom"
)

const (
	floatLateMagicV1 = "GCPLATE1"
	floatLateMagic   = "GCPLATE2"
)

var errFloatLate = errors.New("invalid float seal late sample object")

func floatLateName(digest v2part.Digest) string {
	return "late-" + hex.EncodeToString(digest[:]) + ".bin"
}

// Version 2 uses the part's bounded compressed frames. Each decompressed
// row contains an ordinal gap (initially from -1), byte length, and signed
// timestamp deltas. Keeping timestamps here lets checkpoint open and chunk
// membership use the sidecar without decoding the part's samples.
func writeFloatLate(ctx context.Context, root *os.Root, late map[int]prom.LateSamples) (blob, error) {
	var raw bytes.Buffer
	raw.WriteString(floatLateMagic)
	frames, err := newPartFrameWriter(&raw)
	if err != nil {
		return blob{}, err
	}
	defer frames.enc.Close()
	var header [2 * binary.MaxVarintLen64]byte
	var prior uint64
	for _, row := range slices.Sorted(maps.Keys(late)) {
		if err := ctx.Err(); err != nil {
			return blob{}, err
		}
		data := late[row].Encoded()
		next := uint64(row) + 1
		out := binary.AppendUvarint(header[:0], next-prior)
		out = binary.AppendUvarint(out, uint64(len(data)))
		if _, err := frames.Write(out); err != nil {
			return blob{}, err
		}
		if _, err := frames.Write(data); err != nil {
			return blob{}, err
		}
		prior = next
	}
	if err := frames.flush(); err != nil {
		return blob{}, err
	}
	digest := sha256.Sum256(raw.Bytes())
	ref := blob{Name: floatLateName(digest), Bytes: uint64(raw.Len()), SHA256: digest}
	f, err := root.OpenFile(ref.Name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return blob{}, err
	}
	if _, err = raw.WriteTo(f); err == nil {
		err = filesync.File(f)
	}
	return ref, errors.Join(err, f.Close())
}

func readFloatLate(ctx context.Context, root *os.Root, rows uint64, ref blob) (map[int]prom.LateSamples, error) {
	f, err := root.Open(ref.Name)
	if err != nil {
		return nil, err
	}
	raw, err := io.ReadAll(io.LimitReader(indexContextReader{ctx, f}, int64(ref.Bytes)+1))
	if err = errors.Join(err, f.Close()); err != nil {
		return nil, err
	}
	return parseFloatLate(ctx, rows, ref, raw)
}

func parseFloatLate(ctx context.Context, rows uint64, ref blob, raw []byte) (map[int]prom.LateSamples, error) {
	if len(raw) <= len(floatLateMagic) || uint64(len(raw)) != ref.Bytes || sha256.Sum256(raw) != ref.SHA256 {
		return nil, errFloatLate
	}
	payload := bytes.NewReader(raw[len(floatLateMagic):])
	switch string(raw[:len(floatLateMagic)]) {
	case floatLateMagicV1:
		return readFloatLateRows(ctx, payload, rows, readFloatLateV1Row)
	case floatLateMagic:
		frames, err := newPartFrameReader(payload)
		if err != nil {
			return nil, err
		}
		defer frames.dec.Close()
		return readFloatLateRows(ctx, bufio.NewReader(frames), rows, readFloatLateV2Row)
	default:
		return nil, errFloatLate
	}
}

type floatLateReader interface {
	io.Reader
	io.ByteReader
}

func readFloatLateRows[R floatLateReader](ctx context.Context, in R, rows uint64, readRow func(R, uint64) (prom.LateSamples, error)) (map[int]prom.LateSamples, error) {
	late := make(map[int]prom.LateSamples)
	var ordinal uint64
	for {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		gap, err := binary.ReadUvarint(in)
		if errors.Is(err, io.EOF) && ordinal != 0 {
			return late, nil
		}
		if err != nil || gap == 0 || gap > rows-ordinal || gap > math.MaxInt-ordinal {
			return nil, errFloatLate
		}
		ordinal += gap
		length, err := binary.ReadUvarint(in)
		if err != nil || length == 0 || length > math.MaxInt {
			return nil, errFloatLate
		}
		samples, err := readRow(in, length)
		if err != nil {
			return nil, errors.Join(errFloatLate, err)
		}
		late[int(ordinal)-1] = samples
	}
}

func readFloatLateV1Row(in *bytes.Reader, count uint64) (prom.LateSamples, error) {
	if count > uint64(in.Len()) {
		return prom.LateSamples{}, errFloatLate
	}
	return readFloatLateV1Samples(in, count)
}

func readFloatLateV1Samples(in floatLateReader, count uint64) (prom.LateSamples, error) {
	var times prom.LateSamples
	var timestamp int64
	for range count {
		delta, err := binary.ReadVarint(in)
		if err != nil {
			return prom.LateSamples{}, err
		}
		timestamp += delta
		times.Append(timestamp)
	}
	return times, nil
}

func readFloatLateV2Row(in *bufio.Reader, size uint64) (prom.LateSamples, error) {
	if size <= uint64(in.Size()) {
		data, err := in.Peek(int(size))
		if err != nil {
			return prom.LateSamples{}, err
		}
		times, err := prom.DecodeLateSamples(bytes.Clone(data))
		_, _ = in.Discard(int(size))
		return times, err
	}
	// A corrupt length must not trigger an allocation before the bytes arrive.
	data, err := io.ReadAll(io.LimitReader(in, int64(size)))
	if err != nil {
		return prom.LateSamples{}, err
	}
	if uint64(len(data)) != size {
		return prom.LateSamples{}, io.ErrUnexpectedEOF
	}
	return prom.DecodeLateSamples(data)
}
