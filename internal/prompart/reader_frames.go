package prompart

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"math"
	"slices"
	"sync"

	"github.com/go-graphite/go-carbon/internal/v2part"
)

// The sealed stream's frame boundaries allow independent readers to seek
// without mapping the data file or retaining decoded blocks.
func (p *sealedPart) verifyDataFrames(ctx context.Context) error {
	var digests []v2part.Digest
	var observe func([]byte) error
	if p.desc.Version == compactSourceVersion {
		// Cap the initial allocation before trusting the descriptor's sizes.
		// Larger valid parts can still grow as the scan observes frames.
		digests = make([]v2part.Digest, 0, min((p.desc.DataRawBytes-1)/dataBlockSize+1, 1<<15))
		observe = func(frame []byte) error {
			digests = append(digests, sha256.Sum256(frame[8:]))
			return nil
		}
	}
	src := io.NewSectionReader(p.data, 0, int64(p.desc.Files[0].Bytes))
	frames, err := scanDataFrames(ctx, src, p.desc, observe)
	if err != nil {
		return err
	}
	p.frames, p.frameDigests = frames, digests
	return nil
}

func scanDataFrames(ctx context.Context, src io.Reader, d partDescriptor, observe func([]byte) error) ([]int64, error) {
	ref := d.Files[0]
	h := sha256.New()
	in := bufio.NewReaderSize(io.TeeReader(io.LimitReader(src, int64(ref.Bytes)+1), h), partIOBuffer)
	var magic [len(compressedMagic)]byte
	if _, err := io.ReadFull(in, magic[:]); err != nil || string(magic[:]) != compressedMagic {
		return nil, errors.New("invalid data compression header")
	}
	var frames []int64
	var buf [8 + maxStoredBlockSize]byte
	at := int64(len(magic))
	for left := d.DataRawBytes; left != 0; {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if _, err := io.ReadFull(in, buf[:8]); err != nil {
			return nil, err
		}
		stored, raw, err := decodeFrameHeader(buf[:8])
		if err != nil {
			return nil, err
		}
		if uint64(raw) != min(left, dataBlockSize) {
			return nil, errors.New("unexpected sealed data frame size")
		}
		if _, err := io.ReadFull(in, buf[8:8+stored]); err != nil {
			return nil, err
		}
		if observe != nil {
			if err := observe(buf[:8+stored]); err != nil {
				return nil, err
			}
		}
		frames = append(frames, at)
		at += 8 + int64(stored)
		left -= uint64(raw)
	}
	if at != int64(ref.Bytes) {
		return nil, errors.New("sealed data length mismatch")
	}
	if _, err := in.ReadByte(); err != io.EOF {
		if err == nil {
			err = errors.New("unexpected trailing sealed data")
		}
		return nil, err
	}
	if !bytes.Equal(h.Sum(nil), ref.SHA256[:]) {
		return nil, errors.New("sealed data digest mismatch")
	}
	return frames, nil
}

// partFrameCursor is per select, so concurrent selects have independent
// offsets and decoder scratch even while sharing the same file descriptor.
type partFrameCursor struct {
	ctx         context.Context
	part        *sealedPart
	cache       *decodedFrameCache
	frameShards *localReadCacheShards
	reader      *partFrameReader
	section     io.SectionReader
	remote      bytes.Reader
	stored      []byte
	raw         []byte
	offset      uint64
	frame       uint64
	s3Reads     s3QueryBudget
	prefetched  map[uint64]s3FrameResult
	localRows   []selectSourceRow
	runEnd      uint64
	decodeUntil uint64
	localDecode *localFrameBatch
}

func (c *partFrameCursor) seek(offset uint64) error {
	if offset >= c.part.desc.DataRawBytes {
		return io.ErrUnexpectedEOF
	}
	c.offset = offset
	return nil
}

func (c *partFrameCursor) Read(dst []byte) (int, error) {
	if len(dst) == 0 {
		return 0, nil
	}
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	frame := c.offset / dataBlockSize
	if frame >= uint64(len(c.part.frames)) {
		return 0, io.EOF
	}
	if c.raw == nil || c.frame != frame {
		if err := c.loadFrame(frame); err != nil {
			return 0, err
		}
	}
	n := copy(dst, c.raw[c.offset%dataBlockSize:])
	c.offset += uint64(n)
	return n, nil
}

// Borrow a complete run from the current frame. The caller decodes the
// run before seeking again. A crossing run is copied to lane-local scratch.
func (c *partFrameCursor) runBytes(row run, scratch *[]byte) ([]byte, error) {
	if err := c.ctx.Err(); err != nil {
		return nil, err
	}
	if err := c.seek(row.Offset); err != nil {
		return nil, err
	}
	if row.Bytes > math.MaxInt || row.Bytes > c.part.desc.DataRawBytes-row.Offset {
		return nil, io.ErrUnexpectedEOF
	}
	c.runEnd = row.Offset + row.Bytes
	frame, offset := row.Offset/dataBlockSize, int(row.Offset%dataBlockSize)
	size := int(row.Bytes)
	if c.raw == nil || c.frame != frame {
		if err := c.loadFrame(frame); err != nil {
			return nil, err
		}
	}
	if size <= len(c.raw)-offset {
		return c.raw[offset : offset+size : offset+size], nil
	}

	*scratch = (*scratch)[:0]
	for len(*scratch) < size {
		// Limit growth to the bytes actually observed in verified frames.
		raw := c.raw[offset:]
		n := min(len(raw), size-len(*scratch))
		*scratch = append(*scratch, raw[:n]...)
		if len(*scratch) == size {
			break
		}
		if err := c.ctx.Err(); err != nil {
			return nil, err
		}
		frame++
		if frame >= uint64(len(c.part.frames)) {
			return nil, io.ErrUnexpectedEOF
		}
		if err := c.loadFrame(frame); err != nil {
			return nil, err
		}
		offset = 0
	}
	return slices.Clip(*scratch), nil
}

func (c *partFrameCursor) loadFrame(frame uint64) error {
	result, prefetched := c.prefetched[frame]
	if prefetched && result.err != nil {
		return result.err
	}
	if result.raw != nil {
		c.raw, c.frame = result.raw, frame
		return nil
	}
	key := blockKey{c.part.desc.Files[0].SHA256, frame}
	cache := c.frameCache(key)
	size := min(c.part.desc.DataRawBytes-frame*dataBlockSize, dataBlockSize)
	if c.part.frameDigests != nil && cache != nil && cache.fits(int64(size)) {
		raw, err := cache.verified(c.ctx, key, func() ([]byte, error) {
			if c.part.s3Data == nil {
				if raw := c.splitLocalDecode(frame); raw != nil {
					return raw, nil
				}
			}
			return c.readFrame(frame, size, result, prefetched, true)
		})
		if err != nil {
			return err
		}
		c.raw, c.frame = raw, frame
		return nil
	}
	if !prefetched && cache != nil && cache.budget > 0 {
		if raw, ok := cache.get(key); ok {
			c.raw, c.frame = raw, frame
			return nil
		}
	}
	raw, err := c.readFrame(frame, size, result, prefetched, false)
	if err != nil {
		return err
	}
	c.raw, c.frame = raw, frame
	if cache != nil && cache.fits(int64(len(raw))) {
		// Share an immutable copy. The next frame reuses the decoder scratch.
		copyOfRaw := make([]byte, len(raw))
		copy(copyOfRaw, raw)
		cache.put(key, copyOfRaw, int64(len(copyOfRaw)))
	}
	return nil
}

func (c *partFrameCursor) frameCache(key blockKey) *decodedFrameCache {
	if c.frameShards != nil {
		return c.frameShards.blocksFor(key)
	}
	return c.cache
}

func (c *partFrameCursor) readFrame(frame, size uint64, result s3FrameResult, prefetched, owned bool) ([]byte, error) {
	begin := c.part.frames[frame]
	end := int64(c.part.desc.Files[0].Bytes)
	if frame+1 < uint64(len(c.part.frames)) {
		end = c.part.frames[frame+1]
	}
	var input io.Reader = &c.section
	if remote := c.part.s3Data; remote != nil {
		if !prefetched {
			if c.s3Reads != nil || c.part.desc.FrameTable != nil {
				object := remote.frameObject(c.part.frames)
				result = object.readFrames(c.ctx, c.s3Reads, []uint64{frame})[0]
				if result.err != nil {
					return nil, result.err
				}
			} else {
				var err error
				c.stored, err = remote.readFrame(c.ctx, frame, begin, end-begin, c.stored)
				if err != nil {
					return nil, err
				}
				result.data = c.stored
			}
		}
		c.remote.Reset(result.data)
		input = &c.remote
	} else {
		c.section = *io.NewSectionReader(c.part.data, begin, end-begin)
	}
	if c.reader == nil {
		if c.part.s3Data == nil {
			c.reader, _ = localFrameReaders.Get().(*partFrameReader)
		}
		if c.reader == nil {
			reader, err := newPartFrameReader(input)
			if err != nil {
				return nil, err
			}
			c.reader = reader
		}
	}
	c.reader.r = input
	if c.part.frameDigests != nil {
		c.reader.digest = &c.part.frameDigests[frame]
	}
	if owned {
		// Decode directly into the immutable cache entry, leaving cursor
		// scratch available for reads that do not fit the cache.
		if c.part.s3Data == nil && end-begin <= int64(len(c.reader.buf)) {
			return c.reader.decodeVerifiedLocalFrame(c.part.data, begin, end, uint32(size))
		}
		return c.reader.decodeFrame(make([]byte, 0, int(size)), uint32(size))
	}
	if err := c.reader.nextFrame(); err != nil {
		return nil, err
	}
	if uint64(len(c.reader.raw)) != size {
		return nil, errCompressedFrame
	}
	return c.reader.raw, nil
}

// A cursor borrows the decoder and buffers until its last run is consumed.
var localFrameReaders sync.Pool

func (c *partFrameCursor) close() {
	if c.localDecode != nil {
		<-c.localDecode.done
		c.localDecode = nil
	}
	r := c.reader
	if r == nil {
		return
	}
	c.reader, c.raw = nil, nil
	if c.part.s3Data != nil {
		r.dec.Close()
		return
	}
	r.r, r.digest = nil, nil
	localFrameReaders.Put(r)
}
