package inputlog

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/tags"
	"github.com/klauspost/compress/zstd"
	"go.uber.org/zap"
)

// SegmentWriter gives an external intake owner the journal's encoder and
// group-commit writer. The owner supplies an exclusively owned, empty file and
// controls its ordering/retirement boundary. Append acknowledges only after the
// ordinary journal write and data-sync barriers complete. It is single-owner.
type SegmentWriter struct {
	log         Log
	scratch     workerBuffer
	decoder     points.FrameDecoder
	taggedNames map[string]string
	taggedBytes int
	aliases     map[string]string
	spellings   map[string]bool
	failed      error
}

func NewSegmentWriter(file *os.File, sequence uint64) (*SegmentWriter, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() != 0 {
		return nil, errors.New("input log segment writer requires an empty file")
	}
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest), zstd.WithEncoderCRC(false))
	if err != nil {
		return nil, err
	}
	// Startup capture files live outside the continuous log's downgrade
	// lifecycle. Keep them readable by the previous binary across a restart.
	seg := &segment{file: file, path: file.Name(), seq: sequence, salt: rand.Uint64(), version: segmentV1, end: segmentHeaderSize}
	w := &SegmentWriter{log: Log{enc: enc, logger: zap.NewNop(), active: seg, wseg: seg}}
	w.log.wbuf = segmentHeader{version: seg.version, seq: sequence, salt: seg.salt, created: time.Now().UnixNano()}.append(nil)
	return w, nil
}
func (w *SegmentWriter) Close()           { w.log.enc.Close() }
func (w *SegmentWriter) Metrics() Metrics { return w.log.Metrics() }

// Append preserves each name's order. Tagged spellings may alias after cache
// normalization: only conflicting spellings need frame barriers. Independent
// tagged metrics retain the same batching as ordinary metric names.
// reserve runs before disk mutation, with the exact bytes to be appended.
func (w *SegmentWriter) Append(records []*points.Points, reserve func(int64) error) (int64, error) {
	return w.append(records, nil, 0, reserve)
}

// AppendBinary reads coalesced receiver records directly into the stream
// encoder. Its stable sort already groups rows by metric and preserves each
// name's FIFO, so staging a second set of grouped point buffers is unnecessary.
func (w *SegmentWriter) AppendBinary(raw []byte, count int, reserve func(int64) error) (int64, error) {
	return w.append(nil, raw, count, reserve)
}

// Alias checks hold spellings across callbacks until a frame is flushed.
func (w *SegmentWriter) ownTaggedName(name []byte) string {
	if owned, ok := w.taggedNames[string(name)]; ok {
		return owned
	}
	if w.taggedNames == nil {
		w.taggedNames = make(map[string]string)
	}
	if len(w.taggedNames) >= 4096 || w.taggedBytes+len(name) > 4<<20 {
		clear(w.taggedNames)
		w.taggedBytes = 0
	}
	owned := string(name)
	w.taggedNames[owned] = owned
	w.taggedBytes += len(name)
	return owned
}

func (w *SegmentWriter) append(records []*points.Points, raw []byte, count int, reserve func(int64) error) (written int64, err error) {
	if w.failed != nil {
		return 0, w.failed
	}
	defer func() {
		if err != nil {
			w.failed = err
		}
	}()
	l := &w.log
	part := &l.parts[0]
	part.out, part.frames = part.out[:0], part.frames[:0]
	part.enc.begin(l.active.seq)
	clear(w.aliases)
	clear(w.spellings)
	flush := func() {
		clear(w.aliases)
		clear(w.spellings)
		w.scratch.raw = part.enc.flush(&w.scratch.streamScratch, w.scratch.raw, func(raw []byte, n int) []byte { l.compress(part, 0, raw, n); return raw })
	}
	add := func(name string, borrowed []byte, data []points.Point) {
		tagged := strings.IndexByte(name, ';') >= 0
		invalid := false
		canonical := ""
		var err error
		if tagged && !w.spellings[name] {
			canonical, err = tags.Normalize(name)
			previous, seen := w.aliases[canonical]
			invalid = err != nil
			if invalid || seen && previous != name {
				flush()
			}
			if !invalid {
				if w.aliases == nil {
					w.aliases = make(map[string]string)
					w.spellings = make(map[string]bool)
				}
				w.aliases[canonical] = name
				w.spellings[name] = true
			}
		}
		var id uint32
		if borrowed != nil {
			id = part.enc.lookupBytes(&w.scratch.streamScratch, borrowed)
		} else if len(data) > 0 {
			id = part.enc.lookupName(&w.scratch.streamScratch, name)
		}
		for _, v := range data {
			w.scratch.rows = append(w.scratch.rows, row{id: id, ts: v.Timestamp, bits: math.Float64bits(v.Value)})
			if len(w.scratch.rows) >= maxSortRows || len(w.scratch.names) >= 2*maxFrameRaw {
				flush()
				// A record may continue after this bounded flush. Keep its spelling
				// visible to the next record's alias check.
				if tagged && !invalid {
					if canonical == "" {
						canonical, _ = tags.Normalize(name)
					}
					w.aliases[canonical] = name
					w.spellings[name] = true
				}
			}
		}
		if invalid {
			flush()
		}
	}
	if records != nil {
		for _, p := range records {
			add(p.Metric, nil, p.Data)
		}
	} else {
		n := 0
		err = w.decoder.Read(raw, func(name []byte, data []points.Point) {
			n += len(data)
			if bytes.IndexByte(name, ';') >= 0 {
				add(w.ownTaggedName(name), nil, data)
			} else {
				add("", name, data)
			}
		})
		if err != nil {
			return 0, err
		}
		if n != count {
			return 0, fmt.Errorf("capture batch point count: got %d want %d", n, count)
		}
	}
	flush()
	size := int64(len(l.wbuf) + len(part.out) + frameHeaderSize*len(part.frames))
	if reserve != nil {
		if err := reserve(size); err != nil {
			return 0, err
		}
	}
	before := l.woff
	err = l.write(1, l.active.seq)
	// External ownership pins the entire segment. Keep its first replay-from
	// position, without retaining an unbounded list of per-append ticks.
	if len(l.ticks) > 1 {
		l.ticks = l.ticks[:1]
	}
	if err != nil {
		return 0, err
	}
	return l.woff - before, nil
}

// IsSegment identifies the journal format without relying on a filename.
func IsSegment(r io.ReaderAt) bool {
	var b [segmentHeaderSize]byte
	n, _ := r.ReadAt(b[:], 0)
	_, ok := parseSegmentHeader(b[:])
	return n == len(b) && ok
}

// SegmentReplay uses the same verified frame decoder as Log.ReplayStoppedFrom.
// Keep one reader per segment, including while its published frontier grows.
// Resume always decodes the dictionary prefix; callers publish only complete
// frame ends after applying every returned metric group.
type SegmentReplay struct {
	reader       io.ReaderAt
	dec          *zstd.Decoder
	seg          segmentHeader
	offset       int64
	streams      [partitions]streamDecoder
	raw, payload []byte
	records      []*points.Points
	borrowed     []points.Points
}

func NewSegmentReplay(reader io.ReaderAt) (*SegmentReplay, error) {
	var b [segmentHeaderSize]byte
	if _, err := reader.ReadAt(b[:], 0); err != nil {
		return nil, err
	}
	seg, ok := parseSegmentHeader(b[:])
	if !ok {
		return nil, errFrame
	}
	if !seg.supported() {
		return nil, fmt.Errorf("%w %q", errSegmentVersion, seg.version)
	}
	dec, err := zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(64<<20))
	if err != nil {
		return nil, err
	}
	return &SegmentReplay{reader: reader, seg: seg, dec: dec, offset: segmentHeaderSize}, nil
}
func (r *SegmentReplay) Close() { r.dec.Close() }
func (r *SegmentReplay) Next(frontier int64) ([]*points.Points, int64, int, error) {
	clear(r.records)
	r.records = r.records[:0]
	end, n, err := r.next(frontier, func(p *points.Points) { r.records = append(r.records, p) }, nil)
	if err != nil {
		return nil, end, n, err
	}
	return r.records, end, n, nil
}

// NextBorrowed lends records and their points until the next read. The live
// capture reader applies a verified whole frame before advancing its cursor.
func (r *SegmentReplay) NextBorrowed(frontier int64) ([]points.Points, int64, int, error) {
	clear(r.borrowed)
	r.borrowed = r.borrowed[:0]
	end, n, err := r.next(frontier, nil, func(p points.Points) { r.borrowed = append(r.borrowed, p) })
	if err != nil {
		return nil, end, n, err
	}
	return r.borrowed, end, n, nil
}

func (r *SegmentReplay) next(frontier int64, visit func(*points.Points), borrow func(points.Points)) (int64, int, error) {
	if r.offset == frontier {
		return r.offset, 0, io.EOF
	}
	if frontier-r.offset < frameHeaderSize {
		return r.offset, 0, io.ErrUnexpectedEOF
	}
	var b [frameHeaderSize]byte
	if _, err := r.reader.ReadAt(b[:], r.offset); err != nil {
		return r.offset, 0, err
	}
	h, ok := parseFrameHeader(b[:])
	if !ok || h.salt != r.seg.salt || h.partition >= partitions || h.rawLength > 2*maxFrameRaw || (h.codec != codecStream && h.codec != codecRecords) {
		return r.offset, 0, errFrame
	}
	end := r.offset + frameHeaderSize + int64(h.length)
	if end > frontier {
		return r.offset, 0, io.ErrUnexpectedEOF
	}
	if cap(r.payload) < int(h.length) {
		r.payload = make([]byte, h.length)
	} else {
		r.payload = r.payload[:h.length]
	}
	if _, err := r.reader.ReadAt(r.payload, r.offset+frameHeaderSize); err != nil {
		return r.offset, 0, err
	}
	var n int
	var err error
	r.raw, n, err = decodeFrameWith(r.dec, replayFrame{payload: r.payload, h: h, version: r.seg.version, seq: r.seg.seq, off: r.offset, apply: true}, r.raw[:0], &r.streams[h.partition], visit, borrow)
	if err != nil {
		return r.offset, 0, err
	}
	if n != int(h.points) {
		return r.offset, 0, errFrame
	}
	r.offset = end
	return end, n, nil
}

// RetireSegment removes a durably protected segment and syncs its directory.
// It is retryable after an interrupted unlink or directory sync. Descriptor and
// lock ownership stays with the caller, which closes only after this barrier.
func RetireSegment(path string, remove func(string) error, syncDirectory func(string) error) error {
	if err := remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return syncDirectory(filepath.Dir(path))
}
