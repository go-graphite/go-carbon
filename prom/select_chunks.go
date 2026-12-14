package prom

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"

	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
)

// SelectSourceChunksVersion identifies the source chunk response. The request
// still uses the ordinary raw Select encoding and offers SelectSourceChunksMode
// in SelectChunksHeader.
const SelectSourceChunksVersion = 6

// SelectChunkSeries holds labels in canonical order and the original source
// chunks in time order. Each chunk has inclusive millisecond bounds, its
// TSDB encoding, and owned bytes. The bytes may extend past the request bounds.
type SelectChunkSeries struct {
	Labels labels.Labels
	Chunks []prompb.Chunk
}

// ReadSelectChunks reads an accepted source chunk response from a decompressed
// Select body. Check SelectChunksHeader for SelectSourceChunksMode before
// calling it. An absent acknowledgement uses the existing sample decoder.
// An empty success returns a non-nil slice.
func ReadSelectChunks(src io.Reader) ([]SelectChunkSeries, error) {
	r := bufio.NewReader(src)
	var version [2]byte
	if _, err := io.ReadFull(r, version[:]); err != nil {
		return nil, err
	}
	if version != [2]byte{0x08, SelectSourceChunksVersion} {
		return nil, errors.New("invalid source chunk Select version")
	}
	rows := make([]SelectChunkSeries, 0)
	var frame []byte
	builder := labels.NewScratchBuilder(16)
	for {
		tag, err := r.ReadByte()
		if err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}
		switch tag {
		case 0x20:
			end, err := r.ReadByte()
			if err != nil || end != 1 {
				return nil, errors.New("invalid source chunk Select terminator")
			}
			if _, err := r.ReadByte(); err != io.EOF {
				if err != nil {
					return nil, err
				}
				return nil, errors.New("trailing data after source chunk Select terminator")
			}
			return rows, nil
		case 0x12:
			size, err := binary.ReadUvarint(r)
			if err != nil {
				return nil, err
			}
			if size == 0 || size > MaxSelectFrame {
				return nil, errors.New("invalid source chunk Select frame size")
			}
			if int(size) > cap(frame) {
				frame = make([]byte, int(size))
			}
			frame = frame[:int(size)]
			if _, err := io.ReadFull(r, frame); err != nil {
				return nil, err
			}
			var series prompb.ChunkedSeries
			if err := series.Unmarshal(frame); err != nil {
				return nil, err
			}
			if len(series.Chunks) == 0 {
				return nil, errors.New("empty source chunk Select series")
			}
			for _, c := range series.Chunks {
				if c.MaxTimeMs < c.MinTimeMs || c.Type < 1 || c.Type > 255 ||
					!chunkenc.IsValidEncoding(chunkenc.Encoding(c.Type)) || len(c.Data) == 0 {
					return nil, errors.New("invalid source chunk Select chunk")
				}
			}
			rows = append(rows, SelectChunkSeries{
				Labels: series.ToLabels(&builder, nil),
				Chunks: series.Chunks,
			})
		default:
			return nil, errors.New("invalid source chunk Select field")
		}
	}
}
