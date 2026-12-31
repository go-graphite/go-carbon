package v2recv

import (
	"bufio"
	"bytes"
	"errors"

	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/receiver/parse"
)

const readBuffer = 64 << 10
const maxLine = 2 << 20

type Point struct {
	Name string
	points.Point
}

// readLine borrows short lines from the reader and assembles oversized lines.
// It consumes the entire delimiter even when a line exceeds the input bound.
func readLine(r *bufio.Reader) (line []byte, oversized bool, err error) {
	line, err = r.ReadSlice('\n')
	if !errors.Is(err, bufio.ErrBufferFull) {
		return line, false, err
	}
	full := append([]byte(nil), line...)
	for errors.Is(err, bufio.ErrBufferFull) {
		line, err = r.ReadSlice('\n')
		if len(line) > maxLine-len(full) {
			oversized = true
		}
		if !oversized {
			full = append(full, line...)
		}
	}
	return full, oversized, err
}

func plainPoint(line []byte) (Point, error) {
	name, value, timestamp, err := parse.PlainLine(line)
	if err != nil {
		return Point{}, err
	}
	return Point{Name: string(name), Point: points.Point{Value: value, Timestamp: timestamp}}, nil
}

// readPlain passes complete lines only. It submits a bounded batch before a
// blocking read, including when a partial next line remains buffered.
func (s *Server) readPlain(r *bufio.Reader) error {
	batch := make([]Point, 0, 256)
	bytes := 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := s.submit(batch, nil)
		clear(batch)
		batch, bytes = batch[:0], 0
		return err
	}
	for {
		line, oversized, err := readLine(r)
		if err != nil {
			if len(line) != 0 {
				s.partial.Add(1)
			}
			return errors.Join(flush(), err)
		}
		if oversized {
			s.invalid.Add(1)
		} else if p, err := plainPoint(line); err != nil {
			s.invalid.Add(1)
		} else {
			batch = append(batch, p)
			bytes += len(p.Name)
		}

		// ReadSlice can fill the buffer again even when Buffered is nonzero.
		// The separate batch cap bounds memory even when input is continuous.
		if len(batch) == cap(batch) || bytes >= readBuffer || !hasBufferedLine(r) {
			if err := flush(); err != nil {
				return err
			}
		}
	}
}

func hasBufferedLine(r *bufio.Reader) bool {
	b, _ := r.Peek(r.Buffered())
	return bytes.IndexByte(b, '\n') >= 0
}

func parseRequest(body []byte) ([]Point, error) {
	var batch []Point
	for len(body) != 0 {
		i := bytes.IndexByte(body, '\n')
		if i < 0 {
			return nil, ErrRequest
		}
		p, err := plainPoint(body[:i+1])
		if err != nil {
			return nil, ErrRequest
		}
		batch = append(batch, p)
		body = body[i+1:]
	}
	return batch, nil
}
