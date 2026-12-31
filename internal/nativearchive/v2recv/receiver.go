// Package v2recv connects Graphite TCP framing to a synchronous native sink.
package v2recv

import (
	"bufio"
	"crypto/sha256"
	"errors"
	"io"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/go-graphite/go-carbon/internal/v2wire"
	"github.com/go-graphite/go-carbon/points"
	"github.com/go-graphite/go-carbon/receiver/stream/codec"
	"github.com/klauspost/compress/zstd"
)

const maxConnections = 32

// ErrRequest rejects one connection or frame without stopping the listener.
var ErrRequest = errors.New("native intake request rejected")

type Receipt struct {
	v2wire.Position
	Digest [sha256.Size]byte
}

type Result struct {
	Applied, Rejected uint64
	Retry             bool
}

// Sink borrows the batch and receipt until it returns. Success means the
// application and any receipt state are durable.
type Sink func([]Point, *Receipt) (Result, error)

type Stats struct {
	Applied, Rejected, ParseErrors, PartialLines, Retries uint64
}

type Server struct {
	listener net.Listener
	key      []byte
	sink     Sink
	done     chan struct{}

	mu       sync.Mutex
	draining bool
	conns    map[net.Conn]struct{}
	err      error
	workers  sync.WaitGroup

	applied, rejected, invalid, partial, retries atomic.Uint64
}

// Start takes ownership of an already bound listener. A nil key enables only
// the two unacknowledged Graphite input formats.
func Start(listener net.Listener, key []byte, sink Sink) *Server {
	s := &Server{listener: listener, key: slices.Clone(key), sink: sink,
		done: make(chan struct{}), conns: make(map[net.Conn]struct{})}
	go s.accept()
	return s
}

func (s *Server) Addr() net.Addr        { return s.listener.Addr() }
func (s *Server) Done() <-chan struct{} { return s.done }

func (s *Server) Stats() Stats {
	return Stats{s.applied.Load(), s.rejected.Load(), s.invalid.Load(), s.partial.Load(), s.retries.Load()}
}

func (s *Server) accept() {
	defer close(s.done)
	defer s.workers.Wait()
	for {
		c, err := s.listener.Accept()
		if err != nil {
			s.mu.Lock()
			if !s.draining {
				s.stop(err)
			}
			s.mu.Unlock()
			return
		}
		s.mu.Lock()
		if s.draining || len(s.conns) == maxConnections {
			s.mu.Unlock()
			_ = c.Close()
			continue
		}
		s.conns[c] = struct{}{}
		s.workers.Go(func() {
			defer func() {
				_ = c.Close()
				s.mu.Lock()
				delete(s.conns, c)
				s.mu.Unlock()
			}()
			_ = s.read(c)
		})
		s.mu.Unlock()
	}
}

// stop requires mu. Expiring reads lets handlers finish with already
// buffered bytes, then exit even when a sender leaves its connection idle.
func (s *Server) stop(err error) {
	if err != nil && s.err == nil {
		s.err = err
	}
	if !s.draining {
		s.draining = true
		_ = s.listener.Close()
		for c := range s.conns {
			_ = c.SetReadDeadline(time.Now())
		}
	}
}

// Close stops accepts and waits for admitted batches before returning.
func (s *Server) Close() error {
	s.mu.Lock()
	s.stop(nil)
	s.mu.Unlock()
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *Server) submit(batch []Point, receipt *Receipt) error {
	result, err := s.sink(batch, receipt)
	if err != nil {
		if !errors.Is(err, ErrRequest) {
			s.mu.Lock()
			s.stop(err)
			s.mu.Unlock()
		}
		return err
	}
	s.applied.Add(result.Applied)
	s.rejected.Add(result.Rejected)
	if result.Retry {
		s.retries.Add(1)
	}
	return nil
}

func (s *Server) read(c net.Conn) error {
	r := bufio.NewReaderSize(c, readBuffer)
	head, err := r.Peek(1)
	if err != nil {
		return err
	}
	switch head[0] {
	case 0:
		prefix, err := r.Peek(len(v2wire.Magic))
		if err != nil {
			return err
		}
		if string(prefix) == v2wire.Magic {
			return s.readAcknowledged(c, r)
		}
		return s.readStream(r)
	case 0x28:
		magic, _ := r.Peek(4)
		if string(magic) == "\x28\xb5\x2f\xfd" {
			z, err := zstd.NewReader(r, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxMemory(64<<20))
			if err != nil {
				return err
			}
			defer z.Close()
			return s.readPlain(bufio.NewReaderSize(z, readBuffer))
		}
	}
	return s.readPlain(r)
}

func (s *Server) readStream(r io.Reader) error {
	var preamble [codec.PreambleSize]byte
	if _, err := io.ReadFull(r, preamble[:]); err != nil {
		return err
	}
	flags, err := codec.ParsePreamble(preamble[:])
	if err != nil {
		return err
	}
	d, err := codec.NewDecoder(codec.Options{Flags: flags})
	if err != nil {
		return err
	}
	defer d.Close()
	// The decoder owns at most 64 MiB of dictionary storage. Cache one
	// string per wire ID (at most another 64 MiB of name bytes), and
	// submit at most 4096 points or 64 KiB of referenced name bytes
	// per application. Repeated names cannot amplify a single batch
	// into a large set of resolved keys in the sink.
	const batchRows = 4096
	batch := make([]Point, 0, batchRows)
	nameBytes := 0
	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		err := s.submit(batch, nil)
		clear(batch)
		batch, nameBytes = batch[:0], 0
		return err
	}
	for {
		var rejected error
		_, err := d.ReadFrame(r, func(_ uint32, name []byte, value float64, ts int64, slot *any) {
			if rejected != nil {
				return
			}
			if len(batch) == cap(batch) || nameBytes+len(name) > readBuffer {
				if rejected = flush(); rejected != nil {
					return
				}
			}
			n, ok := (*slot).(string)
			if !ok {
				n = string(name)
				*slot = n
			}
			batch = append(batch, Point{Name: n, Point: points.Point{Value: value, Timestamp: ts}})
			nameBytes += len(name)
		})
		if err != nil {
			return err
		}
		if rejected != nil {
			return rejected
		}
		if err := flush(); err != nil {
			return err
		}
	}
}

func (s *Server) readAcknowledged(c net.Conn, r io.Reader) error {
	for {
		f, err := v2wire.Read(r, s.key)
		if err != nil {
			return err
		}
		if f.Kind != v2wire.Data {
			return ErrRequest
		}
		batch, err := parseRequest(f.Body)
		if err != nil {
			s.invalid.Add(1)
			return err
		}
		receipt := Receipt{f.Position, sha256.Sum256(f.Body)}
		if err := s.submit(batch, &receipt); err != nil {
			return err
		}
		_ = c.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if err := v2wire.Write(c, f.Acknowledgement(), s.key); err != nil {
			return err
		}
	}
}
