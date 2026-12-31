package carbonserver

import (
	"context"
	"errors"
	"io"
	"os"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/prom"
)

const (
	selectBatchBytes = 64 << 10
	selectBatchRows  = 128
	selectCopyBytes  = 32 << 10
)

// spoolHistorySelect encodes borrowed merge rows before the reader advances.
// A late source or wire rejection discards the staged reply before any header
// is published. Only batches that exceed the memory buffer spill to disk.
func spoolHistorySelect(ctx context.Context, history *prompart.HistoryReader, req prom.SelectRequest, limits promwire.QueryLimits, maxChunkBytes int64, histograms, offerChunks bool, compressionBytes int64) (*selectSpool, int64, bool, error) {
	lease := selectmem.From(ctx)
	if err := lease.Charge(ctx, selectBatchBytes+compressionBytes); err != nil {
		return nil, 0, false, err
	}
	spool := &selectSpool{batch: make([]byte, 2, selectBatchBytes)}
	spool.batch[0] = 0x08
	keep := false
	defer func() {
		if !keep {
			spool.close()
		}
	}()
	version, err := promwire.ValidateSelectEncoding(ctx, nil, histograms)
	if err != nil {
		return nil, 0, false, err
	}
	var frameBytes int64
	reserveFrame := func(n int64) error {
		n = 4 * (n + 64)
		if n > frameBytes {
			if err := lease.Charge(ctx, n-frameBytes); err != nil {
				return err
			}
			frameBytes = n
		}
		return nil
	}
	var chunkBytes int64
	var sourceChunks bool
	if offerChunks {
		var encoder promwire.SelectChunkFrameEncoder
		chunkBytes, err = history.VisitSelectChunkRows(ctx, req, limits, maxChunkBytes, func(row prom.SelectChunkSeries) error {
			if lease != nil {
				if err := reserveFrame(selectChunkFrameBytes(row)); err != nil {
					return err
				}
			}
			return finishSelectSpoolRow(encoder.Write(ctx, spool, row), spool)
		})
		if err == nil {
			sourceChunks = true
			version = prom.SelectSourceChunksVersion
			err = selectSpoolError(promwire.FinishSelectChunkEncoding(spool))
		} else if errors.Is(err, prompart.ErrSelectSourceChunksDeclined) {
			err = nil
		}
	}
	if err == nil && !sourceChunks {
		var encoder promwire.SelectFrameEncoder
		chunkBytes, err = history.VisitSelectRows(ctx, req, limits, maxChunkBytes, func(row prom.SelectSeries) error {
			if lease != nil {
				n, err := selectFrameBytes(ctx, row)
				if err != nil {
					return err
				}
				if err := reserveFrame(n); err != nil {
					return err
				}
			}
			v, err := promwire.ValidateSelectEncoding(ctx, []prom.SelectSeries{row}, histograms)
			if err != nil {
				return err
			}
			version = max(version, v)
			return finishSelectSpoolRow(encoder.Write(ctx, spool, row), spool)
		})
	}
	if err != nil {
		return nil, 0, false, err
	}
	if spool.file != nil {
		if err := spool.flush(); err != nil {
			return nil, 0, false, selectSpoolError(err)
		}
		if _, err := spool.file.WriteAt([]byte{version}, 1); err != nil {
			return nil, 0, false, selectSpoolError(err)
		}
		if _, err := spool.file.Seek(0, io.SeekStart); err != nil {
			return nil, 0, false, selectSpoolError(err)
		}
		spool.batch = nil
		lease.Release(selectBatchBytes)
		if err := lease.Charge(ctx, selectCopyBytes); err != nil {
			return nil, 0, false, err
		}
	} else {
		spool.batch[1] = version
	}
	keep = true
	lease.Release(frameBytes)
	return spool, chunkBytes, sourceChunks, nil
}

func finishSelectSpoolRow(err error, spool *selectSpool) error {
	if err == nil {
		spool.rows++
		if spool.rows == selectBatchRows {
			err = spool.flush()
		}
	}
	return selectSpoolError(err)
}

// selectSpool batches complete wire frames by row count and encoded bytes.
// A frame larger than the batch is written straight to the spool. The wire
// protocol already bounds the size of one frame.
type selectSpool struct {
	file  *os.File
	batch []byte
	rows  int
}

func (s *selectSpool) Write(p []byte) (int, error) {
	if len(p) > cap(s.batch)-len(s.batch) {
		if err := s.flush(); err != nil {
			return 0, err
		}
		if len(p) > cap(s.batch) {
			return s.file.Write(p)
		}
	}
	s.batch = append(s.batch, p...)
	return len(p), nil
}

func (s *selectSpool) flush() error {
	if s.file == nil {
		file, err := os.CreateTemp("", "go-carbon-select-*")
		if err != nil {
			return err
		}
		// The kernel reclaims an unlinked spool even after a process crash.
		if err := os.Remove(file.Name()); err != nil {
			_ = file.Close()
			_ = os.Remove(file.Name())
			return err
		}
		s.file = file
	}
	if _, err := s.file.Write(s.batch); err != nil {
		return err
	}
	s.batch = s.batch[:0]
	s.rows = 0
	return nil
}

func (s *selectSpool) close() {
	if s.file != nil {
		_ = s.file.Close()
	}
}

func (s *selectSpool) writeResponse(ctx context.Context, dst io.Writer) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if s.file == nil {
		_, err := dst.Write(s.batch)
		return err
	}
	_, err := io.CopyBuffer(dst, selectSpoolReader{ctx: ctx, Reader: s.file}, make([]byte, selectCopyBytes))
	return err
}

func selectSpoolError(err error) error {
	var disk *os.PathError
	if errors.As(err, &disk) {
		return selectmem.ErrRetry
	}
	return err
}

type selectSpoolReader struct {
	ctx context.Context
	io.Reader
}

func (r selectSpoolReader) Read(b []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(b)
}
