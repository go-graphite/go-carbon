package carbonserver

import (
	"bufio"
	"context"
	"errors"
	"io"
	"os"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/prom"
)

// spoolHistorySelect collects only the current merge rows and encoder buffers.
// Complete the source-limit and frame checks before committing the HTTP status.
// An unavailable spool falls back to exclusive materialization.
func spoolHistorySelect(ctx context.Context, history *prompart.HistoryReader, req prom.SelectRequest, limits promwire.QueryLimits, maxChunkBytes int64, histograms, offerChunks bool, compressionBytes int64) (*os.File, int64, bool, error) {
	lease := selectmem.From(ctx)
	const bufferBytes = 64 << 10
	scratch := int64(bufferBytes+(32<<10)) + compressionBytes
	if err := lease.Charge(ctx, scratch); err != nil {
		return nil, 0, false, err
	}
	file, err := os.CreateTemp("", "go-carbon-select-*")
	if err != nil {
		return nil, 0, false, selectmem.ErrRetry
	}
	keep := false
	defer func() {
		if !keep {
			_ = file.Close()
		}
	}()
	// An unlinked file is reclaimed on any exit, including a process crash.
	if err := os.Remove(file.Name()); err != nil {
		defer os.Remove(file.Name())
		return nil, 0, false, selectmem.ErrRetry
	}
	buffer := bufio.NewWriterSize(file, bufferBytes)
	version, err := promwire.ValidateSelectEncoding(ctx, nil, histograms)
	if err != nil {
		return nil, 0, false, err
	}
	if _, err := buffer.Write([]byte{0x08, version}); err != nil {
		return nil, 0, false, selectmem.ErrRetry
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
			if err := reserveFrame(selectChunkFrameBytes(row)); err != nil {
				return err
			}
			return selectSpoolError(encoder.Write(ctx, buffer, row))
		})
		if err == nil {
			sourceChunks = true
			version = prom.SelectSourceChunksVersion
			err = selectSpoolError(promwire.FinishSelectChunkEncoding(buffer))
		} else if errors.Is(err, prompart.ErrSelectSourceChunksDeclined) {
			err = nil
		}
	}
	if err == nil && !sourceChunks {
		var encoder promwire.SelectFrameEncoder
		chunkBytes, err = history.VisitSelectRows(ctx, req, limits, maxChunkBytes, func(row prom.SelectSeries) error {
			n, err := selectFrameBytes(ctx, row)
			if err != nil {
				return err
			}
			if err := reserveFrame(n); err != nil {
				return err
			}
			v, err := promwire.ValidateSelectEncoding(ctx, []prom.SelectSeries{row}, histograms)
			if err != nil {
				return err
			}
			version = max(version, v)
			return selectSpoolError(encoder.Write(ctx, buffer, row))
		})
	}
	if err != nil {
		return nil, 0, false, err
	}
	if err := buffer.Flush(); err != nil {
		return nil, 0, false, selectmem.ErrRetry
	}
	if _, err := file.WriteAt([]byte{version}, 1); err != nil {
		return nil, 0, false, selectmem.ErrRetry
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		return nil, 0, false, selectmem.ErrRetry
	}
	keep = true
	lease.Release(int64(bufferBytes) + frameBytes)
	return file, chunkBytes, sourceChunks, nil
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
