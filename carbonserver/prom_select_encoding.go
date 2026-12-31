package carbonserver

import (
	"context"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/klauspost/compress/zstd"
)

// gzip negotiation stays in the listener middleware. An explicit zstd coding
// opts into the Select writer; ordinary and wildcard codings use that middleware.
func acceptsSelectZstd(headers []string) bool {
	var zstdQ, gzipQ, identityQ float64
	for _, header := range headers {
		for item := range strings.SplitSeq(header, ",") {
			coding, params, err := mime.ParseMediaType(strings.TrimSpace(item))
			if err != nil {
				continue
			}
			q := 1.0
			if weight, ok := params["q"]; ok {
				q, err = strconv.ParseFloat(weight, 64)
				if err != nil || !(0 <= q && q <= 1) {
					continue
				}
			}
			switch coding {
			case "zstd":
				zstdQ = q
			case "gzip":
				gzipQ = q
			case "identity":
				identityQ = q
			}
		}
	}
	return zstdQ > 0 && zstdQ >= gzipQ && zstdQ >= identityQ
}

// The encoder retains its writer across Close. Clear the destination before
// returning it to the pool so it cannot retain the request or connection.
type selectZstdWriter struct {
	io.Writer
	encoder *zstd.Encoder
}

var selectZstdWriters = sync.Pool{New: func() any {
	enc, err := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest),
		zstd.WithEncoderConcurrency(1), zstd.WithWindowSize(256<<10))
	if err != nil {
		panic(err)
	}
	return &selectZstdWriter{encoder: enc}
}}

func writePromSelectResponse(ctx context.Context, w http.ResponseWriter, compressed bool, write func(io.Writer) error) error {
	if timed, ok := w.(*promWriteTimeoutWriter); ok {
		// A Select can take several write windows to send. Bound each write
		// and keep the request deadline as the ceiling for the whole stream.
		timed.streaming = true
		timed.requestDeadline, _ = ctx.Deadline()
	}
	if !compressed {
		return write(w)
	}
	zw := selectZstdWriters.Get().(*selectZstdWriter)
	zw.Writer = w
	zw.encoder.Reset(zw)
	defer func() {
		zw.Writer = nil
		selectZstdWriters.Put(zw)
	}()
	w.Header().Set("Content-Encoding", "zstd")
	if err := write(zw.encoder); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return zw.encoder.Close()
}
