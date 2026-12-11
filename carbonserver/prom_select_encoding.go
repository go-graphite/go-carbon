package carbonserver

import (
	"context"
	"io"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/go-graphite/go-carbon/internal/prom"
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

func writePromSelectResponse(ctx context.Context, w http.ResponseWriter, series []prom.SelectSeries, version byte, compressed bool) error {
	if !compressed {
		return prom.WriteSelectEncoding(ctx, w, series, version)
	}
	zw := selectZstdWriters.Get().(*selectZstdWriter)
	zw.Writer = w
	zw.encoder.Reset(zw)
	defer func() {
		zw.Writer = nil
		selectZstdWriters.Put(zw)
	}()
	w.Header().Set("Content-Encoding", "zstd")
	if err := prom.WriteSelectEncoding(ctx, zw.encoder, series, version); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return zw.encoder.Close()
}
