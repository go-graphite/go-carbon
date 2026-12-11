package prom

import (
	"bufio"
	"context"
	"io"

	"google.golang.org/protobuf/encoding/protowire"
)

// WriteLabelResponse streams a v1 discovery response, one string per frame.
func WriteLabelResponse(ctx context.Context, dst io.Writer, values []string) error {
	w := bufio.NewWriterSize(dst, 64<<10)
	if _, err := w.Write([]byte{0x08, selectVersion}); err != nil {
		return err
	}
	for _, value := range values {
		if err := ctx.Err(); err != nil {
			return err
		}
		var header [20]byte
		b := protowire.AppendTag(header[:0], 3, protowire.BytesType)
		b = protowire.AppendVarint(b, uint64(len(value)))
		if _, err := w.Write(b); err != nil {
			return err
		}
		if _, err := w.WriteString(value); err != nil {
			return err
		}
	}
	return w.Flush()
}
