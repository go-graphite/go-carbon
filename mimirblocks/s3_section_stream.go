package mimirblocks

import (
	"context"
	"errors"
	"fmt"
	"io"

	"github.com/aws/aws-sdk-go-v2/aws"
)

const sectionCopyBuffer = 1 << 20

// writeSectionRange writes into an unpublished sidecar. Retries overwrite the
// same extent from its start, under the same object identity and GET budget.
func (o *remoteObject) writeSectionRange(ctx context.Context, dst io.WriterAt, dstOffset, offset, length int64) error {
	if err := o.acquireRange(ctx, offset, length, sectionRunBytes); err != nil {
		return err
	}
	defer func() { <-o.pages.gets }()
	buf := make([]byte, min(sectionCopyBuffer, length))
	retry, err := o.copySectionBody(ctx, dst, dstOffset, offset, length, buf)
	if retry && ctx.Err() == nil {
		_, err = o.copySectionBody(ctx, dst, dstOffset, offset, length, buf)
	}
	if err != nil {
		return fmt.Errorf("%s: %w", o.key, err)
	}
	return nil
}

func (o *remoteObject) copySectionBody(ctx context.Context, dst io.WriterAt, dstOffset, offset, length int64, buf []byte) (retry bool, err error) {
	out, err := o.bucket.readObject(ctx, o.key, o.etag, boundedObjectRange(offset, length))
	if err != nil {
		return false, objectError(err)
	}
	defer out.Body.Close()
	if aws.ToString(out.ETag) != o.etag {
		return false, errors.New("S3 object ETag changed")
	}
	if aws.ToString(out.ContentRange) != fmt.Sprintf("bytes %d-%d/%d", offset, offset+length-1, o.size) {
		return false, errors.New("invalid S3 content range")
	}
	if out.ContentLength != nil && *out.ContentLength != length {
		return false, errors.New("invalid S3 content length")
	}
	for remaining := length; remaining > 0; {
		part := buf[:min(int64(len(buf)), remaining)]
		if _, err := io.ReadFull(out.Body, part); err != nil {
			return true, err
		}
		if _, err := dst.WriteAt(part, dstOffset); err != nil {
			return false, err
		}
		dstOffset += int64(len(part))
		remaining -= int64(len(part))
	}
	return false, checkObjectEOF(out.Body)
}
