package v2daemon

import (
	"context"
	"errors"

	"github.com/go-graphite/go-carbon/internal/nativearchive/v2core"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2read"
)

// OpenServing recovers the exclusive G41 owner and exposes a reader which sees
// applications as soon as they commit. Close the reader before the owner.
func OpenServing(ctx context.Context, root string) (*Store, *v2read.Reader, error) {
	writer, snapshots, err := v2core.OpenServingWriter(ctx, root)
	if err != nil {
		return nil, nil, err
	}
	reader, err := v2read.NewLive(ctx, snapshots)
	if err != nil {
		return nil, nil, errors.Join(err, writer.Close())
	}
	return &Store{writer: writer}, reader, nil
}
