//go:build !linux && !darwin && !dragonfly && !freebsd && !netbsd && !openbsd

package alertstore

import (
	"context"
	"errors"
	"os"
)

func lockBucket(context.Context, *os.File) error {
	return errors.New("conditional filesystem writes are unsupported on this OS")
}
