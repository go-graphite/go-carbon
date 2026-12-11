//go:build !linux && !darwin

package prompart

import (
	"errors"
	"os"
)

func mapIndexFile(_ *os.Root, _ string) (*os.File, []byte, func() error, error) {
	return nil, nil, nil, errors.ErrUnsupported
}
