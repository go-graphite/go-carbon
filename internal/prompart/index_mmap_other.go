//go:build !linux && !darwin

package prompart

import (
	"errors"
	"os"
)

func mapIndexFile(_ *os.Root, _ string) (*os.File, []byte, func() error, error) {
	return nil, nil, nil, errors.ErrUnsupported
}

func identifyIndexFile(_ *os.File) (indexFileIdentity, error) {
	return indexFileIdentity{}, errors.ErrUnsupported
}

func openIndexReceipt(_ *os.Root, _ string) (*os.File, error) {
	return nil, errors.ErrUnsupported
}
