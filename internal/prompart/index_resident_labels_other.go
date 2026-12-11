//go:build !linux && !darwin

package prompart

import (
	"context"
	"os"
)

func (*labelResidency) load(context.Context, *mappedIndex, *os.File, indexFileIdentity, [imageSections][]byte) error {
	return nil
}
