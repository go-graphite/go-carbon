//go:build !linux

package prompart

import (
	"context"
	"os"
)

type indexRowReader struct{}

func newIndexRowReader(*os.File, []byte, int) *indexRowReader { return nil }

func (*indexRowReader) read(context.Context, []rowRange, *imagePackedRuns) int { return 0 }
