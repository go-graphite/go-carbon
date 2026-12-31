package storecopy

import (
	"os"

	"github.com/go-graphite/go-carbon/internal/filestamp"
)

// FileStamp identifies an already checksummed and synced staging file.
type FileStamp = filestamp.Stamp

func stamp(info os.FileInfo) (FileStamp, error) {
	return filestamp.FromInfo(info)
}
