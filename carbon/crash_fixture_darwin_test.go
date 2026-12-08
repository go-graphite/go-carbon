package carbon

import (
	"os"

	"golang.org/x/sys/unix"
)

func cloneCrashFixture(source, destination string) error {
	// The closed store is small, but cloning also avoids opening each file
	// and copying its data. Each destination can then be opened for writing.
	if err := unix.Clonefile(source, destination, 0); err == nil {
		return nil
	}
	return os.CopyFS(destination, os.DirFS(source))
}
