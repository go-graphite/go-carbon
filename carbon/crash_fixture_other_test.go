//go:build unix && !darwin

package carbon

import "os"

func cloneCrashFixture(source, destination string) error {
	return os.CopyFS(destination, os.DirFS(source))
}
