//go:build !linux && !darwin

package prompart

import "os"

func renamePart(root *os.Root, from, to string) error {
	// Platforms without an exclusive directory rename require external
	// writers to leave the destination alone during publication. A race
	// with another importer is safe because a published part is nonempty.
	if err := checkNewPart(root, to); err != nil {
		return err
	}
	return root.Rename(from, to)
}
