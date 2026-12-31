// Package filesync provides file and directory durability barriers.
package filesync

import "os"

// Sync runs the original durability operation. A test binary may install
// a hook before opening any stores. The hook must handle concurrent calls
// and delegate to the original operation outside its private fixtures.
var Sync = func(_ string, f interface{ Sync() error }) error {
	return f.Sync()
}

// File synchronizes an open file or directory.
func File(f *os.File) error {
	return Sync(f.Name(), f)
}
