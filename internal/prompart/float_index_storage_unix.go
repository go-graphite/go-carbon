//go:build linux || darwin

package prompart

import "golang.org/x/sys/unix"

func mapFloatIndex(size int) []byte {
	data, err := unix.Mmap(-1, 0, size, unix.PROT_READ|unix.PROT_WRITE, unix.MAP_PRIVATE|unix.MAP_ANON)
	if err != nil {
		return nil
	}
	return data
}

func protectFloatIndex(data []byte) bool {
	return unix.Mprotect(data, unix.PROT_READ) == nil
}

func unmapFloatIndex(data []byte) error {
	return unix.Munmap(data)
}
