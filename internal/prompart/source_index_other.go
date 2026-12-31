//go:build !linux && !darwin

package prompart

func dropSourceIndexPages([]byte) {}

func batchChunkReadersFit(string) bool { return false }
