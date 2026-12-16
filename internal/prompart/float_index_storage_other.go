//go:build !linux && !darwin

package prompart

func mapFloatIndex(int) []byte { return nil }

func protectFloatIndex([]byte) bool { return false }

func unmapFloatIndex([]byte) error { return nil }
