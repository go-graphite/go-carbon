//go:build !linux

package socketstats

import "net"

const supported = false

func sample(map[string]*net.TCPAddr) snapshot { return snapshot{} }

// ReceiveQueueBytes is unavailable outside Linux.
func ReceiveQueueBytes(*net.TCPAddr) (uint64, bool) { return 0, false }
