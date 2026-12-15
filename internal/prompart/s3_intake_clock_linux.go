package prompart

import (
	"time"

	"golang.org/x/sys/unix"
)

func intakeProofClock() time.Duration {
	var now unix.Timespec
	if unix.ClockGettime(unix.CLOCK_BOOTTIME, &now) != nil {
		return 0
	}
	return time.Duration(now.Nano())
}
