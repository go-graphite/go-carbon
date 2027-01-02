package downsize

import (
	"testing"
	"time"
)

// spec: Copy response headers get at least 30 seconds and at most 90 seconds beyond the transfer idle timeout, so the idle timer fires first without leaving header reads unbounded.
func TestPerfCopyHeaderTimeout(t *testing.T) {
	t.Parallel()
	for _, idle := range []time.Duration{0, time.Second, 80 * time.Second, defaultTransferIdle, 5 * time.Minute} {
		slack := copyHeaderTimeout(idle) - idle
		if slack < 30*time.Second || slack > 90*time.Second {
			t.Fatalf("idle %s: header timeout slack %s outside [30s, 90s]", idle, slack)
		}
	}
}
