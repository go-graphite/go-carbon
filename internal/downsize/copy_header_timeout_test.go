package downsize

import (
	"testing"
	"time"
)

// Copy response headers have a 90-second deadline floor and at least 30 seconds of slack over the idle timeout.
func TestPerfCopyHeaderTimeout(t *testing.T) {
	t.Parallel()
	for _, idle := range []time.Duration{0, time.Second, 80 * time.Second, defaultTransferIdle, 5 * time.Minute} {
		want := max(90*time.Second, idle+30*time.Second)
		if got := copyHeaderTimeout(idle); got != want {
			t.Fatalf("idle %s: header timeout %s, want %s", idle, got, want)
		}
	}
	if copyDefaultBatchBytes != 16<<20 {
		t.Fatalf("default batch bytes %d", copyDefaultBatchBytes)
	}
}
