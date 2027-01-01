package http

import "testing"

// The HTTP receiver defaults to a 64 MiB request body limit.
func TestPerfHTTPReceiverBodyLimit(t *testing.T) {
	if got := NewOptions().MaxMessageSize; got != 64<<20 {
		t.Fatalf("default HTTP receiver body limit: %d bytes", got)
	}
}
