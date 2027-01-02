package points

import (
	"testing"
	"time"
)

// spec: Plaintext gluing emits 2 chunks for 4 equal lines when each chunk has room for 2 lines.
func TestPerfGlueChunkSize(t *testing.T) {
	const line = "metric 1 1\n"
	input := make(chan *Points, 4)
	for range 4 {
		input <- OnePoint("metric", 1, 1)
	}
	close(input)
	chunks := 0
	Glue(nil, input, 2*len(line), time.Hour, func(data []byte) {
		chunks++
		if string(data) != line+line {
			t.Errorf("chunk %d: got %q, want two lines", chunks, data)
		}
	})
	if chunks != 2 {
		t.Fatalf("glued 4 lines in %d chunks, want 2", chunks)
	}
}
