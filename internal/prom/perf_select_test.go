package prom

import (
	"bytes"
	"encoding/binary"
	"testing"

	publicprom "github.com/go-graphite/go-carbon/prom"
)

// spec: The select wire accepts frames no larger than 256 MiB.
func TestPerfSelectFrameLimit(t *testing.T) {
	const limit = 256 << 20
	if MaxSelectFrame != limit {
		t.Fatalf("select frame limit = %d bytes, want %d", MaxSelectFrame, limit)
	}
	header := binary.AppendUvarint([]byte{0x08, publicprom.SelectSourceChunksVersion, 0x12}, limit+1)
	if _, err := publicprom.ReadSelectChunks(bytes.NewReader(header)); err == nil || err.Error() != "invalid source chunk Select frame size" {
		t.Fatalf("oversized header was not rejected before reading the payload: %v", err)
	}
}
