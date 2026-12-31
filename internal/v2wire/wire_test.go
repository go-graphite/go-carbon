package v2wire

import (
	"bytes"
	"encoding/hex"
	"io"
	"os"
	"slices"
	"testing"
)

type shortWriter struct{ io.Writer }

func (w shortWriter) Write(b []byte) (int, error) { return w.Writer.Write(b[:min(3, len(b))]) }

func TestRequestFixture(t *testing.T) {
	key := bytes.Repeat([]byte{0x5a}, 32)
	f := Frame{Position: Position{Stream: [16]byte{1, 2}, Sequence: 1}, Kind: Data, Body: []byte("fixture.metric -0 42\r\n")}
	hexData, err := os.ReadFile("testdata/request-v1.hex")
	if err != nil {
		t.Fatal(err)
	}
	golden, err := hex.DecodeString(string(bytes.TrimSpace(hexData)))
	if err != nil {
		t.Fatal(err)
	}
	var packet bytes.Buffer
	if err := Write(shortWriter{&packet}, f, key); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(packet.Bytes(), golden) {
		t.Fatalf("changed frame: %x", packet.Bytes())
	}
	for i := range golden {
		if _, err := Read(bytes.NewReader(golden[:i]), key); err == nil {
			t.Fatalf("acknowledged truncated frame at byte %d", i)
		}
	}
	tampered := slices.Clone(golden)
	tampered[headerSize] ^= 1
	if _, err := Read(bytes.NewReader(tampered), key); err == nil {
		t.Fatal("accepted unauthenticated payload")
	}
	got, err := Read(&packet, key)
	if err != nil || got.Position != f.Position || got.Kind != Data || !bytes.Equal(got.Body, f.Body) {
		t.Fatalf("frame = %+v, %v", got, err)
	}
	ack := got.Acknowledgement()
	if err := Write(&packet, ack, key); err != nil {
		t.Fatal(err)
	}
	reply, err := Read(&packet, key)
	if err != nil || reply.Position != f.Position || reply.Kind != Ack || !bytes.Equal(reply.Body, ack.Body) {
		t.Fatalf("ack = %+v, %v", reply, err)
	}
}
