package prometheus

import (
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"net/http"
	"os"
	"testing"
)

func recordedOTLPBenchmarkBodies(b *testing.B) ([][]byte, int64) {
	b.Helper()
	path := os.Getenv("OTLP_RECORDED_PACK")
	if path == "" {
		b.Skip("set OTLP_RECORDED_PACK to the prepared recording on the replay host")
	}
	pack, err := os.Open(path)
	if err != nil {
		b.Fatal(err)
	}
	defer pack.Close()
	bodies := make([][]byte, 12)
	var total int64
	var header [8]byte
	for i := range bodies {
		if _, err := io.ReadFull(pack, header[:]); err != nil {
			b.Fatal(err)
		}
		size := binary.LittleEndian.Uint32(header[:4])
		if size == 0 || size > 4<<20 {
			b.Fatalf("invalid record size %d", size)
		}
		bodies[i] = make([]byte, size)
		if _, err := io.ReadFull(pack, bodies[i]); err != nil {
			b.Fatal(err)
		}
		total += int64(size)
	}
	return bodies, total / int64(len(bodies))
}

func BenchmarkOTLPRecordedGaugeDecode(b *testing.B) {
	bodies, size := recordedOTLPBenchmarkBodies(b)
	ctx := context.Background()
	settings, err := (OTLPOptions{}).settings(4 << 20)
	if err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.SetBytes(size)
	for i := 0; b.Loop(); i++ {
		if _, ok := decodeOTLPGauges(ctx, bodies[i%len(bodies)], settings); !ok {
			b.Fatal("recorded request did not use the gauge decoder")
		}
	}
}

func BenchmarkOTLPRecordedBodyRead(b *testing.B) {
	bodies, size := recordedOTLPBenchmarkBodies(b)
	b.ReportAllocs()
	b.SetBytes(size)
	for i := 0; b.Loop(); i++ {
		body := bodies[i%len(bodies)]
		req := &http.Request{Body: io.NopCloser(bytes.NewReader(body)), ContentLength: int64(len(body))}
		if got, err := readOTLPBody(nil, req, otlpProtobuf, "", 4<<20, nil); err != nil || len(got) != len(body) {
			b.Fatalf("read returned %d bytes, %v", len(got), err)
		}
	}
}
