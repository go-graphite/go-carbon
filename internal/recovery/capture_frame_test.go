package recovery

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/go-graphite/go-carbon/internal/recovery/capturetest"
	"github.com/go-graphite/go-carbon/points"
	"github.com/klauspost/compress/zstd"
)

func TestCaptureFrameExactPrefixAndCorruption(t *testing.T) {
	ps := []*points.Points{points.OnePoint("same.timestamp", 1, 2).Add(3, 2), points.OnePoint("other.metric", -0.125, 100)}
	var raw []byte
	for _, p := range ps {
		raw = p.AppendBinary(raw)
	}
	enc, _ := zstd.NewWriter(nil)
	defer enc.Close()
	frame := capturetest.Encode(enc, raw, nil, 3)
	path := filepath.Join(t.TempDir(), "capture.bin")
	if err := os.WriteFile(path, frame, 0600); err != nil {
		t.Fatal(err)
	}
	var got []*points.Points
	visit := func(p *points.Points) { got = append(got, p) }
	if n, err := ReadCaptureFile(path, visit); n != 3 || err != nil || !reflect.DeepEqual(ps, got) {
		t.Fatal(n, err, got)
	}
	for cut := range len(frame) {
		got = nil
		r := io.MultiReader(bytes.NewReader(frame), bytes.NewReader(frame[:cut]))
		n, err := ReadCaptureReader(r, visit)
		if n != 3 || !reflect.DeepEqual(ps, got) || cut > 0 && !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) || cut == 0 && err != nil {
			t.Fatal(cut, n, err, got)
		}
	}
	for _, index := range []int{0, 4, 8, 12, 16, CaptureHeaderSize, len(frame) - 1} {
		bad := bytes.Clone(frame)
		bad[index] ^= 1
		n, err := ReadCaptureReader(bytes.NewReader(bad), func(*points.Points) { t.Error("corrupt frame applied") })
		if n != 0 || err == nil {
			t.Fatal(index, n, err)
		}
	}
}
