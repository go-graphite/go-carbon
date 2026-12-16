package prompart

import (
	"bytes"
	"io"
	"testing"
)

func TestPartFrameEncoderCompatibility(t *testing.T) {
	row := []byte("__name__=request_duration_seconds,method=GET,status=200\x00")
	raw := bytes.Repeat(row, dataBlockSize/len(row)+2)
	for _, tc := range []struct {
		name      string
		newWriter func(io.Writer) (*partFrameWriter, error)
	}{
		{"previous", newPartFrameWriter},
		{"current index", newIntakeIndexFrameWriter},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var encoded bytes.Buffer
			w, err := tc.newWriter(&encoded)
			if err != nil {
				t.Fatal(err)
			}
			defer w.enc.Close()

			if _, err := w.Write(raw); err != nil {
				t.Fatal(err)
			}
			if err := w.flush(); err != nil {
				t.Fatal(err)
			}
			r, err := newPartFrameReader(&encoded)
			if err != nil {
				t.Fatal(err)
			}
			defer r.dec.Close()

			got, err := io.ReadAll(r)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, raw) {
				t.Fatalf("read %d bytes with different contents, want %d", len(got), len(raw))
			}
		})
	}
}
