package prom_test

import (
	"bytes"
	"testing"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/prompb"
)

func TestSelectSourceChunksWire(t *testing.T) {
	rows := []prom.SelectChunkSeries{{
		Labels: labels.FromStrings("__name__", "a"),
		Chunks: []prompb.Chunk{
			{MinTimeMs: -10, MaxTimeMs: 20, Type: prompb.Chunk_XOR, Data: []byte{0, 1, 2}},
			{MinTimeMs: 40, MaxTimeMs: 40, Type: prompb.Chunk_HISTOGRAM, Data: []byte{0, 1, 3}},
			{MinTimeMs: 41, MaxTimeMs: 50, Type: prompb.Chunk_FLOAT_HISTOGRAM, Data: []byte{0, 2, 4}},
		},
	}, {
		Labels: labels.FromStrings("__name__", "b"),
		Chunks: []prompb.Chunk{{Type: prompb.Chunk_XOR, Data: []byte{0, 1, 5}}},
	}}
	var body bytes.Buffer
	ctx := t.Context()
	if err := promwire.ValidateSelectChunkEncoding(ctx, rows); err != nil {
		t.Fatal(err)
	}
	if err := promwire.WriteSelectChunkEncoding(ctx, &body, rows); err != nil {
		t.Fatal(err)
	}
	got, err := prom.ReadSelectChunks(bytes.NewReader(body.Bytes()))
	if err != nil || len(got) != len(rows) {
		t.Fatalf("read got %v, %v", got, err)
	}
	for i, row := range got {
		if !labels.Equal(row.Labels, rows[i].Labels) || len(row.Chunks) != len(rows[i].Chunks) {
			t.Fatalf("row %d: %+v", i, row)
		}
		for j := range row.Chunks {
			a, b := row.Chunks[j], rows[i].Chunks[j]
			if a.MinTimeMs != b.MinTimeMs || a.MaxTimeMs != b.MaxTimeMs || a.Type != b.Type || !bytes.Equal(a.Data, b.Data) {
				t.Fatalf("chunk %d/%d: got %+v, want %+v", i, j, a, b)
			}
		}
	}
	for i := range body.Len() {
		if _, err := prom.ReadSelectChunks(bytes.NewReader(body.Bytes()[:i])); err == nil {
			t.Fatalf("accepted truncated body of %d bytes", i)
		}
	}
	body.WriteByte(0)
	if _, err := prom.ReadSelectChunks(&body); err == nil {
		t.Fatal("accepted trailing data")
	}
	body.Reset()
	if err := promwire.WriteSelectResponse(ctx, &body, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := prom.ReadSelectChunks(&body); err == nil {
		t.Fatal("source decoder accepted a legacy response")
	}
	body.Reset()
	if err := promwire.WriteSelectChunkEncoding(ctx, &body, nil); err != nil {
		t.Fatal(err)
	}
	if got, err := prom.ReadSelectChunks(&body); got == nil || len(got) != 0 || err != nil {
		t.Fatalf("empty v6 = %v, %v", got, err)
	}
}
