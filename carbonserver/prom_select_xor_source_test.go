package carbonserver

import (
	"bytes"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	promwire "github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/prom/selectmem"
	"github.com/go-graphite/go-carbon/internal/prompart"
	"github.com/go-graphite/go-carbon/prom"
	"github.com/prometheus/prometheus/model/labels"
	"github.com/prometheus/prometheus/storage"
	"github.com/prometheus/prometheus/tsdb/chunkenc"
	"github.com/prometheus/prometheus/tsdb/chunks"
	"github.com/prometheus/prometheus/tsdb/index"
)

func TestPromSelectXORSourceSeries(t *testing.T) {
	block := writeXORSourceSeriesBlock(t)
	root := t.TempDir()
	_, err := prompart.ImportBatch(t.Context(), prompart.BatchImportOptions{
		Source: block, Tenant: selectFixtureTenant, Root: root,
		BatchSeries: prompart.DefaultBatchSeries, PartBytes: prompart.DefaultPartBytes,
	})
	selectMust(t, err)
	imported, err := prompart.OpenReaderWithOptions(t.Context(), root, prompart.ReaderOptions{})
	selectMust(t, err)
	history, err := prompart.OpenHistoryReader(t.Context(), map[string]string{selectFixtureTenant: filepath.Dir(block)})
	selectMust(t, err)
	partsListener, historyListener := NewCarbonserverListener(nil), NewCarbonserverListener(nil)
	partsListener.SetPromParts(imported)
	historyListener.SetPromHistory(history)
	budget := selectmem.New(1 << 20)
	historyListener.SetPromSelectMemoryBudget(budget)
	t.Cleanup(func() {
		selectMust(t, partsListener.Stop())
		selectMust(t, historyListener.Stop())
	})

	var importedXOR []byte
	for _, tc := range []struct {
		name           string
		listener       *CarbonserverListener
		legacyMetadata bool
	}{{"imported", partsListener, true}, {"file mount", historyListener, false}} {
		t.Run(tc.name, func(t *testing.T) {
			handler := tc.listener.newHTTPMux()
			request := prom.SelectRequest{Tenant: selectFixtureTenant, Start: 20, End: 30}
			selectRows := func(mode string, metadata bool) *httptest.ResponseRecorder {
				t.Helper()
				headers := make(http.Header)
				if mode != "" {
					headers.Set(prom.SelectChunksHeader, mode)
				}
				if metadata {
					headers.Set(prom.SelectMetadataHeader, "chunks")
				}
				out := httptest.NewRecorder()
				handler.ServeHTTP(out, windowSelectRequest(t.Context(), request, headers))
				if out.Code != http.StatusOK {
					t.Fatalf("Select returned HTTP %d: %s", out.Code, out.Body)
				}
				return out
			}

			legacy := selectRows("", true)
			unknown := selectRows("unsupported-chunk-mode", true)
			keepsSource := func(out *httptest.ResponseRecorder) bool {
				for token := range strings.SplitSeq(out.Header().Get(prom.SelectDemandCapabilitiesHeader), ",") {
					if strings.TrimSpace(token) == prom.SelectSourceSeriesCapability {
						return true
					}
				}
				return false
			}
			if !bytes.Equal(legacy.Body.Bytes(), unknown.Body.Bytes()) ||
				legacy.Header().Get(prom.SelectChunksHeader) != "" ||
				keepsSource(legacy) != tc.legacyMetadata {
				t.Fatalf("legacy response changed: %v / %v", legacy.Header(), unknown.Header())
			}
			plain := selectRows("xor", true)
			if plain.Header().Get(prom.SelectChunksHeader) != "" ||
				keepsSource(plain) {
				t.Fatalf("plain XOR negotiation changed: %v", plain.Header())
			}
			streamed := budget.Stats().Streamed
			offered := selectRows(prom.SelectXORSourceSeriesMode, true)
			if offered.Header().Get(prom.SelectChunksHeader) != prom.SelectXORSourceSeriesMode ||
				!keepsSource(offered) {
				t.Fatalf("source-series XOR negotiation failed: %v", offered.Header())
			}
			data := offered.Body.Bytes()
			if !bytes.HasPrefix(data, []byte{8, promwire.SelectXORVersion}) {
				t.Fatalf("expected v5: %x", data)
			}
			active, rest := selectTakeField(t, data[2:], 2)
			empty, end := selectTakeField(t, rest, 2)
			for range 2 {
				_, active = selectTakeField(t, active, 1)
				_, empty = selectTakeField(t, empty, 1)
			}
			xor, active := selectTakeField(t, active, 6)
			if len(active) != 0 || len(empty) != 0 || !bytes.Equal(end, []byte{0x20, 1}) {
				t.Fatalf("unexpected row or completion: active=%x empty=%x end=%x", active, empty, end)
			}
			if !bytes.Equal(plain.Body.Bytes(), append(bytes.Clone(data[:len(data)-len(rest)]), end...)) {
				t.Fatalf("plain XOR does not match the same populated frame")
			}
			size, n := binary.Uvarint(xor)
			if n <= 0 || size != uint64(len(xor)-n) {
				t.Fatalf("invalid XOR chunk %x", xor)
			}
			chunk, err := chunkenc.FromData(chunkenc.EncXOR, xor[n:])
			selectMust(t, err)
			it := chunk.Iterator(nil)
			if it.Next() != chunkenc.ValFloat {
				t.Fatalf("missing sample: %v", it.Err())
			}
			if ts, v := it.At(); ts != 25 || v != 1 || it.Next() != chunkenc.ValNone || it.Err() != nil {
				t.Fatalf("unexpected sample %d %v: %v", ts, v, it.Err())
			}
			if tc.legacyMetadata {
				importedXOR = bytes.Clone(data)
			} else if !bytes.Equal(data, importedXOR) || budget.Stats().Streamed != streamed+1 {
				t.Fatalf("bounded and materialized encodings differ, or bounded path was bypassed: %+v", budget.Stats())
			}

			// A request with only source rows still carries their labels.
			request.Start, request.End = 50, 60
			onlyEmpty := selectRows(prom.SelectXORSourceSeriesMode, true)
			data = onlyEmpty.Body.Bytes()
			if !bytes.HasPrefix(data, []byte{8, 1}) || onlyEmpty.Header().Get(prom.SelectChunksHeader) != "" ||
				!keepsSource(onlyEmpty) {
				t.Fatalf("all-empty response: %v %x", onlyEmpty.Header(), data)
			}
			data = data[2:]
			for range 2 {
				row, rest := selectTakeField(t, data, 2)
				for range 2 {
					_, row = selectTakeField(t, row, 1)
				}
				if len(row) != 0 {
					t.Fatalf("all-empty response has sample fields %x", row)
				}
				data = rest
			}
			if len(data) != 0 {
				t.Fatalf("unexpected all-empty response suffix %x", data)
			}
		})
	}
}

func writeXORSourceSeriesBlock(t *testing.T) string {
	t.Helper()
	const id = "00000000000000000000000005"
	block := filepath.Join(t.TempDir(), id)
	selectMust(t, os.Mkdir(block, 0700))
	selectMust(t, os.WriteFile(filepath.Join(block, "meta.json"), []byte(`{"ulid":"`+id+`","version":1,"minTime":1,"maxTime":101}`), 0600))
	cw, err := chunks.NewWriter(filepath.Join(block, "chunks"))
	selectMust(t, err)
	t.Cleanup(func() { _ = cw.Close() })
	iw, err := index.NewWriter(t.Context(), filepath.Join(block, "index"))
	selectMust(t, err)
	t.Cleanup(func() { _ = iw.Close() })
	for _, symbol := range []string{"__name__", "active", "demo", "empty", "id"} {
		selectMust(t, iw.AddSymbol(symbol))
	}
	for i, id := range []string{"active", "empty"} {
		chunk := chunkenc.NewXORChunk()
		app, err := chunk.Appender()
		selectMust(t, err)
		app.Append(0, 10, 0)
		if id == "active" {
			app.Append(0, 25, 1)
		}
		app.Append(0, 80, 2)
		meta := []chunks.Meta{{Chunk: chunk, MinTime: 10, MaxTime: 80}}
		selectMust(t, cw.WriteChunks(meta...))
		selectMust(t, iw.AddSeries(storage.SeriesRef(i+1), labels.FromStrings("__name__", "demo", "id", id), meta...))
	}
	selectMust(t, iw.Close())
	selectMust(t, cw.Close())
	return block
}
