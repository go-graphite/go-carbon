package main

import (
	"encoding/json"
	"errors"
	"io"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strconv"

	"github.com/go-graphite/go-carbon/internal/v2core"
	"github.com/go-graphite/go-carbon/internal/v2daemon"
)

type donorManifestPage struct {
	end  int
	next string
}

func donorManifest(snapshot v2core.PartSnapshot) (v2daemon.MoveManifest, map[int]donorManifestPage, error) {
	parts := snapshot.Parts
	header := v2daemon.MoveManifest{Files: len(parts)}
	if snapshot.Epoch != 0 {
		digest, err := snapshot.Digest()
		if err != nil {
			return v2daemon.MoveManifest{}, nil, err
		}
		header.Export = &v2daemon.MoveExport{Epoch: snapshot.Epoch, Manifest: digest}
	}
	pages := make(map[int]donorManifestPage)
	next := ""
	for end := len(parts); end > 0; {
		start := end
		// Reserve the envelope, linked digest and commas before encoding the page.
		bytes := 128
		for start > 0 && end-start < v2daemon.MoveBatchFiles {
			entry, err := json.Marshal(parts[start-1])
			if err != nil {
				return v2daemon.MoveManifest{}, nil, err
			}
			if bytes+len(entry)+1 >= v2daemon.MoveManifestBytes {
				break
			}
			bytes += len(entry) + 1
			start--
		}
		if start == end {
			return v2daemon.MoveManifest{}, nil, errors.New("move manifest entry is too large")
		}
		chunk := v2daemon.MoveManifestChunk{Parts: parts[start:end], Next: next}
		_, digest, err := chunk.Encode()
		if err != nil {
			return v2daemon.MoveManifest{}, nil, err
		}
		pages[start] = donorManifestPage{end: end, next: next}
		next, end = digest, start
	}
	header.Root = next
	return header, pages, nil
}

func openPinnedPart(dir, id string, size int64) (*os.File, error) {
	f, err := os.Open(filepath.Join(dir, id+".part"))
	if err != nil {
		return nil, errors.New("part unavailable")
	}
	st, err := f.Stat()
	if err != nil || st.Size() != size {
		return nil, errors.Join(errors.New("pinned part changed"), f.Close())
	}
	return f, nil
}

func serveMoveFiles(w http.ResponseWriter, r *http.Request, dir string, sizes map[string]int64) {
	var ids []string
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10)).Decode(&ids); err != nil ||
		len(ids) == 0 || len(ids) > v2daemon.MoveBatchFiles {
		http.Error(w, "invalid move file batch", http.StatusBadRequest)
		return
	}
	var total int64
	for _, id := range ids {
		n, ok := sizes[id]
		if !ok || n < 0 || n > math.MaxInt64-total {
			http.Error(w, "unknown or oversized move file", http.StatusBadRequest)
			return
		}
		total += n
	}
	w.Header().Set("Content-Length", strconv.FormatInt(total, 10))
	for _, id := range ids {
		n := sizes[id]
		f, err := openPinnedPart(dir, id, n)
		if err != nil {
			panic(http.ErrAbortHandler)
		}
		_, err = io.CopyN(w, f, n)
		if errors.Join(err, f.Close()) != nil {
			panic(http.ErrAbortHandler)
		}
	}
}
