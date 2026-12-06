package buckyd

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime"
	"strconv"
	"time"

	"github.com/go-graphite/go-carbon/internal/storehttp"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
)

// Bulk requests use root namespace authorization once per batch. A scoped
// token cannot turn a batch endpoint into an escape from its metric scope.
func (s *Service) bulk(w http.ResponseWriter, r *http.Request) {
	op := map[string]string{"/v1/transfer/export": "read", "/v1/transfer/import": "update", "/v1/transfer/pull": "update", "/v1/transfer/sync": "update", "/v1/transfer/verify": "read", "/v1/transfer/delete": "delete", "/v1/transfer/stage-delete": "delete", "/v1/transfer/stage-copy": "update", "/v1/transfer/pending-delete": "read", "/v1/transfer/check-staged": "read", "/v1/transfer/retire": "delete", "/v1/transfer/status": "read", "/v1/transfer/list": "read", "/v1/transfer/digest": "read", "/v1/transfer/scan-digest": "read"}[r.URL.Path]
	if op == "" {
		http.NotFound(w, r)
		return
	}
	if (r.URL.Path == "/v1/transfer/status" || r.URL.Path == "/v1/transfer/list") && r.Method == http.MethodGet {
	} else if r.Method != http.MethodPost {
		writeError(w, errors.New("POST required"), 405)
		return
	}
	if err := s.allowedRoot(op, r); err != nil {
		writeError(w, err, 403)
		return
	}
	// A sync whose source resolves back to this daemon (a hostname alias of
	// the target) would compare the store with itself, report every name
	// equal and authorize deleting the only copy.
	if r.Header.Get(syncOriginHeader) == s.proofEpoch {
		writeError(w, errSelfTransfer, http.StatusMisdirectedRequest)
		return
	}
	if op != "read" {
		s.copyMu.RLock()
		defer s.copyMu.RUnlock()
		if s.StoreCopyActive() {
			// 409 on sync means one conflicting name the caller can isolate by
			// splitting its batch; the store-wide fence is not that.
			status := http.StatusConflict
			if r.URL.Path == "/v1/transfer/sync" {
				status = http.StatusLocked
			}
			w.Header().Set(storeFenceHeader, "store-copy")
			writeError(w, errors.New("administrative metric mutations are fenced by whole-store copy"), status)
			return
		}
	}
	pulls := r.URL.Path == "/v1/transfer/pull" || r.URL.Path == "/v1/transfer/sync"
	if pulls {
		if err := s.allowedRoot("read", r); err != nil {
			writeError(w, err, 403)
			return
		}
	}
	if r.URL.Path == "/v1/transfer/import" || pulls {
		stats := s.store.Stats()
		if transferPressure(stats, s.store.TransferL0StopWrites(), s.TransferMaxCompactionDebt(), transferDebtGuardOff(r)) {
			writeError(w, errors.New("target storage pressure; import paused"), 429)
			return
		}
	}
	if r.URL.Path == "/v1/transfer/status" {
		w.Header().Set("Content-Type", "application/json")
		hostname, _ := os.Hostname()
		_ = json.NewEncoder(w).Encode(struct {
			chunkstore.Stats
			ReadOnlySource         bool
			MaxTransfers           int
			L0StopWrites           int64
			MaxBodyBytes           int64
			StoreFormat            int
			Protocol               int
			Hostname               string
			CPULimit               int
			PendingDeleteBatches   bool
			StagedCopyVerification bool
			Sync                   bool
			SyncRecover            bool // /v1/transfer/sync accepts Recover
			ListActivity           bool // /v1/transfer/list accepts changed_since
			// ScanDigest lists /v1/transfer/scan-digest modes; absent on older stores.
			ScanDigest         []string `json:",omitempty"`
			ScanDigestMaxNames int      `json:",omitempty"`
			ScanDigestWorkers  int      `json:",omitempty"`
		}{s.store.Stats(), s.store.ReadOnly(), s.MaxTransfers(), s.store.TransferL0StopWrites(), s.config.MaxBodyBytes, s.store.TransferFormat(), 1, hostname, runtime.GOMAXPROCS(0), true, true, true, true, true, []string{ScanDigestMode, ScanDigestStepMode}, chunkstore.MaxScanNames, scanMaxWorkers()})
		return
	}
	if !s.acquireTransfer() {
		writeError(w, errors.New("too many concurrent transfers"), 429)
		return
	}
	defer s.releaseTransfer()
	r.Body = http.MaxBytesReader(w, r.Body, s.config.MaxBodyBytes)
	reply := func(value any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(value)
	}
	replyProofs := func(proofs []chunkstore.TransferProof) {
		if r.Header.Get("Accept") != chunkstore.TransferProofContentType {
			reply(proofs)
			return
		}
		data, err := chunkstore.EncodeTransferProofs(proofs)
		if err != nil {
			writeError(w, err, 500)
			return
		}
		w.Header().Set("Content-Type", chunkstore.TransferProofContentType)
		_, _ = w.Write(data)
	}
	decode := func(value any) bool {
		d := json.NewDecoder(r.Body)
		d.DisallowUnknownFields()
		if err := d.Decode(value); err != nil {
			code := 400
			var limit *http.MaxBytesError
			if errors.As(err, &limit) {
				code = 413
			}
			writeError(w, err, code)
			return false
		}
		var extra any
		if err := d.Decode(&extra); err != io.EOF {
			writeError(w, errors.New("trailing JSON data"), bodyErrorStatus(err))
			return false
		}
		return true
	}
	fail := func(err error) {
		code := 500
		if errors.Is(err, chunkstore.ErrTransferLimit) {
			code = 413
		}
		if errors.Is(err, chunkstore.ErrConflict) {
			code = 409
		}
		if errors.Is(err, chunkstore.ErrNotFound) {
			code = 404
		}
		writeError(w, err, code)
	}
	switch r.URL.Path {
	case "/v1/transfer/status":
		reply(s.store.Stats())
	case "/v1/transfer/list":
		limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
		if limit == 0 {
			limit = 10000
		}
		if raw := r.URL.Query().Get("changed_since"); raw != "" {
			since, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || since <= 0 {
				writeError(w, errors.New("changed_since must be positive Unix seconds"), 400)
				return
			}
			page, err := s.store.ListPage(r.Context(), r.URL.Query().Get("prefix"), r.URL.Query().Get("after"), limit)
			if err != nil {
				fail(err)
				return
			}
			reply(listActivity(page, since, s.store.HasPendingWrites))
			return
		}
		page, err := s.store.ListTransferNames(r.Context(), r.URL.Query().Get("prefix"), r.URL.Query().Get("after"), limit)
		if err != nil {
			fail(err)
			return
		}
		reply(page)
	case "/v1/transfer/export":
		accepted, _ := strconv.Atoi(r.URL.Query().Get("store_format"))
		if s.store.TransferFormat() > 7 && accepted < s.store.TransferFormat() {
			w.Header().Set(storeFenceHeader, "store-format") // every name fails alike
			writeError(w, fmt.Errorf("export requires a peer accepting store format %d", s.store.TransferFormat()), http.StatusConflict)
			return
		}
		var names []string
		if !decode(&names) {
			return
		}
		budget := s.config.MaxBodyBytes
		if raw := r.URL.Query().Get("max_bytes"); raw != "" {
			n, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || n < 65536 {
				writeError(w, errors.New("invalid transfer byte budget"), 400)
				return
			}
			budget = min(budget, n)
		}
		if s.flushTransfer != nil {
			if err := s.flushTransfer(r.Context(), names); err != nil {
				fail(err)
				return
			}
		}
		records, err := s.store.ExportTransferLimit(r.Context(), names, budget)
		if err != nil {
			fail(err)
			return
		}
		// Reload may upgrade the source while flush/export runs. The immutable
		// records precede this final capability check, so an old peer cannot receive
		// new blocks through a request admitted before the marker upgrade.
		if s.store.TransferFormat() > 7 && accepted < s.store.TransferFormat() {
			w.Header().Set(storeFenceHeader, "store-format") // every name fails alike
			writeError(w, fmt.Errorf("export requires a peer accepting store format %d", s.store.TransferFormat()), http.StatusConflict)
			return
		}
		w.Header().Set("X-Store-Format", strconv.Itoa(s.store.TransferFormat()))

		// Bound the encoded response as well as imports; a dense batch must be
		// split by the caller before it can consume arbitrary server memory.
		var size int64
		write := chunkstore.WriteTransfer
		wire2 := r.URL.Query().Get("wire") == "2"
		if wire2 {
			size = chunkstore.TransferWireSize2(records)
			write = chunkstore.WriteTransfer2
		} else {
			size, err = chunkstore.TransferWireSize(records)
		}
		if err != nil || size > budget {
			writeError(w, chunkstore.ErrTransferLimit, 413)
			return
		}
		w.Header().Set("Content-Type", "application/vnd.go-carbon.transfer-v1")
		if wire2 {
			w.Header().Set("Content-Type", "application/vnd.go-carbon.transfer-v2")
		}
		w.Header().Set("Content-Length", strconv.FormatInt(size, 10))
		out := bufio.NewWriterSize(w, 256<<10)
		if err := write(out, records); err != nil {
			return
		}
		_ = out.Flush()
	case "/v1/transfer/digest":
		var request DigestRequest
		if !decode(&request) {
			return
		}
		if err := request.validate(); err != nil {
			writeError(w, err, bodyErrorStatus(err))
			return
		}
		results, err := s.digest(r.Context(), request)
		if err != nil {
			fail(err)
			return
		}
		reply(results)
	case "/v1/transfer/scan-digest":
		s.scanDigest(w, r)
	case "/v1/transfer/pull":
		var request struct {
			Source   string
			Names    []string
			MaxBytes int64
		}
		if !decode(&request) {
			return
		}
		buffer := s.transferBuffer()
		defer s.transferPool.Put(buffer)
		records, n, err := s.pullTransfer(r.Context(), request.Source, request.Names, request.MaxBytes, buffer)
		if err != nil {
			var upstream *transferUpstreamError
			if errors.As(err, &upstream) {
				if upstream.fence != "" {
					w.Header().Set(storeFenceHeader, upstream.fence)
				}
				writeError(w, err, upstream.status)
			} else {
				fail(err)
			}
			return
		}
		proofs, err := s.store.ImportTransfer(r.Context(), records)
		if err != nil {
			fail(err)
			return
		}
		s.transferImported(records)
		w.Header().Set("X-Transfer-Bytes", strconv.FormatInt(n, 10))
		replyProofs(proofs)
	case "/v1/transfer/sync":
		var request SyncRequest
		if !decode(&request) {
			return
		}
		digest := DigestRequest{Names: request.Names, Mode: "sum-v1", From: request.From, Until: request.Until}
		if err := digest.validate(); err != nil {
			writeError(w, err, bodyErrorStatus(err))
			return
		}
		result, err := s.syncTransfer(r.Context(), request, digest)
		if err != nil {
			var upstream *transferUpstreamError
			if errors.As(err, &upstream) {
				if upstream.fence != "" {
					w.Header().Set(storeFenceHeader, upstream.fence)
				}
				writeError(w, err, upstream.status)
			} else {
				fail(err)
			}
			return
		}
		reply(result)
	case "/v1/transfer/import":
		buffer := s.transferBuffer()
		defer s.transferPool.Put(buffer)
		records, err := buffer.Read(r.Body, s.config.MaxBodyBytes, r.ContentLength)
		if err != nil {
			writeError(w, err, bodyErrorStatus(err))
			return
		}
		proofs, err := s.store.ImportTransfer(r.Context(), records)
		if err != nil {
			fail(err)
			return
		}
		s.transferImported(records)
		replyProofs(proofs)
	case "/v1/transfer/verify":
		var proofs []chunkstore.TransferProof
		if r.Header.Get("Content-Type") == chunkstore.TransferProofContentType {
			var err error
			proofs, err = chunkstore.ReadTransferProofs(r.Body)
			if err != nil {
				writeError(w, err, bodyErrorStatus(err))
				return
			}
		} else if !decode(&proofs) {
			return
		}
		if len(proofs) == 0 || len(proofs) > chunkstore.MaxTransferMetrics {
			writeError(w, errors.New("invalid proof count"), 400)
			return
		}
		if err := s.store.VerifyTransfer(r.Context(), proofs); err != nil {
			fail(err)
			return
		}
		reply(map[string]int{"verified": len(proofs)})
	case "/v1/transfer/pending-delete":
		var request struct {
			Operation string
			Names     []string
		}
		if !decode(&request) {
			return
		}
		var names []string
		var err error
		if len(request.Names) > 0 {
			names, err = s.store.PendingTransferNames(r.Context(), request.Operation, request.Names)
		} else {
			names, err = s.store.PendingTransferDelete(r.Context(), request.Operation, 256)
		}
		if err != nil {
			fail(err)
			return
		}
		reply(names)
	case "/v1/transfer/check-staged":
		var request struct{ Operation string }
		if !decode(&request) {
			return
		}
		count, err := s.store.VerifyStagedTransfer(r.Context(), request.Operation)
		if err != nil {
			fail(err)
			return
		}
		reply(map[string]int64{"verified": count})
	case "/v1/transfer/stage-delete", "/v1/transfer/stage-copy":
		var request struct {
			Operation string
			Versions  []chunkstore.TransferVersion
		}
		if !decode(&request) {
			return
		}
		if err := s.store.StageTransferDelete(r.Context(), request.Operation, request.Versions); err != nil {
			fail(err)
			return
		}
		reply(map[string]int{"staged": len(request.Versions)})
	case "/v1/transfer/retire":
		var guard struct {
			Confirm   bool
			Operation string
		}
		if !decode(&guard) {
			return
		}
		if !guard.Confirm {
			writeError(w, errors.New("retirement confirmation missing"), 400)
			return
		}
		n, err := s.store.RetireTransferredStore(r.Context(), guard.Operation)
		if err != nil {
			fail(err)
			return
		}
		s.changed()
		reply(map[string]int64{"deleted": n})
	case "/v1/transfer/delete":
		var versions []chunkstore.TransferVersion
		if !decode(&versions) {
			return
		}
		stats := s.store.Stats()
		if s.storagePressure(stats) {
			writeError(w, errors.New("source storage pressure; deletion paused"), 429)
			return
		}
		if err := s.store.DeleteTransfer(r.Context(), versions); err != nil {
			fail(err)
			return
		}
		s.changed()
		reply(map[string]int{"deleted": len(versions)})
	}
}

func (s *Service) transferBuffer() *chunkstore.TransferBuffer {
	if buffer := s.transferPool.Get(); buffer != nil {
		return buffer.(*chunkstore.TransferBuffer)
	}
	return &chunkstore.TransferBuffer{}
}

func (s *Service) pullTransfer(ctx context.Context, source string, names []string, maxBytes int64, buffer *chunkstore.TransferBuffer) ([]chunkstore.TransferMetric, int64, error) {
	u, err := s.transferSourceOrigin(source)
	if err != nil {
		return nil, 0, err
	}
	body, err := json.Marshal(names)
	if err != nil {
		return nil, 0, err
	}
	u.Path = "/v1/transfer/export"
	if maxBytes <= 0 || maxBytes > s.config.MaxBodyBytes {
		maxBytes = s.config.MaxBodyBytes
	}
	query := u.Query()
	query.Set("max_bytes", strconv.FormatInt(maxBytes, 10))
	query.Set("wire", "2")
	query.Set("store_format", strconv.Itoa(s.store.AcceptTransferFormat()))
	u.RawQuery = query.Encode()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(body))
	if err != nil {
		return nil, 0, err
	}
	request.Header.Set("Content-Type", "application/json")
	if err := s.signRead(request); err != nil {
		return nil, 0, err
	}
	response, err := bulkTransferClient.Do(request)
	if err != nil {
		return nil, 0, err
	}
	defer response.Body.Close()
	if response.StatusCode != 200 {
		// Keep the source's diagnostic and its store-wide marker: a format
		// mismatch fails every name, so the caller must not split the batch.
		text, _ := io.ReadAll(io.LimitReader(response.Body, 512))
		fence := response.Header.Get(storeFenceHeader)
		// Sources older than the marker send the same format refusal without it.
		if fence == "" && response.StatusCode == http.StatusConflict && bytes.Contains(text, []byte("export requires a peer accepting store format")) {
			fence = "store-format"
		}
		return nil, 0, &transferUpstreamError{response.StatusCode, fmt.Sprintf("source export: %s: %s", response.Status, bytes.TrimSpace(text)), fence}
	}
	required, _ := strconv.Atoi(response.Header.Get("X-Store-Format"))
	if required > s.store.AcceptTransferFormat() {
		return nil, 0, errors.New("source store format exceeds target capability")
	}
	input := &transferCountReader{Reader: response.Body}
	records, err := buffer.Read(input, maxBytes, response.ContentLength)
	if err != nil {
		return nil, 0, err
	}
	return records, input.n, nil
}

type transferUpstreamError struct {
	status  int
	message string
	fence   string // storeFenceHeader value from the source, if any
}

func (e *transferUpstreamError) Error() string { return e.message }

var bulkTransferClient = &http.Client{Timeout: 10 * time.Minute, Transport: storehttp.NewTransport(bulkTransport()), CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

type transferCountReader struct {
	io.Reader
	n int64
}

func (r *transferCountReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.n += int64(n)
	return n, err
}

func bulkTransport() *http.Transport {
	return &http.Transport{MaxIdleConns: 256, MaxIdleConnsPerHost: 64, ResponseHeaderTimeout: 90 * time.Second}
}

// Legacy full-metric transfers need the same committed-name publication as
// native pulls. A catalog refresh alone can be gated during startup recovery.
func (s *Service) transferImported(records []chunkstore.TransferMetric) {
	s.mu.Lock()
	callback := s.onNativeImport
	s.mu.Unlock()
	if callback != nil {
		for _, record := range records {
			callback(record.Config.Name)
		}
	}
	s.changed()
}
