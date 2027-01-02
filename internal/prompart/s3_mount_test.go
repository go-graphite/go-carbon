//go:build linux || darwin

package prompart

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/prom"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// spec: A Prometheus S3 mount with 2 GET slots opens its second seal without waiting for the first seal pin.
func TestPerfS3ConcurrentSealStartupMatchesSerial(t *testing.T) {
	cfg := publishTestSeals(t, 2)
	cfg.ConcurrentGets = 1
	serial := openSealCacheReader(t, cfg)
	defer closeSealCacheReader(t, serial)

	cfg.ConcurrentGets = 2
	secondData := make(chan struct{})
	client := cfg.Client.HTTPClient
	cfg.Client.HTTPClient = sealTestHTTP(func(req *http.Request) (*http.Response, error) {
		if strings.HasSuffix(req.URL.Path, "/"+sealSequence(1)) {
			// The later seal must reach its data without the first pin.
			select {
			case <-secondData:
			case <-req.Context().Done():
				return nil, req.Context().Err()
			}
		}
		if req.Header.Get("Range") == "" && strings.Contains(req.URL.Path, "/data/") && !isFirstSealData(req, cfg) {
			close(secondData)
		}
		return client.Do(req)
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	concurrent, err := OpenS3Reader(ctx, cfg, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer closeSealCacheReader(t, concurrent)

	if len(concurrent.blocks) != 2 || len(serial.blocks) != 2 {
		t.Fatalf("mounted %d concurrent and %d serial seals", len(concurrent.blocks), len(serial.blocks))
	}
	for i, block := range concurrent.blocks {
		if want := serial.blocks[i].publicationKey; block.publicationKey != want {
			t.Errorf("seal %d: got %q, want %q", i, block.publicationKey, want)
		}
	}
	// The overlap at timestamp 20 makes the query sensitive to seal order.
	req := prom.SelectRequest{Tenant: testTenant, Start: 1, End: 40}
	want, err := serial.Select(ctx, req)
	if err != nil || len(want) == 0 {
		t.Fatalf("serial Select: %d series, %v", len(want), err)
	}
	got, err := concurrent.Select(ctx, req)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("concurrent Select: %v, %v; want %v", got, err, want)
	}
}

func TestS3ConcurrentSealStartupRejectsCorruptPin(t *testing.T) {
	cfg := publishTestSeals(t, 2)
	client := cfg.Client.HTTPClient
	cfg.Client.HTTPClient = sealTestHTTP(func(req *http.Request) (*http.Response, error) {
		res, err := client.Do(req)
		if err == nil && strings.HasSuffix(req.URL.Path, "/"+sealSequence(2)) {
			_ = res.Body.Close()
			res.Body = io.NopCloser(bytes.NewReader(make([]byte, 32)))
		}
		return res, err
	})
	if r, err := OpenS3Reader(t.Context(), cfg, ReaderOptions{}); r != nil || !errors.Is(err, ErrS3Corrupt) {
		t.Fatalf("corrupt seal returned reader %p and error %v", r, err)
	}
}

func TestS3ConcurrentSealStartupCancellationDiscardsCacheWrites(t *testing.T) {
	cfg := publishTestSeals(t, 3)
	cfg.ConcurrentGets = 2
	cfg.CachePath, cfg.CacheBytes, cfg.CacheIntakeSealsOnly = t.TempDir(), 1<<20, true
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	dataClosed := make(chan struct{})
	dataStarted := make(chan struct{})
	client := cfg.Client.HTTPClient
	cfg.Client.HTTPClient = sealTestHTTP(func(req *http.Request) (*http.Response, error) {
		if strings.HasSuffix(req.URL.Path, "/"+sealSequence(3)) {
			// The first worker has already committed seal 1 to the cache.
			// Cancel after seal 2 starts reading into its staging file.
			select {
			case <-dataStarted:
				cancel()
			case <-req.Context().Done():
			}
			return nil, req.Context().Err()
		}
		res, err := client.Do(req)
		if err == nil && strings.Contains(req.URL.Path, "/data/") && !isFirstSealData(req, cfg) {
			res.Body = &blockedSealData{ReadCloser: res.Body, ctx: req.Context(), started: dataStarted, closed: dataClosed}
		}
		return res, err
	})
	if r, err := OpenS3Reader(ctx, cfg, ReaderOptions{}); r != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled mount returned reader %p and error %v", r, err)
	}
	select {
	case <-dataClosed:
	default:
		t.Fatal("mount returned before closing the interrupted data stream")
	}
	cache := filepath.Join(cfg.CachePath, s3CacheObjects)
	files, err := os.ReadDir(cache)
	if err != nil || len(files) != 1 || files[0].Name() != "lock" {
		t.Fatalf("cache retains object files after cancellation: %v, %v", files, err)
	}
	cfg.Client.HTTPClient = client
	r := openSealCacheReader(t, cfg)
	closeSealCacheReader(t, r)
}

type blockedSealData struct {
	io.ReadCloser
	ctx     context.Context
	started chan struct{}
	closed  chan struct{}
	prefix  int
}

func (b *blockedSealData) Read(p []byte) (int, error) {
	// Deliver the valid header before interrupting the body. The partial
	// cache write is then exercised regardless of which worker exits first.
	if b.prefix < len(compressedMagic) {
		n, err := b.ReadCloser.Read(p[:min(len(p), len(compressedMagic)-b.prefix)])
		b.prefix += n
		return n, err
	}
	close(b.started)
	<-b.ctx.Done()
	return 0, b.ctx.Err()
}

func (b *blockedSealData) Close() error {
	defer close(b.closed)
	return b.ReadCloser.Close()
}

func isFirstSealData(req *http.Request, cfg S3ReadConfig) bool {
	owner := v2part.PartID{1}
	key := sealCommitRoot + cfg.BlockUploadsPrefix + "/" + hex.EncodeToString(owner[:]) + "/" + sealSequence(1)
	return strings.Contains(req.URL.Path, "/"+hex.EncodeToString([]byte(key))+"/data/")
}
