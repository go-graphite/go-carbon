package buckyd

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/go-graphite/go-carbon/internal/chunkstore"
	"github.com/go-graphite/go-carbon/internal/whisperio"
)

// Cancel at the base-interval read, after the virtual Whisper header opens.
type cancelDigestIO struct {
	chunkstore.ContinuationIO
	cancel context.CancelFunc
	ctx    context.Context
	reads  int
}

func (kv *cancelDigestIO) Get(key []byte) ([]byte, error) {
	if len(key) > 9 && key[9] == 'p' {
		kv.reads++
		if kv.reads > 1 {
			kv.cancel()
			return nil, kv.ctx.Err()
		}
	}
	return kv.ContinuationIO.Get(key)
}

type cancelDigestCodec struct {
	*whisperio.ContinuationCodec
	cancel context.CancelFunc
	err    error
}

func (c *cancelDigestCodec) SumDigest(ctx context.Context, kv chunkstore.ContinuationIO, m chunkstore.Metadata, from, until int, clock func() time.Time, steps ...int) ([]chunkstore.SumArchive, error) {
	result, err := c.ContinuationCodec.SumDigest(ctx, &cancelDigestIO{ContinuationIO: kv, ctx: ctx, cancel: c.cancel}, m, from, until, clock, steps...)
	c.err = err
	return result, err
}

func TestTransferSumDigestCanceledClassicRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	codec := &cancelDigestCodec{ContinuationCodec: &whisperio.ContinuationCodec{}, cancel: cancel}
	db, err := chunkstore.Open(t.TempDir(), chunkstore.Options{ExactBlocks: true, Continuation: codec, CacheSize: 1 << 20, MemTableSize: 1 << 20, Now: func() time.Time { return time.Unix(anchorNow, 0) }})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	importAnchorFixture(t, db, []anchorMetric{{name: "cancel.digest", layout: "relative"}})
	svc, err := New(Config{TmpDir: t.TempDir(), MaxBodyBytes: 1 << 20}, db)
	if err != nil {
		t.Fatal(err)
	}
	secret := []byte("cancel-digest-secret")
	svc.secret = secret
	req := httptest.NewRequest(http.MethodPost, "/v1/transfer/digest", bytes.NewBufferString(`{"Names":["cancel.digest"],"Mode":"sum-v1"}`)).WithContext(ctx)
	req.Header.Set(authHeader, token(t, secret, []string{"*"}, []string{"read"}))
	response := httptest.NewRecorder()
	svc.Handler().ServeHTTP(response, req)
	if !errors.Is(codec.err, context.Canceled) {
		t.Fatalf("codec error = %v; want context.Canceled", codec.err)
	}
	if response.Code != http.StatusInternalServerError || !strings.Contains(response.Body.String(), context.Canceled.Error()) {
		t.Fatalf("HTTP = %d %q; want cancellation error", response.Code, response.Body.String())
	}
}
