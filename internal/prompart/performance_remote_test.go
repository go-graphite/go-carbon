package prompart

import (
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/go-graphite/go-carbon/internal/s3store"
	"github.com/stretchr/testify/require"
)

func perfS3Reader(t *testing.T, client sealTestHTTP) *s3ReadSource {
	t.Helper()
	reader, err := newS3ReadSource(S3ReadConfig{Bucket: "archive", Client: s3store.Config{
		Region: "us-east-1", Endpoint: "http://example.invalid", PathStyle: true,
		Credentials: credentials.NewStaticCredentialsProvider("fixture", "fixture", ""), HTTPClient: client,
	}}, &Reader{}, ReaderOptions{})
	require.NoError(t, err)
	return reader
}

// spec: A Prometheus sparse lookahead batches 2 matching spans separated by more than the ordinary S3 range gap.
func TestPerfSparseSeparatedSpans(t *testing.T) {
	const gap = s3RangeGap + 2
	digest := sha256.Sum256([]byte("x"))
	var gets atomic.Int32
	source := perfS3Reader(t, func(req *http.Request) (*http.Response, error) {
		gets.Add(1)
		span := strings.TrimPrefix(req.Header.Get("Range"), "bytes=")
		response := httptest.NewRecorder()
		response.Header().Set("Content-Range", fmt.Sprintf("bytes %s/%d", span, gap+1))
		response.Header().Set("Content-Length", "1")
		response.WriteHeader(http.StatusPartialContent)
		_, _ = response.WriteString("x")
		return response.Result(), nil
	})
	part := sparsePart{remote: &s3FrameObject{source: source, key: "frames", size: gap + 1,
		frame: func(id uint64) s3FrameRange {
			start := int64(id) * gap
			return s3FrameRange{offset: start, end: start + 1, digest: digest}
		}}}
	stream := sparseStream{ctx: t.Context(), part: &part, end: dataBlockSize,
		budget: make(s3QueryBudget, 2), ahead: []sparseSpan{{sparseAnchor: sparseAnchor{index: dataBlockSize}, end: 2 * dataBlockSize}}}
	stream.fetchRemoteFrames(0)
	require.Len(t, stream.fetched, 2)
	require.EqualValues(t, 2, gets.Load())
	for _, frame := range stream.fetched {
		require.NoError(t, frame.err)
		require.Equal(t, []byte("x"), frame.data)
	}
}

// spec: Prometheus compact expiry keeps 1 live suffix generation when it omits 2 covered generations.
func TestPerfCompactExpiryLiveSuffix(t *testing.T) {
	old := catalogGeneration{First: 1, Last: 2, Manifest: strings.Repeat("1", 64)}
	covered := catalogGeneration{First: 3, Last: 4, Manifest: strings.Repeat("2", 64)}
	live := catalogGeneration{First: 5, Last: 6, Manifest: strings.Repeat("3", 64)}
	owner := catalogOwner{Generations: []catalogGeneration{old, covered, live}}
	owner.omitCompactGenerations([]CatalogExpiryGeneration{
		{catalogExpiryIdentity: catalogExpiryIdentity{First: 1, Last: 2, Manifest: old.Manifest, MaxMS: 10}},
		{catalogExpiryIdentity: catalogExpiryIdentity{First: 3, Last: 4, Manifest: covered.Manifest, MaxMS: 12}},
	}, 20)
	require.Equal(t, []catalogGeneration{live}, owner.Generations)
	require.Equal(t, []compactOmission{{First: 1, Last: 4, MaxMS: 12}}, owner.Omitted)
}
