package prompart

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

// spec: A retained compact generation with verified content tags uses 1 LIST without per-object HEADs or body GETs.
func TestPerfCompactRetainedList(t *testing.T) {
	f := newCatalogFixture(t, true)
	owner, binding := v2part.PartID{1}, v2part.Digest{2}
	name := hex.EncodeToString(owner[:])
	const mirrorPrefix = "mirror-compact"
	scope := func(prefix string) string {
		return s3PublicationRoot + hex.EncodeToString([]byte(catalogShard(prefix, name, catalogGeneration{})))
	}
	f.store.mu.Lock()
	f.store.md5ETags = true
	f.store.opaqueETags = make(map[string]string)
	var omitChecksum atomic.Bool
	f.store.read = func(w http.ResponseWriter, r *http.Request, _ string, raw []byte) {
		if r.Method == http.MethodHead && r.Header.Get("X-Amz-Checksum-Mode") == "ENABLED" && !omitChecksum.Load() {
			sum := sha256.Sum256(raw)
			w.Header().Set("X-Amz-Checksum-Sha256", base64.StdEncoding.EncodeToString(sum[:]))
		}
	}
	f.store.mu.Unlock()

	type requests struct{ list, head, get int64 }
	var lists, heads, gets atomic.Int64
	count := func(t *testing.T, want requests) {
		t.Helper()
		if got := (requests{lists.Swap(0), heads.Swap(0), gets.Swap(0)}); got != want {
			t.Fatalf("LIST/HEAD/GET = %+v, want %+v", got, want)
		}
	}
	type listHook func(*http.Request) (*http.Response, error)
	var hook atomic.Pointer[listHook]

	// Use the SDK's AWS endpoint contract but route all requests to the
	// loopback fixture. Reject an unexpected SDK host before any I/O.
	endpoint, err := url.Parse(f.config.Client.Endpoint)
	if err != nil {
		t.Fatal(err)
	}
	cfg := f.config
	client := cfg.Client.HTTPClient
	cfg.Client.Endpoint = ""
	cfg.Client.HTTPClient = compactRetirementClient(func(r *http.Request) (*http.Response, error) {
		if r.URL.Host != "s3.us-east-1.amazonaws.com" && r.URL.Host != endpoint.Host {
			return nil, fmt.Errorf("unexpected fixture endpoint %q", r.URL.Host)
		}
		if r.URL.Query().Get("list-type") == "2" {
			prefix := r.URL.Query().Get("prefix")
			if prefix != scope(testCatalog) && prefix != scope(mirrorPrefix) {
				return nil, fmt.Errorf("unexpected LIST scope %q", prefix)
			}
			lists.Add(1)
			if action := hook.Load(); action != nil {
				if response, err := (*action)(r); response != nil || err != nil {
					return response, err
				}
			}
		} else if key := strings.TrimPrefix(r.URL.Path, "/"+testS3Bucket+"/"); strings.HasPrefix(key, scope(testCatalog)) ||
			strings.HasPrefix(key, scope(mirrorPrefix)) {
			switch r.Method {
			case http.MethodHead:
				heads.Add(1)
			case http.MethodGet:
				gets.Add(1)
			}
		}
		call := r.Clone(r.Context())
		call.URL.Scheme, call.URL.Host = endpoint.Scheme, endpoint.Host
		return client.Do(call)
	})
	f.writer, err = OpenS3BlockPublisher(S3BlockUploadConfig{Read: cfg, VerifyWriterChecksums: true}, f.local, ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}

	var uploaded compactWriteTags
	write := context.WithValue(t.Context(), compactWriteTagsKey{}, &uploaded)
	for i := uint64(1); i <= 2; i++ {
		publishCompactReceiptGeneration(t, write, f, owner, i)
	}
	lists.Store(0)
	heads.Store(0)
	gets.Store(0)
	root, pointer, etag := f.current(t)
	current := committedCatalog{root: root, pointer: pointer, etag: etag}
	source := f.writer.catalogReadback()
	wantKeys := make(map[string]struct{})
	prior, err := source.verifyCompactClosure(t.Context(), testCatalog, current, owner, binding, false, compactClosureInputs{}, wantKeys, floatVerifyBodies)
	if err != nil {
		t.Fatal(err)
	}
	count(t, requests{get: 8})
	var keys []string
	for i, g := range root.Owners[0].Generations {
		shard := catalogShard(testCatalog, name, g)
		a := &prior.Archive[i]
		uploaded.attach(shard, a)
		for j, o := range a.Objects {
			if !validCompactContentETag(o.ContentETag) {
				t.Fatal("verified PUT did not record a content ETag")
			}
			keys = append(keys, a.key(shard, j))
		}
	}
	slices.Sort(keys)
	path := filepath.Join(t.TempDir(), "closure")
	if err := writeCompactClosureReceipt(path, prior); err != nil {
		t.Fatal(err)
	}
	load := func(t *testing.T) *compactClosureReceipt {
		t.Helper()
		got := readCompactClosureReceipt(path, binding, false)
		if got == nil {
			t.Fatal("failed to load the endpoint receipt")
		}
		return got
	}
	verify := func(t *testing.T, ctx context.Context, reader *s3ReadSource, previous *compactClosureReceipt, wantErr error, want requests) {
		t.Helper()
		gotKeys := make(map[string]struct{})
		_, err := reader.verifyCompactClosure(ctx, testCatalog, current, owner, binding, false,
			compactClosureInputs{previous: previous}, gotKeys, floatVerifyBodies)
		if !errors.Is(err, wantErr) || err == nil && !maps.Equal(gotKeys, wantKeys) {
			t.Fatalf("verification error %v, want %v or the same authenticated keys", err, wantErr)
		}
		count(t, want)
	}
	prior = load(t)
	verify(t, t.Context(), source, prior, nil, requests{list: 1})

	t.Run("receipt tag validation and upgrade", func(t *testing.T) {
		bad := load(t)
		bad.Archive[0].Objects[0].ContentETag = strings.Repeat("Z", 32)
		badPath := filepath.Join(t.TempDir(), "closure")
		if err := writeCompactClosureReceipt(badPath, bad); err != nil {
			t.Fatal(err)
		}
		if readCompactClosureReceipt(badPath, binding, false) != nil {
			t.Fatal("invalid tag survived receipt validation")
		}
		legacy := load(t)
		legacy.Archive[0].Objects[0].ContentETag = ""
		verify(t, t.Context(), source, legacy, nil, requests{list: 1, head: 1})

		var cache compactClosureCache
		cache.store(legacy)
		cache.store(prior)
		cache.store(legacy)
		if legacy.Archive[0].Objects[0].ContentETag != "" {
			t.Fatal("upgrade modified a shared receipt")
		}
		verify(t, t.Context(), source, cache.latest.Load(), nil, requests{list: 1})
		_, err := source.verifyCompactClosure(auditCompactClosure(t.Context(), 0, 2), testCatalog, current, owner, binding,
			false, compactClosureInputs{previous: prior}, nil, floatVerifyBodies)
		if err != nil {
			t.Fatal(err)
		}
		count(t, requests{list: 1, get: 4})
	})

	t.Run("unknown endpoint", func(t *testing.T) {
		custom := cfg
		custom.Client.Endpoint = endpoint.String()
		writer, err := OpenS3BlockPublisher(S3BlockUploadConfig{Read: custom}, f.local, ReaderOptions{})
		if err != nil {
			t.Fatal(err)
		}
		verify(t, t.Context(), writer.catalogReadback(), prior, nil, requests{head: 8})
	})

	key := keys[5]
	f.store.mu.Lock()
	good := f.store.objects[key]
	f.store.mu.Unlock()
	bad := bytes.Clone(good)
	bad[len(bad)-1] ^= 1
	for _, test := range []struct {
		name   string
		body   []byte
		opaque bool
		omit   bool
		err    error
		want   requests
	}{
		{"missing", nil, false, false, ErrS3Incomplete, requests{list: 1}},
		{"resized", good[:len(good)-1], false, false, ErrS3Corrupt, requests{list: 1}},
		{"rewritten", bad, false, false, ErrS3Corrupt, requests{list: 1, head: 1}},
		{"opaque", good, true, false, nil, requests{list: 1, head: 1}},
		{"opaque with no checksum", good, true, true, nil, requests{list: 1, head: 1, get: 1}},
		{"opaque rewrite with no checksum", bad, true, true, ErrS3Corrupt, requests{list: 1, head: 1, get: 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			f.store.mu.Lock()
			if test.body == nil {
				delete(f.store.objects, key)
			} else {
				f.store.objects[key] = test.body
			}
			if test.opaque {
				f.store.opaqueETags[key] = "\"opaque-2\""
			}
			f.store.mu.Unlock()
			omitChecksum.Store(test.omit)
			t.Cleanup(func() {
				omitChecksum.Store(false)
				f.store.mu.Lock()
				defer f.store.mu.Unlock()
				f.store.objects[key] = good
				delete(f.store.opaqueETags, key)
			})
			verify(t, t.Context(), source, prior, test.err, test.want)
		})
	}

	t.Run("pagination", func(t *testing.T) {
		f.store.mu.Lock()
		f.store.listPageSize = 4
		f.store.mu.Unlock()
		t.Cleanup(func() {
			f.store.mu.Lock()
			defer f.store.mu.Unlock()
			f.store.listPageSize = 0
		})
		run := func(t *testing.T, ctx context.Context, action listHook, wantErr error, want requests) {
			t.Helper()
			hook.Store(&action)
			defer hook.Store(nil)
			verify(t, ctx, source, prior, wantErr, want)
		}
		verify(t, t.Context(), source, prior, nil, requests{list: 2})
		orphan := keys[3] + "-orphan"
		run(t, t.Context(), func(r *http.Request) (*http.Response, error) {
			if r.URL.Query().Get("continuation-token") == keys[3] {
				f.store.mu.Lock()
				f.store.objects[orphan] = []byte("sibling")
				f.store.mu.Unlock()
			}
			return nil, nil
		}, nil, requests{list: 3})
		run(t, t.Context(), func(r *http.Request) (*http.Response, error) {
			if r.URL.Query().Get("continuation-token") == keys[3] {
				f.store.mu.Lock()
				delete(f.store.objects, orphan)
				delete(f.store.objects, key)
				f.store.mu.Unlock()
			}
			return nil, nil
		}, ErrS3Incomplete, requests{list: 2})
		f.store.mu.Lock()
		f.store.objects[key] = good
		f.store.mu.Unlock()

		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		run(t, ctx, func(r *http.Request) (*http.Response, error) {
			if r.URL.Query().Get("continuation-token") != "" {
				cancel()
				return nil, ctx.Err()
			}
			return nil, nil
		}, context.Canceled, requests{list: 2})
		verify(t, t.Context(), source, load(t), nil, requests{list: 2})

		run(t, t.Context(), func(r *http.Request) (*http.Response, error) {
			token := r.URL.Query().Get("continuation-token")
			if token == "" {
				return nil, nil
			}
			body := fmt.Sprintf("<ListBucketResult><IsTruncated>true</IsTruncated><KeyCount>1</KeyCount>"+
				"<ContinuationToken>%s</ContinuationToken><NextContinuationToken>%s</NextContinuationToken>"+
				"<Contents><Key>%s</Key><Size>1</Size></Contents></ListBucketResult>", token, token, keys[4])
			return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header)}, nil
		}, nil, requests{list: 2, head: 8})
	})

	t.Run("copy evidence belongs to the destination", func(t *testing.T) {
		var copied compactWriteTags
		for i, g := range root.Owners[0].Generations {
			from, to := catalogShard(testCatalog, name, g), catalogShard(mirrorPrefix, name, g)
			archive := prior.Archive[i]
			for j := range archive.Objects {
				src, dst := archive.key(from, j), archive.key(to, j)
				out, err := f.writer.copyCatalogObjectTo(t.Context(), source, src, dst, "")
				if err != nil {
					t.Fatal(err)
				}
				if src != key {
					result := out.CopyObjectResult
					copied.record(dst, result.ETag, result.ChecksumSHA256, result.ChecksumType, out.ServerSideEncryption, false)
				}
			}
		}
		checkMirror := func(input compactClosureInputs, want requests) *compactClosureReceipt {
			t.Helper()
			receipt, err := source.verifyCompactClosure(t.Context(), mirrorPrefix, current, owner, binding, true,
				input, nil, floatVerifySampleReceipt)
			if err != nil {
				t.Fatal(err)
			}
			count(t, want)
			return receipt
		}
		mirror := checkMirror(compactClosureInputs{copiedFrom: prior}, requests{head: 8})
		for _, archive := range mirror.Archive {
			for _, o := range archive.Objects {
				if o.ContentETag != "" {
					t.Fatal("mirror inherited primary write evidence")
				}
			}
		}
		for i, g := range root.Owners[0].Generations {
			copied.attach(catalogShard(mirrorPrefix, name, g), &mirror.Archive[i])
		}
		checkMirror(compactClosureInputs{previous: mirror}, requests{list: 1, head: 1})
	})
}

func TestCompactWriteTagRequiresVerifiedSingleWrite(t *testing.T) {
	body := []byte("object")
	digest := sha256.Sum256(body)
	checksum := base64.StdEncoding.EncodeToString(digest[:])
	tag := fmt.Sprintf("%q", strings.Repeat("a", 32))
	key := s3ObjectKey("shard", "data", digest)
	for _, test := range []struct {
		name, tag, sum string
		kind           types.ChecksumType
		sse            types.ServerSideEncryption
		custom         bool
		want           bool
	}{
		{"plaintext", tag, checksum, "", "", false, true},
		{"sse-s3", tag, checksum, types.ChecksumTypeFullObject, types.ServerSideEncryptionAes256, false, true},
		{"kms with MD5-shaped tag", tag, checksum, "", types.ServerSideEncryptionAwsKms, false, false},
		{"customer encryption", tag, checksum, "", "", true, false},
		{"opaque", "\"opaque-2\"", checksum, "", "", false, false},
		{"composite checksum", tag, checksum, types.ChecksumTypeComposite, "", false, false},
		{"no response checksum", tag, "", "", "", false, false},
		{"wrong response checksum", tag, "unrelated", "", "", false, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			var tags compactWriteTags
			tags.record(key, &test.tag, &test.sum, test.kind, test.sse, test.custom)
			if _, ok := tags.Load(key); ok != test.want {
				t.Fatalf("stored content tag = %t, want %t", ok, test.want)
			}
		})
	}
}
