package prompart

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/go-graphite/go-carbon/internal/inputlog"
	"github.com/go-graphite/go-carbon/internal/s3store"
	"github.com/go-graphite/go-carbon/internal/v2part"
)

func newCompactCaptureTestReclaimer(t *testing.T, client s3store.Config) *IntakeReclaimer {
	t.Helper()
	journal, err := OpenIntakeJournal(t.Context(), IntakeJournalConfig{Client: client, Bucket: testS3Bucket, Prefix: "capture"})
	if err != nil {
		t.Fatal(err)
	}
	source := &s3ReadSource{client: journal.client, bucket: journal.bucket, timeout: journal.timeout, slots: make(chan struct{}, 1)}
	return &IntakeReclaimer{
		lease: &IntakeJournalLease{journal: journal},
		owner: v2part.PartID{1}, checkpoint: "checkpoint",
		scope:   s3RetentionScope{journal: journal.base},
		compact: &compactProofReclaimer{publisher: &S3BlockPublisher{source: source}},
	}
}

// spec: A retirement proof for 7 checksummed objects uses 7 HEADs and 0 body GETs.
func TestPerfCompactProofCaptureRequests(t *testing.T) {
	store := new(publicationS3)
	r := newCompactCaptureTestReclaimer(t, store.endpoint(t, true).Client)
	objects := map[string][]byte{}
	want := map[string]compactProofPhase{}
	add := func(phase compactProofPhase, key string, raw []byte) {
		objects[key], want[key] = raw, phase
	}

	dir := t.TempDir()
	var writer inputlog.RequestGroupWriter
	var groups []IntakeRetiredGroup
	for first := uint64(2); first <= 3; first++ {
		name := fmt.Sprintf("request-%020d", first)
		path := filepath.Join(dir, name)
		if err := writer.Write(path, first, [][]byte{[]byte(name)}); err != nil {
			t.Fatal(err)
		}
		frame, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		add(compactJournalProofs, r.scope.journal+name, frame)
		groups = append(groups, IntakeRetiredGroup{First: first, Last: first, Bytes: uint64(len(frame)), BodyDigest: sha256.Sum256(frame)})
	}
	journalKey := r.scope.journal + "request-00000000000000000002"

	link := []byte("original checkpoint")
	increment := []byte("compressed checkpoint")
	incrementRef := IntakeCheckpointIncrement{Through: 3, Digest: sha256.Sum256(increment), Epoch: v2part.PartID{2}}
	links := []IntakeRetiredLink{
		{Through: 3, First: 3, Compressed: true, Digest: incrementRef.Digest, Increment: incrementRef, BodyDigest: incrementRef.Digest, BodyBytes: int64(len(increment))},
		{Through: 2, First: 2, Digest: v2part.Digest{3}, BodyDigest: sha256.Sum256(link), BodyBytes: int64(len(link))},
	}
	add(compactCheckpointProofs, intakeCheckpointKey(r.checkpoint, r.owner, 2, links[1].Digest), link)
	add(compactCheckpointProofs, intakeIncrementKey(r.checkpoint, r.owner, incrementRef), increment)

	// A two-shard image also checks the independently pinned base manifest.
	image := make([]byte, intakeBaseShardBytes+1)
	image[len(image)-1] = 1
	before := IntakeCheckpointFrontier{Base: IntakeCheckpointBase{Through: 1, Link: v2part.Digest{4}, Digest: sha256.Sum256(image)}}
	after := IntakeCheckpointBase{Through: 3}
	previous := io.NewSectionReader(bytes.NewReader(image), 0, int64(len(image)))
	baseKey := intakeBaseKey(r.checkpoint, r.owner, before.Base)
	firstShard := image[:intakeBaseShardBytes]
	lastShard := image[intakeBaseShardBytes:]
	add(compactBaseProofs, intakeBaseShardKey(baseKey, 0, sha256.Sum256(firstShard)), firstShard)
	add(compactBaseProofs, intakeBaseShardKey(baseKey, 1, sha256.Sum256(lastShard)), lastShard)
	err := walkIntakeBaseObjects(t.Context(), baseKey, before.Base, previous, func(key string, raw []byte, _ v2part.Digest) error {
		if key == baseKey {
			add(compactBaseProofs, key, raw)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	heads, gets := map[string]int{}, map[string]int{}
	store.mu.Lock()
	store.objects = objects
	store.read = func(w http.ResponseWriter, req *http.Request, key string, raw []byte) {
		mu.Lock()
		defer mu.Unlock()
		if req.Method == http.MethodHead {
			heads[key]++
			if req.Header.Get("X-Amz-Checksum-Mode") != "ENABLED" {
				t.Errorf("HEAD %s lacked checksum mode", key)
			}
			w.Header().Set("X-Amz-Checksum-Type", "FULL_OBJECT")
		} else {
			gets[key]++
		}
		sum := sha256.Sum256(raw)
		w.Header().Set("X-Amz-Checksum-Sha256", base64.StdEncoding.EncodeToString(sum[:]))
	}
	store.mu.Unlock()

	capture := func() {
		t.Helper()
		captured := make(map[string]compactProofPhase)
		err := r.captureCompactProofs(t.Context(), before, after, groups, links, previous,
			func(phase compactProofPhase, refs []intakeDeleteKey) error {
				for _, ref := range refs {
					raw := objects[ref.Key]
					if captured[ref.Key] != 0 || ref.SHA256 == nil || *ref.SHA256 != sha256.Sum256(raw) ||
						ref.Bytes != uint64(len(raw)) || ref.ETag != publicationETag(raw) {
						t.Fatalf("incorrect %d receipt for %s", phase, ref.Key)
					}
					captured[ref.Key] = phase
				}
				return nil
			})
		if err != nil || !maps.Equal(captured, want) {
			t.Fatalf("capture = %v, %v, want %v", captured, err, want)
		}
	}
	capture()
	mu.Lock()
	gotHeads, gotGets := maps.Clone(heads), maps.Clone(gets)
	clear(heads)
	mu.Unlock()
	if len(gotHeads) != 7 || len(gotGets) != 0 {
		t.Fatalf("full coverage: HEAD=%v GET=%v", gotHeads, gotGets)
	}
	for key := range want {
		if gotHeads[key] != 1 {
			t.Fatalf("HEAD %s = %d, want 1", key, gotHeads[key])
		}
	}

	groups[0].BodyDigest = v2part.Digest{}
	capture()
	mu.Lock()
	gotHeads, gotGets = maps.Clone(heads), maps.Clone(gets)
	mu.Unlock()
	if len(gotHeads) != 6 || gotHeads[journalKey] != 0 || !maps.Equal(gotGets, map[string]int{journalKey: 1}) {
		t.Fatalf("legacy journal: HEAD=%v GET=%v", gotHeads, gotGets)
	}
}

func TestCompactProofCaptureFallback(t *testing.T) {
	const raw, etag = "good", `"original"`
	digest := sha256.Sum256([]byte(raw))
	matching := base64.StdEncoding.EncodeToString(digest[:])
	other := sha256.Sum256([]byte("evil"))
	mismatched := base64.StdEncoding.EncodeToString(other[:])
	for _, tc := range []struct {
		name, sum, kind, size, headTag string
		headStatus                     int
		getBody, getTag                string
		gets                           int
		want                           error
	}{
		{name: "implicit full object", sum: matching, size: "4", headTag: etag},
		{name: "absent checksum", size: "4", headTag: etag, getBody: raw, getTag: etag, gets: 1},
		{name: "no SHA256 in full object checksum", kind: "FULL_OBJECT", size: "4", headTag: etag, getBody: raw, getTag: etag, gets: 1},
		{name: "composite", sum: matching, kind: "COMPOSITE", size: "4", headTag: etag, getBody: raw, getTag: etag, gets: 1},
		{name: "malformed SHA256", sum: "invalid", size: "4", headTag: etag, getBody: raw, getTag: etag, gets: 1},
		{name: "unknown checksum type", sum: matching, kind: "OTHER", size: "4", headTag: etag, getBody: raw, getTag: etag, gets: 1},
		{name: "stale checksum header", sum: mismatched, size: "4", headTag: etag, getBody: raw, getTag: etag, gets: 1},
		{name: "no content length", sum: matching, headTag: etag, getBody: raw, getTag: etag, gets: 1},
		{name: "no head ETag", sum: matching, size: "4", getBody: raw, getTag: etag, gets: 1},
		{name: "checksum mode bad request", headStatus: 400, getBody: raw, getTag: etag, gets: 1},
		{name: "checksum mode forbidden", headStatus: 403, getBody: raw, getTag: etag, gets: 1},
		{name: "head method unavailable", headStatus: 405, getBody: raw, getTag: etag, gets: 1},
		{name: "checksum mode unimplemented", headStatus: 501, getBody: raw, getTag: etag, gets: 1},
		{name: "missing key", headStatus: 404, want: ErrS3Incomplete},
		{name: "same size rewrite", sum: mismatched, size: "4", headTag: etag, getBody: "evil", getTag: etag, gets: 1, want: ErrS3Corrupt},
		{name: "size differs", sum: matching, size: "5", headTag: etag, want: ErrS3Corrupt},
		{name: "fallback too long", size: "5", headTag: etag, getBody: "good!", getTag: etag, gets: 1, want: ErrS3Corrupt},
		{name: "fallback ETag differs", size: "4", headTag: etag, getBody: raw, getTag: `"replacement"`, gets: 1, want: ErrS3Corrupt},
		{name: "fallback missing ETag", size: "4", headTag: etag, getBody: raw, gets: 1, want: ErrS3Corrupt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var heads, gets int
			client := compactRetirementClient(func(req *http.Request) (*http.Response, error) {
				res := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: http.NoBody}
				if req.Method == http.MethodHead {
					heads++
					if req.Header.Get("X-Amz-Checksum-Mode") != "ENABLED" {
						t.Error("HEAD lacked checksum mode")
					}
					if tc.headStatus != 0 {
						res.StatusCode = tc.headStatus
						return res, nil
					}
					for key, value := range map[string]string{
						"X-Amz-Checksum-Sha256": tc.sum, "X-Amz-Checksum-Type": tc.kind, "Content-Length": tc.size, "ETag": tc.headTag,
					} {
						if value != "" {
							res.Header.Set(key, value)
						}
					}
					return res, nil
				}
				gets++
				if req.Method != http.MethodGet || req.Header.Get("If-Match") != tc.headTag || req.Header.Get("X-Amz-Checksum-Mode") != "" {
					t.Errorf("fallback request = %s with If-Match %q and checksum mode %q",
						req.Method, req.Header.Get("If-Match"), req.Header.Get("X-Amz-Checksum-Mode"))
				}
				res.Header.Set("ETag", tc.getTag)
				res.Body = io.NopCloser(strings.NewReader(tc.getBody))
				return res, nil
			})
			r := newCompactCaptureTestReclaimer(t, s3store.Config{
				Region: "us-east-1", Endpoint: "http://127.0.0.1", PathStyle: true, HTTPClient: client,
				Credentials: credentials.NewStaticCredentialsProvider("access", "test", ""),
			})
			ref, err := r.captureCompactObject(t.Context(), "proof", digest, int64(len(raw)))
			if !errors.Is(err, tc.want) || heads != 1 || gets != tc.gets {
				t.Fatalf("capture=%+v err=%v HEAD=%d GET=%d; want err=%v HEAD=1 GET=%d", ref, err, heads, gets, tc.want, tc.gets)
			}
			if err == nil && (ref.ETag != etag || ref.Bytes != uint64(len(raw)) || ref.SHA256 == nil || *ref.SHA256 != digest) {
				t.Fatalf("wrong receipt: %+v", ref)
			}
		})
	}
}
