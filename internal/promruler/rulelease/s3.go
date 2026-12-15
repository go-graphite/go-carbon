package rulelease

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	mathrand "math/rand/v2"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

const maxS3RecordBytes = 1 << 20

var errConflict = errors.New("S3 rule ownership version changed")

// S3 coordinates one tenant's evaluators. The roster is advisory; the
// conditional group record and the writable owner's generation are authoritative.
type S3 struct {
	running               sync.Map // group key to its in-process evaluation
	client                *s3.Client
	bucket, prefix, owner string
	ttl, skew             time.Duration
	now                   func() time.Time
}

var _ Store = (*S3)(nil)

// OpenS3 requires a bound on the pairwise clock difference, including the
// writable owner. Keep the ownership prefix outside any bucket expiration
// policy: deleting group objects loses the generation and slot watermark.
func OpenS3(client *s3.Client, bucket, prefix, tenant string, ttl, skew time.Duration) (*S3, error) {
	if client == nil || bucket == "" || tenant == "" || ttl <= 0 || skew < 0 || skew >= ttl/2 {
		return nil, errors.New("S3 rule ownership requires a bucket, tenant and TTL greater than twice the maximum clock skew")
	}
	if prefix != "" {
		prefix += "/"
	}
	return &S3{client: client, bucket: bucket,
		prefix: fmt.Sprintf("%s_ruler_leases/v1/%x/", prefix, sha256.Sum256([]byte(tenant))),
		owner:  rand.Text(), ttl: ttl, skew: skew, now: time.Now}, nil
}

type version struct {
	Revision string `json:"revision"`
	Previous string `json:"previous_etag"`
}

func (c *S3) groupKey(key string) string {
	return fmt.Sprintf("%sgroups/%x.json", c.prefix, sha256.Sum256([]byte(key)))
}

func (c *S3) read(ctx context.Context, key string, into any) (string, error) {
	object, err := c.client.GetObject(ctx, &s3.GetObjectInput{Bucket: &c.bucket, Key: &key}, singleAttempt)
	if s3Status(err, http.StatusNotFound) {
		// A missing bucket is a backend error, not an empty authority.
		var api interface{ ErrorCode() string }
		if errors.As(err, &api) && api.ErrorCode() == "NoSuchKey" {
			return "", nil
		}
	}
	if err != nil {
		return "", fmt.Errorf("read rule ownership %q: %w", key, err)
	}
	defer object.Body.Close()
	etag := aws.ToString(object.ETag)
	if len(etag) < 3 || etag[0] != '"' || etag[len(etag)-1] != '"' ||
		strings.ContainsAny(etag[1:len(etag)-1], "\"\r\n") {
		return "", fmt.Errorf("invalid ETag for rule ownership %q", key)
	}
	body, err := io.ReadAll(io.LimitReader(object.Body, maxS3RecordBytes+1))
	if err != nil {
		return "", err
	}
	if len(body) > maxS3RecordBytes || json.Unmarshal(body, into) != nil {
		return "", fmt.Errorf("invalid rule ownership record %q", key)
	}
	return etag, nil
}

func (c *S3) replace(ctx context.Context, key, etag string, v *version, data any) error {
	*v = version{Revision: rand.Text(), Previous: etag}
	body, err := json.Marshal(data)
	if err != nil {
		return err
	}
	if len(body) > maxS3RecordBytes {
		return errors.New("S3 rule ownership record exceeds size limit")
	}
	input := &s3.PutObjectInput{Bucket: &c.bucket, Key: &key, Body: bytes.NewReader(body)}
	if etag == "" {
		input.IfNoneMatch = aws.String("*")
	} else {
		input.IfMatch = &etag
	}
	// Leave retries to the CAS loop. An SDK retry after a lost PUT reply
	// can receive a 412 for its own successful first request.
	// Reserve time in the operation budget for the linearizable readback.
	writeBudget := c.ttl / 3
	if deadline, ok := ctx.Deadline(); ok {
		writeBudget = min(writeBudget, time.Until(deadline)/2)
	}
	write, cancel := context.WithTimeout(ctx, writeBudget)
	out, err := c.client.PutObject(write, input, singleAttempt)
	cancel()
	if err == nil && aws.ToString(out.ETag) != "" && aws.ToString(out.ETag) != etag {
		return nil
	}
	if s3Status(err, http.StatusConflict) || s3Status(err, http.StatusPreconditionFailed) {
		return errConflict
	}

	// A lost reply is confirmed only by the exact revision linked to our
	// parent ETag. If the head has already moved on, fail closed.
	var tip version
	tag, readErr := c.read(ctx, key, &tip)
	if readErr == nil && tag != "" && tag != etag && tip == *v {
		return nil
	}
	return errors.Join(fmt.Errorf("unconfirmed S3 rule ownership write %q", key), err, readErr)
}

func singleAttempt(opts *s3.Options) { opts.Retryer = aws.NopRetryer{} }

func s3Status(err error, status int) bool {
	var response *smithyhttp.ResponseError
	return errors.As(err, &response) && response.HTTPStatusCode() == status
}

// update reloads the record and rechecks the transition after a definite CAS
// conflict. The jitter bounds contention without synchronizing peer retries.
func (c *S3) update(ctx context.Context, fn func(context.Context) error) error {
	ctx, cancel := context.WithTimeout(ctx, c.ttl)
	defer cancel()
	for backoff := time.Millisecond; ; backoff = min(2*backoff, 25*time.Millisecond) {
		if err := ctx.Err(); err != nil {
			return err
		}
		err := fn(ctx)
		if !errors.Is(err, errConflict) {
			return err
		}
		timer := time.NewTimer(backoff + mathrand.N(backoff))
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
}

type s3Roster struct {
	version
	Members     map[string]time.Time `json:"members"`
	RuntimeURLs map[string]string    `json:"runtime_urls,omitempty"`
}

func (c *S3) Heartbeat(ctx context.Context) (Roster, error) {
	return c.heartbeat(ctx, false, "")
}

func (c *S3) HeartbeatRuntime(ctx context.Context, runtimeURL string) (Roster, error) {
	return c.heartbeat(ctx, false, runtimeURL)
}

func (c *S3) Leave(ctx context.Context) error {
	_, err := c.heartbeat(ctx, true, "")
	return err
}

func (c *S3) readRoster(ctx context.Context) (s3Roster, string, error) {
	var r s3Roster
	etag, err := c.read(ctx, c.prefix+"roster.json", &r)
	if err != nil {
		return r, "", err
	}
	if etag != "" && (!validMember(r.Revision) || r.Members == nil) {
		return r, "", errors.New("invalid S3 rule ownership roster")
	}
	for member, expiry := range r.Members {
		if !validMember(member) || expiry.IsZero() {
			return r, "", errors.New("invalid S3 rule ownership member")
		}
	}
	return r, etag, nil
}

// RuntimeRoster reads the current tenant roster without changing membership.
func (c *S3) RuntimeRoster(ctx context.Context) (Roster, error) {
	r, _, err := c.readRoster(ctx)
	if err != nil {
		return Roster{}, err
	}
	roster := c.liveRoster(r, c.now())
	slices.Sort(roster.Members)
	return roster, nil
}

func (c *S3) liveRoster(r s3Roster, now time.Time) Roster {
	roster := Roster{Self: c.owner}
	if len(r.RuntimeURLs) > 0 {
		roster.RuntimeURLs = make(map[string]string, len(r.RuntimeURLs))
	}
	for member, expiry := range r.Members {
		if now.Before(expiry.Add(c.skew)) {
			roster.Members = append(roster.Members, member)
			if endpoint := r.RuntimeURLs[member]; endpoint != "" {
				roster.RuntimeURLs[member] = endpoint
			}
		}
	}
	return roster
}

func (c *S3) heartbeat(ctx context.Context, leaving bool, runtimeURL string) (Roster, error) {
	var roster Roster
	err := c.update(ctx, func(ctx context.Context) error {
		r, etag, err := c.readRoster(ctx)
		if err != nil {
			return err
		}
		if r.Members == nil {
			r.Members = make(map[string]time.Time)
		}
		now := c.now()
		changed := false
		for member, expiry := range r.Members {
			if !now.Before(expiry.Add(c.skew)) || (leaving && member == c.owner) {
				delete(r.Members, member)
				delete(r.RuntimeURLs, member)
				changed = true
			}
		}
		if !leaving && r.Members[c.owner].Sub(now) <= c.ttl/2 {
			r.Members[c.owner] = now.Add(c.ttl)
			changed = true
		}
		if !leaving && runtimeURL != "" && r.RuntimeURLs[c.owner] != runtimeURL {
			if r.RuntimeURLs == nil {
				r.RuntimeURLs = make(map[string]string)
			}
			r.RuntimeURLs[c.owner] = runtimeURL
			changed = true
		}
		roster = c.liveRoster(r, now)
		if !changed {
			return nil
		}
		return c.replace(ctx, c.prefix+"roster.json", etag, &r.version, &r)
	})
	return roster, err
}
