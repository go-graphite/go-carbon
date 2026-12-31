package prompart

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	awsmiddleware "github.com/aws/aws-sdk-go-v2/aws/middleware"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/go-graphite/go-carbon/internal/nativearchive/v2part"
	"github.com/go-graphite/go-carbon/internal/prommetrics"
	"github.com/go-graphite/go-carbon/internal/s3store"
)

const (
	intakeLeaseTTL     = 30 * time.Second
	intakeLeaseSafe    = 24 * time.Second
	intakeLeaseRefresh = 12 * time.Second

	// MaxIntakeJournalBytes bounds a single frame on upload and recovery.
	MaxIntakeJournalBytes = 2 << 30

	// DefaultIntakeGroupBytes is the byte budget for an opted-in group window.
	DefaultIntakeGroupBytes = 32 << 20
	maxIntakeGroupBytes     = 256 << 20
)

var (
	ErrIntakeOwned           = errors.New("Prometheus S3 journal prefix already has a writer")
	ErrIntakeFenced          = errors.New("Prometheus S3 journal writer lost ownership")
	ErrIntakeJournalConflict = errors.New("conflicting Prometheus S3 journal group")
)

type IntakeJournalConfig struct {
	Metrics         *prommetrics.Owner
	Client          s3store.Config
	Bucket, Prefix  string
	Timeout         time.Duration
	RequireExisting bool
	GroupWindow     time.Duration
	GroupMaxBytes   int
	GroupPipeline   bool
}

func (cfg IntakeJournalConfig) Validate() error {
	if cfg.Bucket == "" || cfg.Client.Region == "" || len(cfg.Prefix) == 0 || len(cfg.Prefix) > 160 ||
		strings.Trim(cfg.Prefix, "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_") != "" {
		return errors.New("Prometheus S3 journal requires a bucket, region and prefix (letters, digits, hyphens or underscores)")
	}
	if cfg.Client.Endpoint != "" {
		u, err := url.Parse(cfg.Client.Endpoint)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return errors.New("Prometheus S3 journal endpoint must be an HTTP(S) URL")
		}
	}
	if cfg.Timeout < 0 || cfg.Timeout > intakeLeaseSafe/2 {
		return errors.New("Prometheus S3 journal timeout must be at most 12s")
	}
	if cfg.GroupWindow < 0 || cfg.GroupWindow > 5*time.Second {
		return errors.New("Prometheus S3 journal group window must be between 0 and 5s")
	}
	if cfg.GroupMaxBytes < 0 || cfg.GroupMaxBytes > maxIntakeGroupBytes || cfg.GroupMaxBytes != 0 && cfg.GroupWindow == 0 {
		return errors.New("Prometheus S3 journal group byte budget requires a group window and must be at most 256 MiB")
	}
	if cfg.GroupPipeline && cfg.GroupWindow == 0 {
		return errors.New("Prometheus S3 journal group pipeline requires a group window")
	}
	return nil
}

// IntakeJournal addresses one ordered stream. Its owner key and immutable
// groups share an exclusive prefix. Each opened owner has its own lease.
type IntakeJournal struct {
	metrics      *prommetrics.Owner
	client       *s3.Client
	bucket, base string
	timeout      time.Duration
}

func OpenIntakeJournal(ctx context.Context, cfg IntakeJournalConfig) (*IntakeJournal, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.Metrics != nil {
		cfg.Client.APIOptions = append(cfg.Client.APIOptions, cfg.Metrics.S3APIOption(prommetrics.Journal))
		cfg.Metrics.EnableObject(prommetrics.JournalLease)
	}
	client, err := s3store.NewDefaultClient(ctx, cfg.Client)
	if err != nil {
		return nil, err
	}
	timeout := cfg.Timeout
	if timeout == 0 {
		timeout = 5 * time.Second
	}
	return &IntakeJournal{metrics: cfg.Metrics, client: client, bucket: cfg.Bucket, base: "prom-journal-v1/" + cfg.Prefix + "/", timeout: timeout}, nil
}

// IntakeJournalLease is used by one serialized owner during recovery and
// intake. A local suspend-aware clock only shortens the proof window. A
// replacement must observe expiration against S3's Date and Last-Modified.
type IntakeJournalLease struct {
	journal    *IntakeJournal
	etag       string
	start      time.Time
	proof      time.Duration
	checkpoint *intakeCheckpointLease
	reclaim    *IntakeReclaimer
	previous   intakePreviousClaim
}

type intakePreviousClaim struct {
	modified         time.Time
	exists, released bool
}

func (s *IntakeJournal) Claim(ctx context.Context) (*IntakeJournalLease, error) {
	return s.claim(ctx, nil, false, false)
}

func (s *IntakeJournal) claim(ctx context.Context, checkpoint *intakeCheckpointLease, local, requireExisting bool) (_ *IntakeJournalLease, err error) {
	if s.metrics != nil {
		ctx = prommetrics.WithOperation(ctx, prommetrics.JournalLease)
		defer func() { s.metrics.FinishObject(prommetrics.JournalLease, err) }()
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	out, err := s.get(ctx, "owner")
	var etag string
	var previous intakePreviousClaim
	switch {
	case errors.Is(err, fs.ErrNotExist):
		if checkpoint != nil && requireExisting {
			return nil, errors.New("missing Prometheus S3 journal owner record")
		}
	case err != nil:
		return nil, err
	default:
		body, err := readIntakeObject(out, intakeCheckpointOwnerLimit)
		if err != nil {
			return nil, err
		}
		etag = aws.ToString(out.ETag)
		state, token, ok := strings.Cut(string(body), " ")
		if token, err = parseIntakeCheckpointOwner(token, checkpoint, local); err != nil {
			return nil, err
		}
		if etag == "" || !ok || len(token) != len(rand.Text()) || state != "active" && state != "released" {
			return nil, errors.New("invalid Prometheus S3 journal owner record")
		}
		if checkpoint != nil {
			previous = intakePreviousClaim{modified: aws.ToTime(out.LastModified), exists: true, released: state == "released"}
		}
		if state == "active" {
			response, _ := awsmiddleware.GetRawResponse(out.ResultMetadata).(*smithyhttp.Response)
			if response == nil || out.LastModified == nil {
				return nil, errors.New("S3 journal owner response lacks server timestamps")
			}
			now, err := http.ParseTime(response.Header.Get("Date"))
			if err != nil {
				return nil, errors.New("S3 journal owner response has invalid server time")
			}
			if !now.After(out.LastModified.Add(intakeLeaseTTL)) {
				return nil, ErrIntakeOwned
			}
		}
	}
	lease := &IntakeJournalLease{journal: s, etag: etag, checkpoint: checkpoint, previous: previous}
	if err := lease.update(ctx, "active"); err != nil {
		if intakePrecondition(err) {
			return nil, ErrIntakeOwned
		}
		return nil, err
	}
	return lease, nil
}

func (l *IntakeJournalLease) elapsed() time.Duration {
	return max(time.Since(l.start), l.journalClockElapsed(), time.Duration(time.Now().UnixNano()-l.start.UnixNano()))
}

func (l *IntakeJournalLease) journalClockElapsed() time.Duration {
	now := intakeProofClock()
	if now == 0 || l.proof == 0 {
		// Refresh on every operation if a suspend-aware clock is unavailable.
		return intakeLeaseRefresh
	}
	return now - l.proof
}

func (l *IntakeJournalLease) update(ctx context.Context, state string) error {
	start, proof := time.Now(), intakeProofClock()
	body := []byte(state + " " + rand.Text())
	if l.checkpoint != nil {
		body = l.checkpoint.appendOwner(body)
	}
	etag, err := l.journal.put(ctx, "owner", l.etag, body)
	if err != nil && l.checkpoint != nil {
		etag, err = l.confirmOwnerUpdate(ctx, body, err)
	}
	if err != nil {
		return err
	}
	l.etag, l.start, l.proof = etag, start, proof
	return nil
}

// Check renews before the proof is too old for a complete S3 request. An
// expired writer can only rejoin by reopening and replaying the remote stream.
func (l *IntakeJournalLease) Check(ctx context.Context) error {
	if l.checkpoint != nil {
		l.checkpoint.mu.Lock()
		defer l.checkpoint.mu.Unlock()
	}
	return l.check(ctx)
}

func (l *IntakeJournalLease) check(ctx context.Context) error {
	age := l.elapsed()
	if age >= intakeLeaseSafe {
		return ErrIntakeFenced
	}
	if age < intakeLeaseRefresh && age+l.journal.timeout < intakeLeaseSafe {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, min(l.journal.timeout, intakeLeaseSafe-age))
	defer cancel()
	if l.journal.metrics != nil {
		ctx = prommetrics.WithOperation(ctx, prommetrics.JournalLease)
	}
	err := l.update(ctx, "active")
	l.journal.metrics.FinishObject(prommetrics.JournalLease, err)
	if intakePrecondition(err) {
		return ErrIntakeFenced
	}
	return err
}

func (l *IntakeJournalLease) Close() error {
	if l.checkpoint != nil {
		l.checkpoint.mu.Lock()
		defer l.checkpoint.mu.Unlock()
	}
	if l.reclaim != nil {
		l.reclaim.closed = true
	}
	ctx, cancel := context.WithTimeout(context.Background(), l.journal.timeout)
	defer cancel()
	if l.journal.metrics != nil {
		ctx = prommetrics.WithOperation(ctx, prommetrics.JournalLease)
	}
	err := l.update(ctx, "released")
	l.journal.metrics.FinishObject(prommetrics.JournalLease, err)
	if intakePrecondition(err) {
		return ErrIntakeFenced
	}
	return err
}

// Commit verifies the server checksum from the conditional PUT. On a
// conflicting or ambiguous response, only identical stored bytes are a valid
// receipt. Both operations share the original deadline.
func (l *IntakeJournalLease) Commit(ctx context.Context, name string, frame []byte) error {
	if l.checkpoint != nil {
		return errors.New("Prometheus S3 journal group requires a checkpoint frontier")
	}
	_, err := l.commit(ctx, name, frame)
	return err
}

func (l *IntakeJournalLease) commit(ctx context.Context, name string, frame []byte) (v2part.Digest, error) {
	if int64(len(frame)) > MaxIntakeJournalBytes {
		return v2part.Digest{}, fmt.Errorf("%w: journal group exceeds the object size limit", ErrIntakeJournalConflict)
	}
	ctx, cancel := context.WithTimeout(ctx, l.journal.timeout)
	defer cancel()
	if err := l.check(ctx); err != nil {
		return v2part.Digest{}, err
	}
	pin := sha256.Sum256(frame)
	if _, err := l.journal.putFrame(ctx, name, "", frame, pin, nil); err != nil {
		out, readErr := l.journal.get(ctx, name)
		if readErr != nil {
			return v2part.Digest{}, errors.Join(err, readErr)
		}
		actual, readErr := readIntakeObject(out, MaxIntakeJournalBytes)
		if readErr != nil {
			return v2part.Digest{}, errors.Join(err, readErr)
		}
		if !bytes.Equal(actual, frame) {
			return v2part.Digest{}, fmt.Errorf("%w: %s", ErrIntakeJournalConflict, name)
		}
	}
	if l.elapsed() >= intakeLeaseSafe {
		return v2part.Digest{}, ErrIntakeFenced
	}
	return pin, ctx.Err()
}

func (l *IntakeJournalLease) Read(ctx context.Context, name string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(ctx, l.journal.timeout)
	defer cancel()
	if err := l.Check(ctx); err != nil {
		return nil, err
	}
	out, err := l.journal.get(ctx, name)
	if err != nil {
		return nil, err
	}
	return readIntakeObject(out, MaxIntakeJournalBytes)
}

// CheckTail distinguishes the end of the stream from a missing group before
// other committed groups. Both keys use the same zero-padded sequence order.
func (l *IntakeJournalLease) CheckTail(ctx context.Context, missing string) error {
	ctx, cancel := context.WithTimeout(ctx, l.journal.timeout)
	defer cancel()
	if err := l.Check(ctx); err != nil {
		return err
	}
	s := l.journal
	out, err := s.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
		Bucket: &s.bucket, Prefix: aws.String(s.base + "request-"),
		StartAfter: aws.String(s.base + missing), MaxKeys: aws.Int32(1),
	})
	if err != nil {
		return err
	}
	if len(out.Contents) != 0 || aws.ToBool(out.IsTruncated) {
		return fmt.Errorf("missing Prometheus S3 journal group before end of stream: %s", missing)
	}
	return nil
}

func (s *IntakeJournal) get(ctx context.Context, name string) (*s3.GetObjectOutput, error) {
	out, err := s.client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: &s.bucket, Key: aws.String(s.base + name), ChecksumMode: types.ChecksumModeEnabled,
	}, func(o *s3.Options) {
		if name == "owner" {
			o.APIOptions = append(o.APIOptions, awsmiddleware.AddRawResponseToMetadata)
		}
	})
	var api smithy.APIError
	if errors.As(err, &api) && api.ErrorCode() == "NoSuchKey" {
		return nil, fs.ErrNotExist
	}
	return out, err
}

func (s *IntakeJournal) put(ctx context.Context, name, etag string, frame []byte) (string, error) {
	return s.putObserved(ctx, name, etag, frame, nil)
}

func (s *IntakeJournal) putObserved(ctx context.Context, name, etag string, frame []byte, observed *time.Time) (string, error) {
	return s.putFrame(ctx, name, etag, frame, sha256.Sum256(frame), observed)
}

func (s *IntakeJournal) putFrame(ctx context.Context, name, etag string, frame []byte, digest v2part.Digest, observed *time.Time) (string, error) {
	checksum := base64.StdEncoding.EncodeToString(digest[:])
	in := &s3.PutObjectInput{
		Bucket: &s.bucket, Key: aws.String(s.base + name), Body: bytes.NewReader(frame),
		ContentLength: aws.Int64(int64(len(frame))), ChecksumSHA256: &checksum,
	}
	if etag == "" {
		in.IfNoneMatch = aws.String("*")
	} else {
		in.IfMatch = &etag
	}
	var out *s3.PutObjectOutput
	var err error
	if observed == nil {
		out, err = s.client.PutObject(ctx, in)
	} else {
		out, err = s.client.PutObject(ctx, in, func(o *s3.Options) {
			o.APIOptions = append(o.APIOptions, awsmiddleware.AddRawResponseToMetadata)
		})
	}
	if err != nil {
		return "", err
	}
	if aws.ToString(out.ChecksumSHA256) != checksum || aws.ToString(out.ETag) == "" {
		return "", errors.New("S3 journal PUT lacks a matching SHA-256 receipt or ETag")
	}
	if observed != nil {
		*observed, err = intakeS3Time(awsmiddleware.GetRawResponse(out.ResultMetadata))
		if err != nil {
			return "", err
		}
	}
	return *out.ETag, nil
}

func readIntakeObject(out *s3.GetObjectOutput, limit int64) ([]byte, error) {
	body, err := io.ReadAll(io.LimitReader(out.Body, limit+1))
	if err = errors.Join(err, out.Body.Close()); err != nil {
		return nil, err
	}
	digest := sha256.Sum256(body)
	if len(body) == 0 || int64(len(body)) > limit ||
		base64.StdEncoding.EncodeToString(digest[:]) != aws.ToString(out.ChecksumSHA256) {
		return nil, errors.New("invalid Prometheus S3 journal object checksum or length")
	}
	return body, nil
}

func intakePrecondition(err error) bool {
	var api smithy.APIError
	return errors.As(err, &api) && (api.ErrorCode() == "PreconditionFailed" || api.ErrorCode() == "ConditionalRequestConflict")
}
