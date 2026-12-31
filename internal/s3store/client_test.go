package s3store

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

func TestClientObjectReads(t *testing.T) {
	const (
		region       = "us-west-2"
		bucket       = "test-bucket"
		key          = "inventory/part"
		accessKey    = "test-access-key"
		sessionToken = "test-session-token"
		byteRange    = "bytes=3-6"
		contentRange = "bytes 3-6/10"
		etag         = `"test-etag"`
	)

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		date, err := time.Parse("20060102T150405Z", r.Header.Get("X-Amz-Date"))
		if err != nil {
			t.Errorf("invalid X-Amz-Date header: %v", err)
		}
		if got := r.Header.Get("X-Amz-Security-Token"); got != sessionToken {
			t.Errorf("X-Amz-Security-Token = %q, want %q", got, sessionToken)
		}
		auth := r.Header.Get("Authorization")
		scope := "AWS4-HMAC-SHA256 Credential=" + accessKey + "/" + date.Format("20060102") + "/" + region + "/s3/aws4_request, "
		if !strings.HasPrefix(auth, scope) || !strings.Contains(auth, "SignedHeaders=") ||
			!strings.Contains(auth, "x-amz-security-token") || !strings.Contains(auth, "Signature=") {
			t.Errorf("unexpected Authorization header %q", auth)
		}

		switch {
		case r.Method == http.MethodHead && r.URL.Path == "/"+bucket+"/"+key:
			w.Header().Set("Content-Length", "10")
			w.Header().Set("ETag", etag)
		case r.Method == http.MethodGet && r.URL.Path == "/"+bucket+"/"+key:
			if got := r.Header.Get("Range"); got != byteRange {
				t.Errorf("Range = %q, want %q", got, byteRange)
			}
			w.Header().Set("Content-Range", contentRange)
			w.WriteHeader(http.StatusPartialContent)
			_, _ = io.WriteString(w, "3456")
		case r.Method == http.MethodGet && r.URL.Path == "/"+bucket+"/missing":
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(http.StatusNotFound)
			_, _ = io.WriteString(w, "<Error><Code>NoSuchKey</Code><Message>missing object</Message></Error>")
		default:
			t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()

	client, err := NewClient(Config{
		Endpoint:    server.URL,
		Region:      region,
		PathStyle:   true,
		Credentials: credentials.NewStaticCredentialsProvider(accessKey, "test-secret-key", sessionToken),
		HTTPClient:  server.Client(),
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()

	head, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToInt64(head.ContentLength) != 10 || aws.ToString(head.ETag) != etag {
		t.Fatalf("HEAD length = %d, ETag = %q", aws.ToInt64(head.ContentLength), aws.ToString(head.ETag))
	}

	obj, err := client.GetObject(ctx, &s3.GetObjectInput{
		Bucket: aws.String(bucket),
		Key:    aws.String(key),
		Range:  aws.String(byteRange),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer obj.Body.Close()
	body, err := io.ReadAll(obj.Body)
	if err != nil {
		t.Fatal(err)
	}
	if aws.ToString(obj.ContentRange) != contentRange || string(body) != "3456" {
		t.Fatalf("GET Content-Range = %q, body = %q", aws.ToString(obj.ContentRange), body)
	}

	_, err = client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String("missing")})
	var apiErr smithy.APIError
	var responseErr *smithyhttp.ResponseError
	if !errors.As(err, &apiErr) || apiErr.ErrorCode() != "NoSuchKey" ||
		!errors.As(err, &responseErr) || responseErr.HTTPStatusCode() != http.StatusNotFound {
		t.Fatalf("missing object error = %v, want HTTP 404 NoSuchKey", err)
	}
}
