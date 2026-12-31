package main

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
)

func TestServeRejectsExternalOperatorListenerBeforeOpeningBucket(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "bucket")
	for _, addr := range []string{"0.0.0.0:0", "[::]:0", "localhost:0", "not-an-address"} {
		args := []string{"serve", "-bucket-dir", dir, "-tenants", "*", "-operator-listen", addr}
		if err := run(t.Context(), args, io.Discard, io.Discard); err == nil || !strings.Contains(err.Error(), "-operator-listen must be a loopback") {
			t.Fatalf("%s: %v", addr, err)
		}
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("invalid flags touched bucket: %v", err)
	}
}

func TestFilesystemOperatorInventory(t *testing.T) {
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	list := filesystemOperatorTenants(root)
	if got, err := list(t.Context()); err != nil || len(got) != 0 {
		t.Fatalf("empty bucket: %v, %v", got, err)
	}
	if err := root.MkdirAll("alerts/nested", 0700); err != nil {
		t.Fatal(err)
	}
	for _, filename := range []string{"alerts/fixture", "alerts/#alertstore-temporary", "alerts/nested/another"} {
		if err := root.WriteFile(filename, nil, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := root.Symlink("fixture", "alerts/link"); err != nil {
		t.Fatal(err)
	}
	if got, err := list(t.Context()); err != nil || !slices.Equal(got, []string{"fixture"}) {
		t.Fatalf("inventory: %v, %v", got, err)
	}
}

type operatorListFunc func(context.Context, *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error)

func (f operatorListFunc) ListObjectsV2(ctx context.Context, req *s3.ListObjectsV2Input, _ ...func(*s3.Options)) (*s3.ListObjectsV2Output, error) {
	return f(ctx, req)
}

func TestS3OperatorInventoryPrefixAndContinuation(t *testing.T) {
	var cursors []string
	client := operatorListFunc(func(_ context.Context, req *s3.ListObjectsV2Input) (*s3.ListObjectsV2Output, error) {
		if aws.ToString(req.Bucket) != "bucket" || aws.ToString(req.Prefix) != "shared1/alerts/" || aws.ToString(req.Delimiter) != "/" {
			t.Fatalf("unexpected request: %v", req)
		}
		cursor := aws.ToString(req.ContinuationToken)
		cursors = append(cursors, cursor)
		if cursor == "" {
			return &s3.ListObjectsV2Output{
				Contents: []types.Object{
					{Key: aws.String("shared1/alerts/one")},
					{Key: aws.String("shared1/alertmanager/unrelated")},
					{Key: aws.String("shared1/alerts/")},
					{Key: aws.String("shared1/alerts/nested/invalid")},
				},
				IsTruncated: aws.Bool(true), NextContinuationToken: aws.String("next"),
			}, nil
		}
		return &s3.ListObjectsV2Output{
			Contents: []types.Object{{Key: aws.String("shared1/alerts/two")}},
		}, nil
	})
	ids, err := s3OperatorTenants(client, "bucket", "shared1")(t.Context())
	if err != nil || !slices.Equal(ids, []string{"one", "two"}) || !slices.Equal(cursors, []string{"", "next"}) {
		t.Fatalf("inventory: ids=%v cursors=%v err=%v", ids, cursors, err)
	}
}
