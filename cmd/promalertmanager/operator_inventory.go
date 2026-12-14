package main

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"

	"github.com/go-graphite/go-carbon/internal/promalertmanager/alertstore"
)

func filesystemOperatorTenants(root *os.Root) func(context.Context) ([]string, error) {
	return func(ctx context.Context) ([]string, error) {
		info, err := root.Lstat("alerts")
		if errors.Is(err, fs.ErrNotExist) {
			return nil, nil
		}
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			return nil, errors.New("Alertmanager configuration inventory is not a directory")
		}
		files, err := fs.ReadDir(root.FS(), "alerts")
		if err != nil {
			return nil, err
		}
		var tenants []string
		for _, file := range files {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if file.Type().IsRegular() && alertstore.ValidateTenant(file.Name()) == nil {
				tenants = append(tenants, file.Name())
			}
		}
		return tenants, nil
	}
}

func s3OperatorTenants(client s3.ListObjectsV2APIClient, bucket, prefix string) func(context.Context) ([]string, error) {
	directory := "alerts/"
	if prefix != "" {
		directory = prefix + "/" + directory
	}
	return func(ctx context.Context) ([]string, error) {
		pages := s3.NewListObjectsV2Paginator(client, &s3.ListObjectsV2Input{
			Bucket: aws.String(bucket), Prefix: aws.String(directory), Delimiter: aws.String("/"),
		}, func(o *s3.ListObjectsV2PaginatorOptions) { o.StopOnDuplicateToken = true })
		var tenants []string
		for pages.HasMorePages() {
			page, err := pages.NextPage(ctx)
			if err != nil {
				return nil, err
			}
			for _, object := range page.Contents {
				id, ok := strings.CutPrefix(aws.ToString(object.Key), directory)
				if ok && alertstore.ValidateTenant(id) == nil {
					tenants = append(tenants, id)
				}
			}
		}
		return tenants, nil
	}
}
