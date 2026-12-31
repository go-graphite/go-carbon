package prompart

import (
	"context"
	"fmt"
	"io/fs"
	"maps"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"golang.org/x/sync/errgroup"
)

// A Standard LIST costs roughly thirteen HEAD requests. Spend at most one
// page per thirteen exact candidates, including when proving absence.
const retentionListMinKeys = 13

type retentionKeyObserver struct {
	client   *s3.Client
	bucket   string
	timeout  time.Duration
	prefixes []string
}

func (r *IntakeReclaimer) retentionKeyObserver() retentionKeyObserver {
	j := r.lease.journal
	o := retentionKeyObserver{client: j.client, bucket: j.bucket, timeout: j.timeout}
	if r.compact != nil {
		s := r.scope
		o.prefixes = []string{s.journal + "request-", s.checkpointV1, s.checkpointV2,
			strings.Replace(s.checkpointV1, "checkpoint-v1/", "checkpoint-base-v1/", 1),
			s.seals, fmt.Sprintf("%s%x", s3PublicationRoot, s.seals)}
	}
	return o
}

// A conclusive LIST covers only the exact plan keys in its closed interval.
func (o retentionKeyObserver) page(ctx context.Context, keys []intakeDeleteKey) func(string) (types.Object, error) {
	listed := make(map[string]types.Object)
	if len(keys) >= retentionListMinKeys && len(o.prefixes) != 0 && supportsOrderedS3List(o.client, o.bucket) {
		for _, prefix := range o.prefixes {
			var scoped []intakeDeleteKey
			for _, ref := range keys {
				if strings.HasPrefix(ref.Key, prefix) {
					scoped = append(scoped, ref)
				}
			}
			if len(scoped) >= retentionListMinKeys {
				maps.Copy(listed, o.list(ctx, prefix, scoped))
			}
		}
	}
	lookup := func(key string) (types.Object, error) {
		if object, known := listed[key]; known {
			if object.Key == nil {
				return object, fs.ErrNotExist
			}
			return object, nil
		}
		head, err := headRetentionObject(ctx, o.client, o.bucket, o.timeout, key)
		if err != nil {
			return types.Object{}, err
		}
		return types.Object{ETag: head.ETag, Size: head.ContentLength}, nil
	}
	if len(keys) <= retentionDeleteBatch {
		return lookup
	}
	type observation struct {
		object types.Object
		err    error
	}
	index := make(map[string]int)
	heads := make([]observation, len(keys))
	var group errgroup.Group
	group.SetLimit(maxS3Uploads)
	for i, ref := range keys {
		if _, known := listed[ref.Key]; !known {
			index[ref.Key] = i
			group.Go(func() error {
				heads[i].object, heads[i].err = lookup(ref.Key)
				return nil
			})
		}
	}
	_ = group.Wait()
	return func(key string) (types.Object, error) {
		if i, ok := index[key]; ok {
			return heads[i].object, heads[i].err
		}
		return lookup(key)
	}
}

func (o retentionKeyObserver) list(ctx context.Context, prefix string, keys []intakeDeleteKey) map[string]types.Object {
	first, last := keys[0].Key, keys[0].Key
	for _, ref := range keys[1:] {
		first, last = min(first, ref.Key), max(last, ref.Key)
	}
	// StartAfter is exclusive. A proper prefix sorts before the first
	// candidate, including if that candidate is itself a discovery object.
	after := first[:len(first)-1]
	input := &s3.ListObjectsV2Input{Bucket: &o.bucket, Prefix: &prefix, StartAfter: &after}
	seen := make(map[string]types.Object, len(keys))
	for _, ref := range keys {
		seen[ref.Key] = types.Object{}
	}
	tokens := make(map[string]struct{})
	previous := after
	for range min(128, len(keys)/retentionListMinKeys, (len(keys)+retentionDeleteBatch-1)/retentionDeleteBatch) {
		if checkCatalogFence(ctx, o.timeout) != nil {
			return nil
		}
		call, cancel := context.WithTimeout(ctx, o.timeout)
		page, err := o.client.ListObjectsV2(call, input)
		cancel()
		if err != nil || page.IsTruncated == nil || page.KeyCount == nil || len(page.Contents) != int(*page.KeyCount) ||
			len(page.Contents) > 1000 || len(page.CommonPrefixes) != 0 || aws.ToString(page.Delimiter) != "" ||
			aws.ToString(page.ContinuationToken) != aws.ToString(input.ContinuationToken) ||
			page.Prefix != nil && *page.Prefix != prefix || page.StartAfter != nil && *page.StartAfter != after {
			return nil
		}
		for _, object := range page.Contents {
			key := aws.ToString(object.Key)
			if key <= previous || !strings.HasPrefix(key, prefix) || object.Size == nil || *object.Size < 0 || aws.ToString(object.ETag) == "" {
				return nil
			}
			previous = key
			if _, wanted := seen[key]; wanted {
				seen[key] = object
			}
		}
		token := aws.ToString(page.NextContinuationToken)
		if !*page.IsTruncated && token == "" {
			return seen
		}
		if _, repeated := tokens[token]; repeated || token == "" || !*page.IsTruncated || len(page.Contents) == 0 {
			return nil
		}
		if previous >= last {
			return seen
		}
		tokens[token] = struct{}{}
		input.ContinuationToken = page.NextContinuationToken
	}
	return nil
}
