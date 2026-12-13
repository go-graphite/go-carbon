package rulestore

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io/fs"
	"slices"
	"strings"
)

var (
	ErrGroupNotFound     = errors.New("group does not exist")
	ErrNamespaceNotFound = errors.New("group namespace does not exist")
	// ErrMutationRateLimited is an object-specific storage throttling error.
	// Bucket adapters may wrap it when the rate limit is on this key.
	ErrMutationRateLimited = errors.New("rule group object mutation rate limited")
)

// Bucket is the object storage contract. List returns full keys for a directory prefix,
// and Get returns fs.ErrNotExist (or wraps it) for an absent object. A backend
// controls whether Delete of an absent object succeeds.
type Bucket interface {
	List(ctx context.Context, prefix string) ([]string, error)
	Get(ctx context.Context, key string) ([]byte, error)
	Put(ctx context.Context, key string, body []byte) error
	Delete(ctx context.Context, key string) error
}

type Store struct {
	Bucket Bucket
}

type Key struct {
	Tenant, Namespace, Group string
}

func ValidateTenant(tenant string) error {
	for i := range len(tenant) {
		c := tenant[i]
		if !strings.ContainsRune("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789!-_.*'()", rune(c)) {
			return fmt.Errorf("tenant ID '%s' contains unsupported character '%c'", tenant, c)
		}
	}
	switch {
	case len(tenant) > 150:
		return errors.New("tenant ID is too long: max 150 characters")
	case tenant == "." || tenant == "..":
		return errors.New("tenant ID is '.' or '..'")
	}
	return nil
}

// ObjectKey returns the existing padded base64url bucket layout.
func (k Key) ObjectKey() (string, error) {
	prefix, err := keyPrefix(k.Tenant, k.Namespace)
	if err != nil {
		return "", err
	}
	if k.Namespace == "" || k.Group == "" {
		return "", errors.New("namespace and group must be nonempty")
	}
	return prefix + base64.URLEncoding.EncodeToString([]byte(k.Group)), nil
}

func keyPrefix(tenant, namespace string) (string, error) {
	if tenant == "" {
		return "", errors.New("tenant must be nonempty")
	}
	if err := ValidateTenant(tenant); err != nil {
		return "", err
	}
	prefix := "rules/" + tenant + "/"
	if namespace != "" {
		prefix += base64.URLEncoding.EncodeToString([]byte(namespace)) + "/"
	}
	return prefix, nil
}

func ParseKey(object string) (Key, error) {
	fields := strings.Split(object, "/")
	if len(fields) == 4 && fields[0] == "rules" {
		ns, nsErr := base64.URLEncoding.DecodeString(fields[2])
		name, nameErr := base64.URLEncoding.DecodeString(fields[3])
		key := Key{fields[1], string(ns), string(name)}
		if canonical, err := key.ObjectKey(); nsErr == nil && nameErr == nil && err == nil && canonical == object {
			return key, nil
		}
	}
	return Key{}, fmt.Errorf("invalid rule group object key %q", object)
}

func (s Store) ListKeys(ctx context.Context, tenant, namespace string) ([]Key, error) {
	prefix, err := keyPrefix(tenant, namespace)
	if err != nil {
		return nil, err
	}
	objects, err := s.Bucket.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	// Filesystem and S3 traverse object names in encoded key order.
	slices.Sort(objects)
	keys := make([]Key, 0, len(objects))
	for _, object := range objects {
		if !strings.HasPrefix(object, prefix) {
			continue
		}
		if key, err := ParseKey(object); err == nil {
			keys = append(keys, key)
		}
	}
	return keys, nil
}

func (s Store) List(ctx context.Context, tenant, namespace string) ([]Group, error) {
	keys, err := s.ListKeys(ctx, tenant, namespace)
	if err != nil {
		return nil, err
	}
	groups := make([]Group, 0, len(keys))
	for _, key := range keys {
		group, err := s.Get(ctx, key)
		if errors.Is(err, ErrGroupNotFound) {
			continue // An object can be deleted after listing.
		}
		if err != nil {
			return nil, fmt.Errorf("get rule group user=%q, namespace=%q, name=%q: %w", key.Tenant, key.Namespace, key.Group, err)
		}
		if key != (Key{group.User, group.Namespace, group.Name}) {
			return nil, fmt.Errorf("mismatch between requested rule group and loaded rule group, requested: user=%q, namespace=%q, group=%q, loaded: user=%q, namespace=%q, group=%q",
				key.Tenant, key.Namespace, key.Group, group.User, group.Namespace, group.Name)
		}
		groups = append(groups, group)
	}
	return groups, nil
}

func (s Store) Get(ctx context.Context, key Key) (Group, error) {
	object, err := key.ObjectKey()
	if err != nil {
		return Group{}, err
	}
	body, err := s.Bucket.Get(ctx, object)
	if errors.Is(err, fs.ErrNotExist) {
		return Group{}, ErrGroupNotFound
	}
	local := strings.TrimPrefix(object, "rules/"+key.Tenant+"/")
	if err != nil {
		return Group{}, fmt.Errorf("failed to get rule group %s: %w", local, err)
	}
	group, err := Decode(body)
	if err != nil {
		return Group{}, fmt.Errorf("failed to unmarshal rule group %s: %w", local, err)
	}
	return group, nil
}

func (s Store) Put(ctx context.Context, key Key, group Group) error {
	object, err := key.ObjectKey()
	if err != nil {
		return err
	}
	group.User, group.Namespace, group.Name = key.Tenant, key.Namespace, key.Group
	return s.Bucket.Put(ctx, object, Encode(group))
}

func (s Store) Delete(ctx context.Context, key Key) error {
	object, err := key.ObjectKey()
	if err != nil {
		return err
	}
	if err := s.Bucket.Delete(ctx, object); errors.Is(err, fs.ErrNotExist) {
		return ErrGroupNotFound
	} else {
		return err
	}
}

func (s Store) DeleteNamespace(ctx context.Context, tenant, namespace string) error {
	if namespace == "" {
		return errors.New("namespace must be nonempty")
	}
	keys, err := s.ListKeys(ctx, tenant, namespace)
	if err != nil {
		return err
	}
	if len(keys) == 0 {
		return ErrNamespaceNotFound
	}
	for _, key := range keys {
		object, err := key.ObjectKey()
		if err != nil {
			return err
		}
		if err := s.Bucket.Delete(ctx, object); err != nil {
			return err
		}
	}
	return nil
}
