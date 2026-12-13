package rulestore

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func TestFilesystemStore(t *testing.T) {
	ctx := t.Context()
	fs, err := OpenFilesystem(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fs.Close() })
	store := Store{Bucket: fs}
	key := Key{Tenant: "test", Namespace: "x/y %#", Group: "π / %"}
	other := Key{Tenant: "other", Namespace: key.Namespace, Group: key.Group}
	object, err := key.ObjectKey()
	if err != nil {
		t.Fatal(err)
	}
	if object != "rules/test/eC95ICUj/z4AgLyAl" {
		t.Fatalf("object key = %q", object)
	}
	if parsed, err := ParseKey(object); err != nil || parsed != key {
		t.Fatalf("ParseKey = %+v, %v", parsed, err)
	}
	for _, k := range []Key{key, other} {
		if err := store.Put(ctx, k, Group{}); err != nil {
			t.Fatal(err)
		}
	}
	if err := fs.Put(ctx, "rules/test/invalid", []byte("unrelated object")); err != nil {
		t.Fatal(err)
	}
	keys, err := store.ListKeys(ctx, key.Tenant, "")
	if err != nil || !reflect.DeepEqual(keys, []Key{key}) {
		t.Fatalf("ListKeys = %v, %v", keys, err)
	}
	if err := store.DeleteNamespace(ctx, key.Tenant, key.Namespace); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Get(ctx, key); !errors.Is(err, ErrGroupNotFound) {
		t.Fatalf("group survived namespace deletion: %v", err)
	}
	if _, err := store.Get(ctx, other); err != nil {
		t.Fatalf("other tenant's group was affected: %v", err)
	}
	if err := store.Delete(ctx, key); err != nil {
		t.Fatalf("filesystem group deletion should be idempotent: %v", err)
	}
	if err := store.DeleteNamespace(ctx, key.Tenant, key.Namespace); !errors.Is(err, ErrNamespaceNotFound) {
		t.Fatalf("empty namespace deletion: %v", err)
	}
	if _, err := fs.Get(ctx, "rules/test/invalid"); err != nil {
		t.Fatalf("unrelated key affected: %v", err)
	}
	invalid := Key{Tenant: "../other", Namespace: key.Namespace, Group: key.Group}
	if err := store.Put(ctx, invalid, Group{}); err == nil {
		t.Fatal("accepted invalid tenant")
	}

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	if err := store.Put(canceled, key, Group{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled write: %v", err)
	}
	if _, err := store.Get(ctx, key); !errors.Is(err, ErrGroupNotFound) {
		t.Fatalf("canceled write published a group: %v", err)
	}
}

func TestFilesystemAtomicReplacement(t *testing.T) {
	ctx := t.Context()
	fs, err := OpenFilesystem(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = fs.Close() })
	store := Store{Bucket: fs}
	key := Key{Tenant: "test", Namespace: "ns", Group: "group"}
	write := func(expr string) error {
		return store.Put(ctx, key, Group{Rules: []Rule{{Expr: expr}}})
	}
	expressions := []string{strings.Repeat("a", 16<<10), strings.Repeat("b", 16<<10)}
	if err := write(expressions[0]); err != nil {
		t.Fatal(err)
	}

	var writers sync.WaitGroup
	for _, expr := range expressions {
		writers.Go(func() {
			for range 4 {
				if err := write(expr); err != nil {
					t.Error(err)
					return
				}
			}
		})
	}
	for range 16 {
		g, err := store.Get(ctx, key)
		if err != nil {
			t.Error(err)
			break
		}
		if len(g.Rules) != 1 || (g.Rules[0].Expr != expressions[0] && g.Rules[0].Expr != expressions[1]) {
			t.Error("observed a partial object")
			break
		}
	}
	writers.Wait()
}
