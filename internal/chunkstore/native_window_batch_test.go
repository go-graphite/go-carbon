package chunkstore

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/cockroachdb/pebble/vfs"
)

func TestNativeWindowDirectRejectsOverBudgetBatchBeforePublication(t *testing.T) {
	s, _ := openTestStore(t, "/store", Options{fs: vfs.NewMem()})
	defer closeTestStore(t, s)
	ctx := context.Background()
	names := []string{"budget.patch"}
	request := NativeRange{
		Operation: strings.Repeat("1", 64), Plan: strings.Repeat("2", 64), Stream: strings.Repeat("3", 64),
		Source: "donor", End: 1, Names: names, Combine: true, Window: &NativeWindow{From: 1, Until: 2},
	}
	identity, hash, err := request.Identity()
	if err != nil {
		t.Fatal(err)
	}
	plan := nativeWindowPlan{batch: s.db.NewBatch(), receipt: NativeReceipt{
		Identity: identity, NamesSHA256: hash, Count: 1, Copied: []byte{0}, Digest: strings.Repeat("4", 64), Bytes: 1,
	}}
	defer plan.batch.Close()
	// Fill the batch up to the cap. The receipt is the mutation that puts it
	// over budget, so there is no publication of any preceding data.
	key := []byte("test/direct-window-mutation")
	if err := plan.batch.Set(key, nil, nil); err != nil {
		t.Fatal(err)
	}
	available := nativeWindowBatchBytes - plan.batch.Len() - 3
	plan.batch.Reset()
	if err := plan.batch.Set(key, make([]byte, available), nil); err != nil {
		t.Fatal(err)
	}
	if err := plan.checkSize(0); err != nil {
		t.Fatal("fixture exceeds the cap before the receipt", err)
	}
	if err := s.commitNativeWindow(ctx, &plan); !errors.Is(err, ErrTransferLimit) {
		t.Fatalf("oversized direct plan: %v", err)
	}
	if got, err := s.readNativeReceipt(ctx, request); !errors.Is(err, pebble.ErrNotFound) {
		t.Fatalf("oversized plan published receipt %+v: %v", got, err)
	}
	if _, closer, err := s.db.Get(key); !errors.Is(err, pebble.ErrNotFound) {
		if closer != nil {
			_ = closer.Close()
		}
		t.Fatalf("oversized plan published data: %v", err)
	}
}
