package whisperpath

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	whisper "github.com/go-graphite/go-whisper"
)

func TestCreateAtomicPublishesCompleteFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "metric.wsp")
	// Use a real Whisper image so the reader can check both the file length
	// and all bytes, including the archive allocation after the header.
	retention := whisper.NewRetention(1, 120)
	source, err := whisper.Create(filepath.Join(dir, "source.wsp"), whisper.Retentions{&retention}, whisper.Average, .5)
	if err != nil {
		t.Fatal(err)
	}
	sourcePath := source.File().Name()
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile(sourcePath)
	if err != nil {
		t.Fatal(err)
	}

	f, err := CreateAtomic(path, func(tmp string) (*os.File, error) {
		header := len(want) - retention.Size()
		if err := os.WriteFile(tmp, want[:header], 0600); err != nil {
			return nil, err
		}
		observed := make(chan error, 1)
		go func() {
			_, err := os.ReadFile(path)
			observed <- err
		}()
		if err := <-observed; !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("reader during archive allocation: got %w, want file absent", err)
		}
		if err := os.WriteFile(tmp, want, 0600); err != nil {
			return nil, err
		}
		return os.Open(tmp)
	}, os.Open)
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("published file differs from the complete image (got %d bytes, want %d)", len(got), len(want))
	}
}

func TestCreateAtomicIncompleteFile(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "metric.wsp")
	failure := errors.New("interrupted allocation")
	_, err := CreateAtomic(path, func(tmp string) (*os.File, error) {
		// This is the observed crash boundary: metadata plus one 16 KiB
		// allocation chunk. Direct creation exposes this unusable file.
		if err := os.WriteFile(tmp, make([]byte, 16424), 0600); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("incomplete file was published: %v", err)
		}
		return nil, failure
	}, os.Open)
	if !errors.Is(err, failure) {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 0 {
		t.Fatalf("failed creation left visible files: %v %v", entries, err)
	}
	// Replay can create the same name successfully after the interruption.
	for _, compressed := range []bool{false, true} {
		name := path
		if compressed {
			name = filepath.Join(dir, "compressed.wsp")
		}
		options := &whisper.Options{Compressed: compressed, FLock: true, OutOfOrder: compressed}
		if err := os.WriteFile(name+".ooo", []byte("old incarnation"), 0600); err != nil {
			t.Fatal(err)
		}
		w, err := CreateAtomic(name, func(tmp string) (*whisper.Whisper, error) {
			retention := whisper.NewRetention(60, 120)
			return whisper.CreateWithOptions(tmp, whisper.Retentions{&retention}, whisper.Average, .5, options)
		}, func(final string) (*whisper.Whisper, error) { return whisper.OpenWithOptions(final, options) }, name+".ooo")
		if err != nil {
			t.Fatal(err)
		}
		if w.File().Name() != name {
			t.Fatalf("handle retained temporary path %q", w.File().Name())
		}
		if _, err := os.Stat(name + ".ooo"); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("old sidecar survived creation: %v", err)
		}
		if err := w.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestCreateAtomicPreservesPublishedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "metric.wsp")
	if err := os.WriteFile(path, []byte("existing"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path+".ooo", []byte("existing correction"), 0600); err != nil {
		t.Fatal(err)
	}
	f, err := CreateAtomic(path, os.Create, os.Open, path+".ooo")
	if err != nil {
		t.Fatal(err)
	}
	_ = f.Close()
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "existing" {
		t.Fatalf("replaced published file: %q %v", got, err)
	}
	got, err = os.ReadFile(path + ".ooo")
	if err != nil || string(got) != "existing correction" {
		t.Fatalf("removed a published file's sidecar: %q %v", got, err)
	}
}
