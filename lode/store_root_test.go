package lode

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// openFSRootStore is an FS store opened through a root on a fresh temporary directory. It skips
// the test where the platform opens no such store.
func openFSRootStore(t *testing.T) RangeStore {
	t.Helper()
	if !rootStoreSupported {
		t.Skip("NewFSRoot opens no store on this platform")
	}
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	store, err := NewFSRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

// A store opened through a root keeps writing into the directory that the root opened after the
// path to it names another directory, and a store opened by that path follows the path.
func TestFSRoot_WritesStayInTheOpenedDirectory(t *testing.T) {
	t.Parallel()
	if !rootStoreSupported {
		t.Skip("NewFSRoot opens no store on this platform")
	}
	parent := t.TempDir()
	dir := filepath.Join(parent, "store")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	store, err := NewFSRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	moved := filepath.Join(parent, "moved")
	if err := os.Rename(dir, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), "a/b", strings.NewReader("1")); err != nil {
		t.Fatal(err)
	}
	if err := store.CompareAndSwap(t.Context(), "latest", "", "1"); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"a/b", "latest"} {
		if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(key))); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s reached the directory that now holds the path: %v", key, err)
		}
		got, err := os.ReadFile(filepath.Join(moved, filepath.FromSlash(key)))
		if err != nil || string(got) != "1" {
			t.Errorf("the opened directory holds %q for %s, want \"1\" (%v)", got, key, err)
		}
	}
	rc, err := store.Get(t.Context(), "a/b")
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(rc)
	if errors.Join(err, rc.Close()) != nil || string(got) != "1" {
		t.Fatalf("Get answers %q, want \"1\" (%v)", got, err)
	}
}

// NewFSRoot refuses a nil root, and a root on a platform that opens no such store.
func TestNewFSRoot_Refusals(t *testing.T) {
	t.Parallel()
	if _, err := NewFSRoot(nil); err == nil {
		t.Error("NewFSRoot(nil) opened a store")
	}
	if rootStoreSupported {
		return
	}
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	if _, err := NewFSRoot(root); !errors.Is(err, ErrRootStoreUnsupported) {
		t.Errorf("NewFSRoot on this platform = %v, want %v", err, ErrRootStoreUnsupported)
	}
}
