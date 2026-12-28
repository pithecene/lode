package lode

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
)

// openFSRootStore is an FS store opened through a root on a fresh temporary directory. It skips
// the test where the platform opens no such store.
func openFSRootStore(t *testing.T) RangeStore {
	t.Helper()
	store, _ := openFSRootAt(t, t.TempDir())
	return store
}

// openFSRootAt opens a root on dir and a store through it with opts, and closes the root when the
// test ends. It skips the test where the platform opens no such store.
func openFSRootAt(t *testing.T, dir string, opts ...FSOption) (RangeStore, *os.Root) {
	t.Helper()
	if !rootStoreSupported {
		t.Skip("NewFSRoot opens no store on this platform")
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	store, err := NewFSRoot(root, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return store, root
}

// readKey is the content that store holds at key.
func readKey(t *testing.T, store RangeStore, key string) string {
	t.Helper()
	rc, err := store.Get(t.Context(), key)
	if err != nil {
		t.Fatalf("Get(%s): %v", key, err)
	}
	got, err := io.ReadAll(rc)
	if err := errors.Join(err, rc.Close()); err != nil {
		t.Fatalf("reading %s: %v", key, err)
	}
	return string(got)
}

// A store opened through a root keeps writing into the directory that the root opened after the
// path to it names another directory, syncing each directory it publishes in.
func TestFSRoot_WritesStayInTheOpenedDirectory(t *testing.T) {
	t.Parallel()
	parent := t.TempDir()
	dir := filepath.Join(parent, "store")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	store, _ := openFSRootAt(t, dir, WithSync())
	moved := filepath.Join(parent, "moved")
	if err := os.Rename(dir, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	keys := []string{"a/b/c"}
	if err := store.Put(t.Context(), "a/b/c", strings.NewReader("1")); err != nil {
		t.Fatal(err)
	}
	// A platform without file locks answers errors.ErrUnsupported (CONTRACT_STORAGE).
	switch err := store.CompareAndSwap(t.Context(), "latest", "", "1"); {
	case errors.Is(err, errors.ErrUnsupported):
	case err != nil:
		t.Fatal(err)
	default:
		keys = append(keys, "latest")
	}
	for _, key := range keys {
		if _, err := os.Stat(filepath.Join(dir, filepath.FromSlash(key))); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s reached the directory that now holds the path: %v", key, err)
		}
		got, err := os.ReadFile(filepath.Join(moved, filepath.FromSlash(key)))
		if err != nil || string(got) != "1" {
			t.Errorf("the opened directory holds %q for %s, want \"1\" (%v)", got, key, err)
		}
	}
	if got := readKey(t, store, "a/b/c"); got != "1" {
		t.Fatalf("Get answers %q, want \"1\"", got)
	}
}

// A symbolic link in the store's directory that points outside it leads no read, write or listing
// of a store opened through a root out of the directory. A store opened by path lists the link as
// an object and never what it points at.
func TestFSRoot_AnOutwardLinkLeadsNowhere(t *testing.T) {
	t.Parallel()
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "secret"), []byte("s"), 0o600); err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.Symlink(outside, filepath.Join(dir, "out")); err != nil {
		t.Skipf("the platform makes no symbolic link: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "inside"), []byte("i"), 0o600); err != nil {
		t.Fatal(err)
	}
	store, _ := openFSRootAt(t, dir)
	if _, err := store.Get(t.Context(), "out/secret"); err == nil {
		t.Error("Get(out/secret) read a file outside the store's directory")
	}
	if err := store.Put(t.Context(), "out/new", strings.NewReader("n")); err == nil {
		t.Error("Put(out/new) wrote through the link")
	}
	if _, err := os.Stat(filepath.Join(outside, "new")); !errors.Is(err, os.ErrNotExist) {
		t.Errorf("Put(out/new) left a file outside the store's directory: %v", err)
	}
	for name, s := range map[string]RangeStore{"root": store, "path": mustFS(t, dir)} {
		got, err := s.List(t.Context(), "")
		if err != nil {
			t.Fatalf("%s store: List: %v", name, err)
		}
		if want := []string{"inside", "out"}; !slices.Equal(got, want) {
			t.Errorf("%s store: List = %v, want %v", name, got, want)
		}
	}
}

// mustFS is a store opened by the path dir.
func mustFS(t *testing.T, dir string) RangeStore {
	t.Helper()
	store, err := NewFS(dir)
	if err != nil {
		t.Fatal(err)
	}
	return store
}

// A pointer that CompareAndSwap publishes stays readable by its owner alone, as os.CreateTemp made
// it, while a stored object takes the mode 0o644 before the umask.
func TestFS_CompareAndSwapKeepsThePointerPrivate(t *testing.T) {
	t.Parallel()
	if runtime.GOOS == "windows" {
		t.Skip("Windows keeps no Unix permission bits")
	}
	stores := map[string]func(t *testing.T, dir string) RangeStore{
		"path": mustFS,
		"root": func(t *testing.T, dir string) RangeStore { s, _ := openFSRootAt(t, dir); return s },
	}
	for name, open := range stores {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			dir := t.TempDir()
			store := open(t, dir)
			err := store.CompareAndSwap(t.Context(), "latest", "", "1")
			if errors.Is(err, errors.ErrUnsupported) {
				t.Skip("the platform has no file locks")
			}
			if err != nil {
				t.Fatal(err)
			}
			info, err := os.Stat(filepath.Join(dir, "latest"))
			if err != nil {
				t.Fatal(err)
			}
			if perm := info.Mode().Perm(); perm&0o077 != 0 {
				t.Errorf("the pointer's mode is %v, want no group or other bits", perm)
			}
		})
	}
}

// NewFSRoot refuses a nil root and a zero one, and on the platforms whose os.Root keeps no
// directory it refuses every root.
func TestNewFSRoot_Refusals(t *testing.T) {
	t.Parallel()
	if _, err := NewFSRoot(nil); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("NewFSRoot(nil) = %v, want %v", err, ErrInvalidArgument)
	}
	unsupported := slices.Contains([]string{"windows", "js", "plan9"}, runtime.GOOS)
	if unsupported == rootStoreSupported {
		t.Fatalf("rootStoreSupported is %t on %s", rootStoreSupported, runtime.GOOS)
	}
	if unsupported {
		root, err := os.OpenRoot(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = root.Close() })
		if _, err := NewFSRoot(root); !errors.Is(err, ErrRootStoreUnsupported) {
			t.Errorf("NewFSRoot on %s = %v, want %v", runtime.GOOS, err, ErrRootStoreUnsupported)
		}
		return
	}
	if _, err := NewFSRoot(new(os.Root)); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("NewFSRoot(zero root) = %v, want %v", err, ErrInvalidArgument)
	}
	root, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := root.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFSRoot(root); err == nil {
		t.Error("NewFSRoot opened a store on a closed root")
	}
}
