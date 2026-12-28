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

	"github.com/pithecene/lode/internal/errs"
)

// openFSRootStore is an FS store opened through a root on a fresh temporary directory. It skips
// the test where the platform opens no such store.
func openFSRootStore(t *testing.T) RangeStore {
	t.Helper()
	store := openFSRootAt(t, t.TempDir())
	return store
}

// openFSRootAt is a store opened with opts through a root on dir, which closes when the test
// ends. It skips the test where the platform opens no such store.
func openFSRootAt(t *testing.T, dir string, opts ...FSOption) RangeStore {
	t.Helper()
	if !rootStoreSupported {
		t.Skip("NewFSRoot opens no store on this platform")
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { errs.DiscardClose(root) })
	store, err := NewFSRoot(root, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return store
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
	store := openFSRootAt(t, dir, WithSync())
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
	dir, outside := linkedStore(t, "out", "secret")
	if err := os.WriteFile(filepath.Join(dir, "inside"), []byte("i"), 0o600); err != nil {
		t.Fatal(err)
	}
	store := openFSRootAt(t, dir)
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

// linkedStore is a store directory whose entry link is a symbolic link to another directory, target,
// which holds the file named file. It skips the test where the platform makes no link.
func linkedStore(t *testing.T, link, file string) (dir, target string) {
	t.Helper()
	target = t.TempDir()
	if err := os.WriteFile(filepath.Join(target, file), []byte(file), 0o600); err != nil {
		t.Fatal(err)
	}
	dir = t.TempDir()
	if err := os.Symlink(target, filepath.Join(dir, link)); err != nil {
		t.Skipf("the platform makes no symbolic link: %v", err)
	}
	return dir, target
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
		"root": func(t *testing.T, dir string) RangeStore { return openFSRootAt(t, dir) },
	}
	for name, open := range stores {
		t.Run(name, func(t *testing.T) {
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
	for name, root := range map[string]*os.Root{"nil": nil, "zero": new(os.Root)} {
		if _, err := NewFSRoot(root); !errors.Is(err, ErrInvalidArgument) {
			t.Errorf("NewFSRoot(%s root) = %v, want %v", name, err, ErrInvalidArgument)
		}
	}
	opened, err := os.OpenRoot(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { errs.DiscardClose(opened) })
	if _, err := NewFSRoot(opened, nil); !errors.Is(err, ErrInvalidArgument) {
		t.Errorf("NewFSRoot with a nil option = %v, want %v", err, ErrInvalidArgument)
	}
	unsupported := slices.Contains([]string{"windows", "js", "plan9", "wasip1"}, runtime.GOOS)
	if unsupported == rootStoreSupported {
		t.Fatalf("rootStoreSupported is %t on %s", rootStoreSupported, runtime.GOOS)
	}
	if unsupported {
		root, err := os.OpenRoot(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { errs.DiscardClose(root) })
		if _, err := NewFSRoot(root); !errors.Is(err, ErrRootStoreUnsupported) {
			t.Errorf("NewFSRoot on %s = %v, want %v", runtime.GOOS, err, ErrRootStoreUnsupported)
		}
		return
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

// A store opened by a path that is a symbolic link to its directory lists the directory's keys,
// with or without a trailing slash.
func TestFS_ListsThroughALinkToItsDirectory(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(dir, link); err != nil {
		t.Skipf("the platform makes no symbolic link: %v", err)
	}
	if err := mustFS(t, dir).Put(t.Context(), "a/b", strings.NewReader("1")); err != nil {
		t.Fatal(err)
	}
	for _, root := range []string{link, link + string(filepath.Separator)} {
		got, err := mustFS(t, root).List(t.Context(), "")
		if err != nil {
			t.Fatalf("List through %s: %v", root, err)
		}
		if want := []string{"a/b"}; !slices.Equal(got, want) {
			t.Errorf("List through %s = %v, want %v", root, got, want)
		}
	}
}

// A listing whose prefix names a symbolic link to a directory answers only keys that begin with
// the prefix: the link is an object of its own name, and the walk never enters it.
func TestFS_ListAtALinkKeepsItsPrefix(t *testing.T) {
	t.Parallel()
	dir, _ := linkedStore(t, "alias", "x")
	stores := map[string]RangeStore{"path": mustFS(t, dir)}
	if rootStoreSupported {
		stores["root"] = openFSRootAt(t, dir)
	}
	for name, store := range stores {
		for prefix, want := range map[string][]string{"alias/": nil, "al": {"alias"}, "alias": {"alias"}} {
			got, err := store.List(t.Context(), prefix)
			if err != nil {
				t.Fatalf("%s store: List(%q): %v", name, prefix, err)
			}
			if !slices.Equal(got, want) {
				t.Errorf("%s store: List(%q) = %v, want %v", name, prefix, got, want)
			}
		}
	}
}
