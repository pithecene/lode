package lode

import (
	"crypto/rand"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// fsDir is the directory in which a file store resolves its keys. Every name it takes is
// relative to that directory and local to it ("." names the directory itself), so the store
// holds one implementation of the storage contract over either directory: a path (NewFS) or a
// held os.Root (NewFSRoot), through which no name or symbolic link resolves outside the
// directory, whatever happens to the path above it. Every method returns the file system's error
// unchanged, and the store adds its context.
type fsDir interface {
	stat(name string) (fs.FileInfo, error)
	// lstat describes a symbolic link itself rather than its target.
	lstat(name string) (fs.FileInfo, error)
	mkdirAll(name string) error
	// create opens a new file for writing with mode perm, and fails where the name exists.
	create(name string, perm os.FileMode) (*os.File, error)
	// open opens a file for reading and writing, creating it where it is absent.
	open(name string) (*os.File, error)
	// openRead opens a stored object for reading. Outside Windows an open file never prevents
	// another process from replacing or deleting the object.
	openRead(name string) (*os.File, error)
	// openDir opens a directory to read or sync it.
	openDir(name string) (*os.File, error)
	readFile(name string) ([]byte, error)
	link(oldname, newname string) error
	// replace atomically renames from to to, replacing an existing to.
	replace(from, to string) error
	remove(name string) error
	// readDir answers the directory's entries sorted by name, as os.ReadDir does. An entry's
	// type is its own, so a symbolic link to a directory is not a directory.
	readDir(name string) ([]fs.DirEntry, error)
}

// tempName is a fresh name in dir for a temporary file, which List and ListPrefixes never
// report (storepath.ReservedPrefix).
func tempName(dir, kind string) string {
	return filepath.Join(dir, tempPrefix+kind+rand.Text())
}

// pathDir resolves each name under a directory's path, as NewFS has always done.
type pathDir struct{ root string }

func (d pathDir) path(name string) string { return filepath.Join(d.root, name) }

func (d pathDir) stat(name string) (fs.FileInfo, error) { return os.Stat(d.path(name)) }

func (d pathDir) lstat(name string) (fs.FileInfo, error) { return os.Lstat(d.path(name)) }

func (d pathDir) mkdirAll(name string) error { return os.MkdirAll(d.path(name), 0o755) }

func (d pathDir) create(name string, perm os.FileMode) (*os.File, error) {
	return os.OpenFile(d.path(name), os.O_RDWR|os.O_CREATE|os.O_EXCL, perm) //nolint:gosec // name is local to the store's root (fsStore.resolve)
}

func (d pathDir) open(name string) (*os.File, error) {
	return os.OpenFile(d.path(name), os.O_CREATE|os.O_RDWR, 0o644) //nolint:gosec // name is local to the store's root (fsStore.resolve)
}

func (d pathDir) openRead(name string) (*os.File, error) { return openRead(d.path(name)) }

func (d pathDir) openDir(name string) (*os.File, error) {
	return os.Open(d.path(name)) //nolint:gosec // name is local to the store's root (fsStore.resolve)
}

func (d pathDir) readFile(name string) ([]byte, error) {
	return os.ReadFile(d.path(name)) //nolint:gosec // name is local to the store's root (fsStore.resolve)
}

func (d pathDir) link(oldname, newname string) error {
	return os.Link(d.path(oldname), d.path(newname))
}

func (d pathDir) replace(from, to string) error { return replaceFile(d.path(from), d.path(to)) }

func (d pathDir) remove(name string) error { return os.Remove(d.path(name)) }

func (d pathDir) readDir(name string) ([]fs.DirEntry, error) { return os.ReadDir(d.path(name)) }

// rootDir resolves each name through a held os.Root, so no name or symbolic link resolves outside
// the directory that the root opened, even where the path above it is replaced after the store
// opens.
type rootDir struct{ root *os.Root }

func (d rootDir) stat(name string) (fs.FileInfo, error) { return d.root.Stat(name) }

func (d rootDir) lstat(name string) (fs.FileInfo, error) { return d.root.Lstat(name) }

func (d rootDir) mkdirAll(name string) error { return d.root.MkdirAll(name, 0o755) }

func (d rootDir) create(name string, perm os.FileMode) (*os.File, error) {
	return d.root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, perm)
}

func (d rootDir) open(name string) (*os.File, error) {
	return d.root.OpenFile(name, os.O_CREATE|os.O_RDWR, 0o644)
}

func (d rootDir) openRead(name string) (*os.File, error) { return d.root.Open(name) }

func (d rootDir) openDir(name string) (*os.File, error) { return d.root.Open(name) }

func (d rootDir) readFile(name string) ([]byte, error) { return d.root.ReadFile(name) }

func (d rootDir) link(oldname, newname string) error { return d.root.Link(oldname, newname) }

func (d rootDir) replace(from, to string) error { return d.root.Rename(from, to) }

func (d rootDir) remove(name string) error { return d.root.Remove(name) }

func (d rootDir) readDir(name string) ([]fs.DirEntry, error) {
	dir, err := d.root.Open(name)
	if err != nil {
		return nil, err
	}
	entries, err := dir.ReadDir(-1)
	if closeErr := dir.Close(); err == nil {
		err = closeErr
	}
	slices.SortFunc(entries, func(a, b fs.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	return entries, err
}
