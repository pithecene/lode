package lode

import (
	"crypto/rand"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// fsDir is the directory in which a file store resolves its keys. Every name it takes is
// relative to that directory and local to it ("." names the directory itself), so the store
// holds one implementation of the storage contract over either directory: a path (NewFS) or a
// held os.Root (NewFSRoot), through which no name can leave the directory, whatever happens
// to the path above it.
type fsDir interface {
	stat(name string) (fs.FileInfo, error)
	mkdirAll(name string) error
	// create opens a new file for writing, and fails where the name exists.
	create(name string) (*os.File, error)
	// open opens a file for reading and writing, creating it where it is absent.
	open(name string) (*os.File, error)
	// openRead opens a stored object for reading. Outside Windows an open file never prevents
	// another process from replacing or deleting the object.
	openRead(name string) (*os.File, error)
	readFile(name string) ([]byte, error)
	link(oldname, newname string) error
	// replace atomically renames from to to, replacing an existing to.
	replace(from, to string) error
	remove(name string) error
	readDir(name string) ([]fs.DirEntry, error)
	// files is the directory as an fs.FS, which fs.WalkDir reads.
	files() fs.FS
	// syncDir flushes the directory entries of the named directory to stable storage.
	syncDir(name string) error
}

// tempName is a fresh name in dir for a temporary file, which List and ListPrefixes never
// report (storepath.ReservedPrefix).
func tempName(dir, kind string) string {
	return filepath.Join(dir, tempPrefix+kind+rand.Text())
}

// pathDir resolves each name under a directory's path, as NewFS has always done.
type pathDir struct{ root string }

func (d pathDir) path(name string) string { return filepath.Join(d.root, name) }

func (d pathDir) stat(name string) (fs.FileInfo, error) {
	return os.Stat(d.path(name)) //nolint:gosec // name is local to the store's root (fsStore.resolve)
}

func (d pathDir) mkdirAll(name string) error { return os.MkdirAll(d.path(name), 0o755) }

func (d pathDir) create(name string) (*os.File, error) {
	return os.OpenFile(d.path(name), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644) //nolint:gosec // name is local to the store's root
}

func (d pathDir) open(name string) (*os.File, error) {
	return os.OpenFile(d.path(name), os.O_CREATE|os.O_RDWR, 0o644) //nolint:gosec // name is local to the store's root
}

func (d pathDir) openRead(name string) (*os.File, error) { return openRead(d.path(name)) }

func (d pathDir) readFile(name string) ([]byte, error) {
	return os.ReadFile(d.path(name)) //nolint:gosec // name is local to the store's root
}

func (d pathDir) link(oldname, newname string) error {
	return os.Link(d.path(oldname), d.path(newname))
}

func (d pathDir) replace(from, to string) error { return replaceFile(d.path(from), d.path(to)) }

func (d pathDir) remove(name string) error { return os.Remove(d.path(name)) }

func (d pathDir) readDir(name string) ([]fs.DirEntry, error) { return os.ReadDir(d.path(name)) }

func (d pathDir) files() fs.FS { return os.DirFS(d.root) }

func (d pathDir) syncDir(name string) error { return syncDir(d.path(name)) }

// rootDir resolves each name through a held os.Root, so a name never leaves the directory that
// the root opened, even where the path above it is replaced after the store opens.
type rootDir struct{ root *os.Root }

func (d rootDir) stat(name string) (fs.FileInfo, error) { return d.root.Stat(name) }

func (d rootDir) mkdirAll(name string) error { return d.root.MkdirAll(name, 0o755) }

func (d rootDir) create(name string) (*os.File, error) {
	return d.root.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
}

func (d rootDir) open(name string) (*os.File, error) {
	return d.root.OpenFile(name, os.O_CREATE|os.O_RDWR, 0o644)
}

func (d rootDir) openRead(name string) (*os.File, error) { return d.root.Open(name) }

func (d rootDir) readFile(name string) ([]byte, error) { return d.root.ReadFile(name) }

func (d rootDir) link(oldname, newname string) error { return d.root.Link(oldname, newname) }

func (d rootDir) replace(from, to string) error { return d.root.Rename(from, to) }

func (d rootDir) remove(name string) error { return d.root.Remove(name) }

func (d rootDir) readDir(name string) ([]fs.DirEntry, error) {
	f, err := d.root.Open(name)
	if err != nil {
		return nil, err
	}
	entries, err := f.ReadDir(-1)
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	// os.ReadDir answers its entries sorted by name, and so does this.
	slices.SortFunc(entries, func(a, b fs.DirEntry) int { return strings.Compare(a.Name(), b.Name()) })
	return entries, err
}

func (d rootDir) files() fs.FS { return d.root.FS() }

func (d rootDir) syncDir(name string) error {
	dir, err := d.root.Open(name)
	if err != nil {
		return fmt.Errorf("fs: sync dir: %w", err)
	}
	syncErr := dir.Sync()
	closeErr := dir.Close()
	if syncErr != nil {
		return fmt.Errorf("fs: sync dir: %w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("fs: sync dir: %w", closeErr)
	}
	return nil
}
