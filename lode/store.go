package lode

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"

	"github.com/pithecene/lode/internal/errs"

	"github.com/pithecene/lode/internal/storepath"
	"github.com/pithecene/lode/internal/validate"
)

// maxReadRangeLength is the largest ReadRange length a store accepts
// (storepath.MaxRangeLength): what a []byte can address on this platform.
const maxReadRangeLength = storepath.MaxRangeLength

// -----------------------------------------------------------------------------
// Filesystem Store
// -----------------------------------------------------------------------------

type fsConfig struct {
	sync bool
}

// FSOption configures a filesystem-backed store (FS / NewFS).
type FSOption interface {
	applyFS(*fsConfig) error
}

type fsOption func(*fsConfig) error

func (f fsOption) applyFS(cfg *fsConfig) error { return f(cfg) }

// WithSync fsyncs temporary object and pointer files (and their parent
// directory on publish) before Put or CompareAndSwap returns, providing
// power-loss durability in addition to crash-consistent atomicity.
func WithSync() FSOption {
	return fsOption(func(cfg *fsConfig) error {
		cfg.sync = true
		return nil
	})
}

func resolveFSConfig(opts []FSOption) (fsConfig, error) {
	var cfg fsConfig
	for _, opt := range opts {
		if opt == nil {
			return cfg, validate.Argument("fs option must not be nil")
		}
		if err := opt.applyFS(&cfg); err != nil {
			return cfg, err
		}
	}
	return cfg, nil
}

// fsStore implements RangeStore and PrefixLister using the local filesystem. Every name it
// passes to its directory is relative to that directory (fsStore.resolve).
type fsStore struct {
	dir  fsDir
	sync bool
}

var (
	_ RangeStore   = (*fsStore)(nil)
	_ PrefixLister = (*fsStore)(nil)
)

// FS returns a factory for a filesystem-backed RangeStore rooted at the
// given directory (NewFS). The directory must exist when a root opens; until
// then the factory performs no I/O.
func FS(root string, opts ...FSOption) Factory[RangeStore] {
	return func() (RangeStore, error) {
		return NewFS(root, opts...)
	}
}

// Use returns a factory for a store the caller already holds, so that
// several roots, or a root and code outside Lode, share one store value:
// lode.Open(lode.Use(store)). Sharing matters for a store that coordinates
// only within one value, such as SingleProcess.
func Use[S ObjectStore](store S) Factory[S] {
	return func() (S, error) {
		return store, nil
	}
}

// NewFS creates a filesystem-backed RangeStore rooted at the given directory.
// The directory must exist, on a filesystem that supports hard links: Put
// publishes each object with one, and fails where links are unsupported
// (CONTRACT_STORAGE §Put).
//
// Consistency: Immediate read-after-write on local filesystems. Pass WithSync
// when power-loss durability (fsync) is required in addition to atomic publish.
func NewFS(root string, opts ...FSOption) (RangeStore, error) {
	cfg, err := resolveFSConfig(opts)
	if err != nil {
		return nil, err
	}
	info, err := os.Stat(root)
	if err != nil {
		return nil, fmt.Errorf("fs: stat root: %w", err)
	}
	if !info.IsDir() {
		return nil, os.ErrNotExist
	}
	return &fsStore{dir: pathDir{root: root}, sync: cfg.sync}, nil
}

// NewFSRoot creates a filesystem-backed RangeStore in the directory that root holds open. It
// keeps NewFS's contract and resolves every key through root, relative to that directory: no key
// and no symbolic link in the directory resolves to a name outside it, even where the path above
// the directory is replaced after the store opens. As with os.Root, a mount point or a special
// file inside the directory stays the file system's. The caller keeps root open while it uses
// the store, and closes it afterwards.
//
// A nil or zero root, or a nil option, is ErrInvalidArgument. Outside the Unix platforms it returns
// an error that matches errors.ErrUnsupported, as CompareAndSwap does without file locks. On
// Windows an os.Root opens objects that a later CompareAndSwap could not replace while they are
// read, and on js, plan9 and wasip1 no root is guaranteed to keep its directory across a rename,
// as a WASI runtime may not.
func NewFSRoot(root *os.Root, opts ...FSOption) (RangeStore, error) {
	if root == nil || *root == (os.Root{}) {
		return nil, validate.Argument("fs root must not be nil or zero")
	}
	cfg, err := resolveFSConfig(opts)
	if err != nil {
		return nil, err
	}
	if !rootStoreSupported {
		return nil, fmt.Errorf("fs: root store on %s: %w", runtime.GOOS, errors.ErrUnsupported)
	}
	info, err := root.Stat(".")
	if err != nil {
		return nil, fmt.Errorf("fs: stat root: %w", err)
	}
	if !info.IsDir() {
		return nil, os.ErrNotExist
	}
	return &fsStore{dir: rootDir{root: root}, sync: cfg.sync}, nil
}

func (f *fsStore) Put(_ context.Context, path string, r io.Reader) error {
	name, err := f.safePathForFile(path)
	if err != nil {
		return err
	}

	if info, err := f.dir.stat(name); err == nil {
		if info.IsDir() {
			return fmt.Errorf("fs: put: %q is a directory", path)
		}
		return ErrPathExists
	}

	dir := filepath.Dir(name)
	existing, err := f.prepareDir(dir)
	if err != nil {
		return err
	}

	tmpName := tempName(dir, "")
	tmp, err := f.dir.create(tmpName, 0o644)
	if err != nil {
		return fmt.Errorf("fs: put: %w", err)
	}
	if err := writeTemp(tmp, r, f.sync); err != nil {
		return f.discardTemp(tmpName, err)
	}
	if err := f.dir.link(tmpName, name); err != nil {
		if os.IsExist(err) {
			return f.discardTemp(tmpName, ErrPathExists)
		}
		return f.discardTemp(tmpName, fmt.Errorf("fs: put: %w", err))
	}
	errs.IgnoreError(f.dir.remove(tmpName))
	return f.syncPublishedDir(existing, dir)
}

func (f *fsStore) prepareDir(dir string) (string, error) {
	cleanDir := filepath.Clean(dir)
	var existing string
	if f.sync {
		var err error
		existing, err = f.deepestExistingDir(cleanDir)
		if err != nil {
			return "", err
		}
	}
	if err := f.dir.mkdirAll(cleanDir); err != nil {
		return "", fmt.Errorf("fs: mkdir: %w", err)
	}
	return existing, nil
}

// deepestExistingDir is dir, or the nearest directory above it that exists, the store's own
// directory (".") at most.
func (f *fsStore) deepestExistingDir(dir string) (string, error) {
	for cur := dir; ; cur = filepath.Dir(cur) {
		_, err := f.dir.stat(cur)
		if err == nil {
			return cur, nil
		}
		if !os.IsNotExist(err) {
			return "", fmt.Errorf("fs: stat dir: %w", err)
		}
		if cur == "." {
			return cur, nil
		}
	}
}

func (f *fsStore) syncPublishedDir(existing, dir string) error {
	if !f.sync {
		return nil
	}
	for cur := filepath.Clean(dir); ; cur = filepath.Dir(cur) {
		if err := f.syncDir(cur); err != nil {
			return err
		}
		if cur == existing || cur == "." {
			return nil
		}
	}
}

// syncDir flushes the entries of the named directory to stable storage, where the platform can.
func (f *fsStore) syncDir(name string) error {
	if !dirSyncSupported {
		return nil
	}
	d, err := f.dir.openDir(name)
	if err != nil {
		return fmt.Errorf("fs: sync dir: %w", err)
	}
	syncErr := d.Sync()
	closeErr := d.Close()
	if syncErr != nil {
		return fmt.Errorf("fs: sync dir: %w", syncErr)
	}
	if closeErr != nil {
		return fmt.Errorf("fs: sync dir: %w", closeErr)
	}
	return nil
}

func writeTemp(tmp *os.File, r io.Reader, doSync bool) error {
	_, err := io.Copy(tmp, r)
	if err == nil && doSync {
		err = tmp.Sync()
	}
	if closeErr := tmp.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return fmt.Errorf("fs: put: %w", err)
	}
	return nil
}

func (f *fsStore) discardTemp(name string, cause error) error {
	if err := f.dir.remove(name); err != nil && !os.IsNotExist(err) {
		return errors.Join(cause, fmt.Errorf("fs: put: remove temporary file: %w", err))
	}
	return cause
}

const tempPrefix = storepath.ReservedPrefix

func isTemporary(name string) bool {
	return storepath.Reserved(filepath.ToSlash(name))
}

func (f *fsStore) openObject(path, op string) (*os.File, error) {
	name, err := f.safePathForFile(path)
	if err != nil {
		return nil, err
	}
	file, err := f.dir.openRead(name)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, ErrNotFound
		}
		if info, statErr := f.dir.stat(name); statErr == nil && info.IsDir() {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("fs: %s: %w", op, err)
	}
	info, err := file.Stat()
	if err != nil {
		errs.DiscardClose(file)
		return nil, fmt.Errorf("fs: %s: %w", op, err)
	}
	if info.IsDir() {
		errs.DiscardClose(file)
		return nil, ErrNotFound
	}
	return file, nil
}

func (f *fsStore) Get(_ context.Context, path string) (io.ReadCloser, error) {
	return f.openObject(path, "get")
}

func (f *fsStore) Exists(_ context.Context, path string) (bool, error) {
	name, err := f.safePathForFile(path)
	if err != nil {
		return false, err
	}
	info, err := f.dir.stat(name)
	if err == nil {
		return !info.IsDir(), nil
	}
	if os.IsNotExist(err) {
		return false, nil
	}
	return false, fmt.Errorf("fs: exists: %w", err)
}

func (f *fsStore) List(ctx context.Context, prefix string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	searchPath, err := f.safePathForPrefix(prefix)
	if err != nil {
		return nil, err
	}

	// Every key that List answers begins with prefix, the canonical form that safePathForPrefix
	// admitted, so a link at the walk's start that names no key under prefix answers nothing.
	walkRoot := searchPath
	if searchPath != "." && !strings.HasSuffix(prefix, "/") {
		walkRoot = filepath.Dir(searchPath)
	}

	info, err := f.dir.stat(walkRoot)
	if os.IsNotExist(err) || (err == nil && !info.IsDir()) {
		return nil, nil
	}

	var paths []string
	err = f.walk(ctx, walkRoot, func(name string) {
		rel := filepath.ToSlash(name)
		if isTemporary(rel) || !strings.HasPrefix(rel, prefix) {
			return
		}
		paths = append(paths, rel)
	})
	if err != nil {
		return nil, err
	}
	return paths, nil
}

// walk visits each file at or under name in lexical order, by its native name, without following
// a symbolic link, as filepath.WalkDir does: a link is a file. The store's own directory (".")
// is read through a link to it, which NewFS accepts. A name that does not exist, or that
// vanishes during the walk, holds no file.
func (f *fsStore) walk(ctx context.Context, name string, visit func(name string)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if name != "." {
		info, err := f.dir.lstat(name)
		if os.IsNotExist(err) {
			return nil
		}
		if err != nil {
			return fmt.Errorf("fs: list: %w", err)
		}
		if !info.IsDir() {
			visit(name)
			return nil
		}
	}
	return f.walkDir(ctx, name, visit)
}

// walkDir visits each file under the directory name. An entry's type is its own (fsDir.readDir),
// so it descends into directories alone and never restats an entry.
func (f *fsStore) walkDir(ctx context.Context, name string, visit func(name string)) error {
	entries, err := f.dir.readDir(name)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("fs: list: %w", err)
	}
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return err
		}
		child := filepath.Join(name, e.Name())
		if !e.IsDir() {
			visit(child)
			continue
		}
		if err := f.walkDir(ctx, child, visit); err != nil {
			return err
		}
	}
	return nil
}

// ListPrefixes returns immediate child prefixes (each ending in "/") beneath
// prefix that contain at least one stored object, sorted lexicographically.
func (f *fsStore) ListPrefixes(ctx context.Context, prefix string) ([]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	normalized, ok := storepath.Prefix(prefix)
	if !ok || isRooted(prefix) {
		return nil, ErrInvalidPath
	}

	parentDir, parentPrefix, partial := ".", "", ""
	var err error
	switch {
	case normalized == "":
	case strings.HasSuffix(normalized, "/"):
		dirRel := strings.TrimSuffix(normalized, "/")
		parentDir, err = f.resolve(dirRel, false)
		if err != nil {
			return nil, err
		}
		parentPrefix = normalized
	default:
		if slash := strings.LastIndexByte(normalized, '/'); slash >= 0 {
			dirRel := normalized[:slash]
			parentDir, err = f.resolve(dirRel, false)
			if err != nil {
				return nil, err
			}
			parentPrefix = dirRel + "/"
			partial = normalized[slash+1:]
		} else {
			partial = normalized
		}
	}

	info, statErr := f.dir.stat(parentDir)
	if os.IsNotExist(statErr) || (statErr == nil && !info.IsDir()) {
		return []string{}, nil
	}
	if statErr != nil {
		return nil, fmt.Errorf("fs: list prefixes: %w", statErr)
	}

	entries, err := f.dir.readDir(parentDir)
	if os.IsNotExist(err) {
		return []string{}, nil
	}
	if err != nil {
		return nil, fmt.Errorf("fs: list prefixes: %w", err)
	}

	prefixes := make([]string, 0, len(entries))
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name := e.Name()
		// ReservedPrefix applies only to final object-key segments, not intermediate directories.
		if !e.IsDir() || (partial != "" && !strings.HasPrefix(name, partial)) {
			continue
		}
		hasObj, err := f.hasAnyObject(ctx, filepath.Join(parentDir, name))
		if err != nil {
			return nil, err
		}
		if hasObj {
			prefixes = append(prefixes, parentPrefix+name+"/")
		}
	}
	return prefixes, nil
}

// hasAnyObject reports whether dir contains at least one published object,
// returning on the first non-temporary file encountered.
func (f *fsStore) hasAnyObject(ctx context.Context, dir string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	entries, err := f.dir.readDir(dir)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("fs: list prefixes: %w", err)
	}
	for _, e := range entries {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if e.IsDir() {
			ok, err := f.hasAnyObject(ctx, filepath.Join(dir, e.Name()))
			if err != nil || ok {
				return ok, err
			}
			continue
		}
		if !isTemporary(e.Name()) {
			return true, nil
		}
	}
	return false, nil
}

func (f *fsStore) Delete(_ context.Context, path string) error {
	name, err := f.safePathForFile(path)
	if err != nil {
		return err
	}
	if info, statErr := f.dir.stat(name); statErr == nil && info.IsDir() {
		return nil
	}
	err = f.dir.remove(name)
	if err != nil && os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("fs: delete: %w", err)
	}
	return nil
}

func (f *fsStore) ReadRange(_ context.Context, path string, offset, length int64) ([]byte, error) {
	if !storepath.RangeValid(offset, length) {
		return nil, ErrInvalidPath
	}

	file, err := f.openObject(path, "read range")
	if err != nil {
		return nil, err
	}
	defer errs.DiscardClose(file)

	info, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("fs: read range: %w", err)
	}
	available := info.Size() - offset
	if available <= 0 {
		return []byte{}, nil
	}
	length = min(length, available)

	data := make([]byte, int(length))
	n, err := file.ReadAt(data, offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("fs: read range: %w", err)
	}

	return data[:n], nil
}

func (f *fsStore) ReaderAt(_ context.Context, path string) (io.ReaderAt, error) {
	return f.openObject(path, "reader at")
}

func (f *fsStore) safePathForFile(path string) (string, error) {
	key, ok := storepath.Key(path)
	if !ok || isRooted(path) {
		return "", ErrInvalidPath
	}
	return f.resolve(key, false)
}

func (f *fsStore) safePathForPrefix(prefix string) (string, error) {
	rel, ok := storepath.Prefix(prefix)
	if !ok || isRooted(prefix) {
		return "", ErrInvalidPath
	}
	return f.resolve(rel, true)
}

func isRooted(p string) bool {
	return strings.HasPrefix(p, "/") || filepath.IsAbs(p) || filepath.VolumeName(p) != ""
}

// resolve is the name of rel in the store's directory: a clean name local to it, or "." for the
// directory itself where allowRoot admits it. A name that would leave the directory is invalid.
func (f *fsStore) resolve(rel string, allowRoot bool) (string, error) {
	name := filepath.Clean(filepath.FromSlash(rel))
	if name == "." {
		if !allowRoot {
			return "", ErrInvalidPath
		}
		return name, nil
	}
	if name == ".." || strings.HasPrefix(name, ".."+string(filepath.Separator)) || isRooted(name) {
		return "", ErrInvalidPath
	}
	return name, nil
}

// -----------------------------------------------------------------------------
// Memory Store
// -----------------------------------------------------------------------------

// memoryStore implements RangeStore and PrefixLister using an in-memory map.
type memoryStore struct {
	mu   sync.RWMutex
	data map[string][]byte
}

var (
	_ RangeStore   = (*memoryStore)(nil)
	_ PrefixLister = (*memoryStore)(nil)
)

// Memory returns a factory for a new in-memory RangeStore (NewMemory). Each
// root opened with it gets its own store; use Use(NewMemory()) to share one.
func Memory() Factory[RangeStore] {
	return func() (RangeStore, error) {
		return NewMemory(), nil
	}
}

// NewMemory creates an in-memory RangeStore.
//
// Consistency: Immediate.
// Memory is safe for concurrent use.
func NewMemory() RangeStore {
	return &memoryStore{
		data: make(map[string][]byte),
	}
}

func (m *memoryStore) Put(_ context.Context, path string, r io.Reader) error {
	normalized, valid := storepath.Key(path)
	if !valid {
		return ErrInvalidPath
	}

	data, err := io.ReadAll(r)
	if err != nil {
		return fmt.Errorf("memory: put: %w", err)
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if _, exists := m.data[normalized]; exists {
		return ErrPathExists
	}

	m.data[normalized] = data
	return nil
}

func (m *memoryStore) bytesCopy(path string) ([]byte, error) {
	normalized, valid := storepath.Key(path)
	if !valid {
		return nil, ErrInvalidPath
	}
	m.mu.RLock()
	data, exists := m.data[normalized]
	m.mu.RUnlock()
	if !exists {
		return nil, ErrNotFound
	}
	return bytes.Clone(data), nil
}

func (m *memoryStore) Get(_ context.Context, path string) (io.ReadCloser, error) {
	b, err := m.bytesCopy(path)
	if err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

func (m *memoryStore) Exists(_ context.Context, path string) (bool, error) {
	normalized, valid := storepath.Key(path)
	if !valid {
		return false, ErrInvalidPath
	}

	m.mu.RLock()
	_, exists := m.data[normalized]
	m.mu.RUnlock()

	return exists, nil
}

func (m *memoryStore) List(_ context.Context, prefix string) ([]string, error) {
	normalized, valid := storepath.Prefix(prefix)
	if !valid {
		return nil, ErrInvalidPath
	}

	m.mu.RLock()
	defer m.mu.RUnlock()

	var paths []string
	for path := range m.data {
		if strings.HasPrefix(path, normalized) {
			paths = append(paths, path)
		}
	}

	return paths, nil
}

// ListPrefixes returns immediate child prefixes (each ending in "/") beneath
// prefix, sorted lexicographically.
func (m *memoryStore) ListPrefixes(_ context.Context, prefix string) ([]string, error) {
	normalized, valid := storepath.Prefix(prefix)
	if !valid {
		return nil, ErrInvalidPath
	}

	m.mu.RLock()
	seen := make(map[string]struct{})
	for path := range m.data {
		if !strings.HasPrefix(path, normalized) {
			continue
		}
		rest := path[len(normalized):]
		idx := strings.IndexByte(rest, '/')
		if idx < 0 {
			continue
		}
		seen[normalized+rest[:idx+1]] = struct{}{}
	}
	m.mu.RUnlock()

	prefixes := make([]string, 0, len(seen))
	for p := range seen {
		prefixes = append(prefixes, p)
	}
	slices.Sort(prefixes)
	return prefixes, nil
}

func (m *memoryStore) Delete(_ context.Context, path string) error {
	normalized, valid := storepath.Key(path)
	if !valid {
		return ErrInvalidPath
	}

	m.mu.Lock()
	delete(m.data, normalized)
	m.mu.Unlock()

	return nil
}

func (m *memoryStore) CompareAndSwap(ctx context.Context, path, expected, replacement string) error {
	normalized, valid := storepath.Key(path)
	if !valid {
		return ErrInvalidPath
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if err := ctx.Err(); err != nil {
		return err
	}

	data, exists := m.data[normalized]
	switch {
	case !exists && expected == "":
		m.data[normalized] = []byte(replacement)
		return nil
	case !exists:
		return ErrSnapshotConflict
	case string(data) == expected:
		m.data[normalized] = []byte(replacement)
		return nil
	default:
		return ErrSnapshotConflict
	}
}

func (m *memoryStore) ReadRange(_ context.Context, path string, offset, length int64) ([]byte, error) {
	if !storepath.RangeValid(offset, length) {
		return nil, ErrInvalidPath
	}

	normalized, valid := storepath.Key(path)
	if !valid {
		return nil, ErrInvalidPath
	}

	m.mu.RLock()
	data, exists := m.data[normalized]
	m.mu.RUnlock()

	if !exists {
		return nil, ErrNotFound
	}

	if offset >= int64(len(data)) {
		return []byte{}, nil
	}

	end := offset + length
	if end > int64(len(data)) {
		end = int64(len(data))
	}

	result := make([]byte, int(end-offset))
	copy(result, data[offset:end])
	return result, nil
}

func (m *memoryStore) ReaderAt(_ context.Context, path string) (io.ReaderAt, error) {
	b, err := m.bytesCopy(path)
	if err != nil {
		return nil, err
	}
	return bytes.NewReader(b), nil
}
