package history

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pithecene/lode/internal/retry"
)

// Unit tests for the history core in isolation: a map-backed store and a
// minimal kind, so every branch is reached without a container on top.
// Lode's Dataset and Volume tests exercise the same code end to end.
//
// Known equivalent mutant, left alive: smallestFirst's `<` → `<=` (two
// manifest copies of one snapshot are never the same path, so equality never
// occurs).

var (
	errNotFound   = errors.New("not found")
	errNoSnaps    = errors.New("no snapshots")
	errConflict   = errors.New("conflict")
	errBoom       = errors.New("boom")
	errHead       = errors.New("head uncommitted")
	errPathExists = errors.New("path exists")
)

var testErrors = Errors{NotFound: errNotFound, NoSnapshots: errNoSnaps, SnapshotConflict: errConflict, HeadUncommitted: errHead, PathExists: errPathExists}

// --- store ---

// memStore is a map-backed Store. fail injects an error per operation and
// path; reverse lists keys in descending order so first-seen is not
// smallest; ops records every call in order.
type memStore struct {
	objects map[string][]byte
	fail    func(op, path string) error
	reverse bool
	ops     []string
}

func newMemStore() *memStore { return &memStore{objects: map[string][]byte{}} }

func (s *memStore) injected(op, path string) error {
	s.ops = append(s.ops, op+" "+path)
	if s.fail == nil {
		return nil
	}
	return s.fail(op, path)
}

func (s *memStore) Put(_ context.Context, path string, r io.Reader) error {
	if err := s.injected("put", path); err != nil {
		return err
	}
	b, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	s.objects[path] = b
	return nil
}

func (s *memStore) Get(_ context.Context, path string) (io.ReadCloser, error) {
	if err := s.injected("get", path); err != nil {
		return nil, err
	}
	b, ok := s.objects[path]
	if !ok {
		return nil, errNotFound
	}
	return io.NopCloser(bytes.NewReader(b)), nil
}

func (s *memStore) Exists(_ context.Context, path string) (bool, error) {
	if err := s.injected("exists", path); err != nil {
		return false, err
	}
	_, ok := s.objects[path]
	return ok, nil
}

func (s *memStore) List(_ context.Context, prefix string) ([]string, error) {
	if err := s.injected("list", prefix); err != nil {
		return nil, err
	}
	var out []string
	for k := range s.objects {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	if s.reverse {
		slices.Reverse(out)
	}
	return out, nil
}

func (s *memStore) Delete(_ context.Context, path string) error {
	if err := s.injected("delete", path); err != nil {
		return err
	}
	delete(s.objects, path)
	return nil
}

// CompareAndSwap follows the ConditionalWriter table: expected "" means the
// object must be absent.
func (s *memStore) CompareAndSwap(_ context.Context, path, expected, replacement string) error {
	if err := s.injected("cas", path+" "+expected); err != nil {
		return err
	}
	cur, ok := s.objects[path]
	if (expected == "" && ok) || (expected != "" && string(cur) != expected) {
		return errConflict
	}
	s.objects[path] = []byte(replacement)
	return nil
}

// --- kind ---

type id string

type manifest struct {
	Tag    string `json:"tag"`
	Parent id     `json:"parent,omitempty"`
}

// testKind lays snapshots out as c/snapshots/<id>/[copy/]manifest.json with
// the pointer at c/latest.
type testKind struct{}

const (
	prefix  = "c/snapshots/"
	pointer = "c/latest"
)

func (testKind) AlternateAncestorPath(id) string { return "" }

func (testKind) ParentID(m *manifest) id { return m.Parent }

func (testKind) SnapshotsPrefix() string { return prefix }
func (testKind) ManifestPath(i id) string {
	return prefix + string(i) + "/manifest.json"
}

func (testKind) ParseManifest(p string) (id, bool) {
	rest, ok := strings.CutPrefix(p, prefix)
	if !ok || !strings.HasSuffix(p, "/manifest.json") {
		return "", false
	}
	seg, _, _ := strings.Cut(rest, "/")
	return id(seg), true
}

// NotExpired is always true: the core has no retention of its own.
func (testKind) NotExpired(context.Context, id) (bool, error) { return true, nil }

func (testKind) Decode(_ id, r io.Reader) (*manifest, error) {
	var m manifest
	if err := json.NewDecoder(r).Decode(&m); err != nil {
		return nil, errBoom
	}
	return &m, nil
}

func newTestHistory(s Store) History[id, manifest] {
	return New(s, testKind{}, pointer, "test manifest", testErrors)
}

// put stores a manifest with the given tag at the canonical path.
func put(t *testing.T, s *memStore, i id, tag string) {
	t.Helper()
	putAt(t, s, testKind{}.ManifestPath(i), tag)
}

func putAt(t *testing.T, s *memStore, path, tag string) {
	t.Helper()
	b, err := json.Marshal(manifest{Tag: tag})
	if err != nil {
		t.Fatal(err)
	}
	s.objects[path] = b
}

func failOn(op, pathPart string, err error) func(string, string) error {
	return func(o, p string) error {
		if o == op && strings.Contains(p, pathPart) {
			return err
		}
		return nil
	}
}

func wantMessage(t *testing.T, err error, want string) {
	t.Helper()
	if err == nil || err.Error() != want {
		t.Fatalf("got %v, want %q", err, want)
	}
}

// --- reading ---

func TestSnapshot(t *testing.T) {
	t.Parallel()
	t.Run("loads the canonical manifest", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "1", "one")
		h := newTestHistory(s)
		got, err := h.Snapshot(t.Context(), "1")
		if err != nil {
			t.Fatal(err)
		}
		if got.ID != "1" || got.Manifest.Tag != "one" {
			t.Fatalf("got %+v", got)
		}
	})
	t.Run("store error surfaces unwrapped", func(t *testing.T) {
		h := newTestHistory(newMemStore())
		if _, err := h.Snapshot(t.Context(), "1"); !errors.Is(err, errNotFound) {
			t.Fatalf("got %v, want not found", err)
		}
	})
	t.Run("decode error surfaces", func(t *testing.T) {
		s := newMemStore()
		s.objects[testKind{}.ManifestPath("1")] = []byte("{")
		h := newTestHistory(s)
		if _, err := h.Snapshot(t.Context(), "1"); !errors.Is(err, errBoom) {
			t.Fatalf("got %v, want decode error", err)
		}
	})
}

func TestSnapshots(t *testing.T) {
	t.Parallel()
	t.Run("ordered by ID, one per snapshot, non-manifests ignored", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "3", "three")
		put(t, s, "1", "one")
		put(t, s, "2", "two")
		putAt(t, s, prefix+"2/copy/manifest.json", "two")
		s.objects[prefix+"2/data/file"] = []byte("x")
		s.objects["c/elsewhere/manifest.json"] = []byte("{}")
		h := newTestHistory(s)
		got, err := h.Snapshots(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		var ids []id
		for _, g := range got {
			ids = append(ids, g.ID)
		}
		if !slices.Equal(ids, []id{"1", "2", "3"}) {
			t.Fatalf("got %v, want [1 2 3]", ids)
		}
	})

	// With several copies of one snapshot, the smallest path is loaded no
	// matter the listing order.
	for _, reverse := range []bool{false, true} {
		t.Run("smallest copy wins, reverse="+strconv.FormatBool(reverse), func(t *testing.T) {
			s := newMemStore()
			s.reverse = reverse
			putAt(t, s, prefix+"1/a/manifest.json", "a")
			putAt(t, s, prefix+"1/b/manifest.json", "b")
			putAt(t, s, prefix+"1/manifest.json", "canonical")
			h := newTestHistory(s)
			got, err := h.Snapshots(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != 1 || got[0].Manifest.Tag != "a" {
				t.Fatalf("got %+v, want the copy at the smallest path", got)
			}
		})
	}

	t.Run("list error is wrapped", func(t *testing.T) {
		s := newMemStore()
		s.fail = failOn("list", "", errBoom)
		h := newTestHistory(s)
		_, err := h.Snapshots(t.Context())
		wantMessage(t, err, "failed to list snapshots: boom")
	})

	t.Run("load error names the snapshot", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "1", "one")
		s.fail = failOn("get", "", errBoom)
		h := newTestHistory(s)
		_, err := h.Snapshots(t.Context())
		wantMessage(t, err, "failed to load snapshot 1: boom")
	})
}

func TestFind(t *testing.T) {
	t.Parallel()
	s := newMemStore()
	putAt(t, s, prefix+"7/copy/manifest.json", "seven")
	h := newTestHistory(s)

	got, err := h.Find(t.Context(), "7")
	if err != nil || got.Manifest.Tag != "seven" {
		t.Fatalf("Find(7): %+v, %v", got, err)
	}
	if _, err := h.Find(t.Context(), "8"); !errors.Is(err, errNotFound) {
		t.Fatalf("Find(8): got %v, want not found", err)
	}
	s.fail = failOn("list", "", errBoom)
	if _, err := h.Find(t.Context(), "7"); !errors.Is(err, errBoom) {
		t.Fatalf("Find with list error: got %v", err)
	}
}

// --- the head ---

func TestReadPointer(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name    string
		content string
		want    id
		wantErr error
	}{
		{"plain", "5", "5", nil},
		{"whitespace trimmed", " 5\n", "5", nil},
		{"empty is absent", "  \n", "", errNotFound},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := newMemStore()
			s.objects[pointer] = []byte(c.content)
			h := newTestHistory(s)
			got, err := h.ReadPointer(t.Context())
			if got != c.want || !errors.Is(err, c.wantErr) {
				t.Fatalf("got %q, %v; want %q, %v", got, err, c.want, c.wantErr)
			}
		})
	}
	t.Run("read error is wrapped", func(t *testing.T) {
		h := newTestHistory(errReaderStore{newMemStore()})
		_, err := h.ReadPointer(t.Context())
		wantMessage(t, err, "lode: failed to read latest pointer: boom")
	})
}

// The removal marker reads as errs.Removed only for a container that passes
// that sentinel. A container that is never removed, which passes none, reads
// the marker as it reads any other pointer content.
func TestReadPointer_RemovalMarker(t *testing.T) {
	t.Parallel()
	errRemoved := errors.New("removed")
	removable := testErrors
	removable.Removed = errRemoved

	s := newMemStore()
	s.objects[pointer] = []byte(RemovedPointer)
	h := New(s, testKind{}, pointer, "test manifest", removable)
	if _, err := h.ReadPointer(t.Context()); !errors.Is(err, errRemoved) {
		t.Fatalf("removable: got %v, want errs.Removed", err)
	}
	if _, err := h.Latest(t.Context()); !errors.Is(err, errRemoved) {
		t.Fatalf("Latest: got %v, want errs.Removed", err)
	}
	if _, _, err := h.Resolve(t.Context()); !errors.Is(err, errRemoved) {
		t.Fatalf("Resolve: got %v, want errs.Removed", err)
	}

	plain := newTestHistory(s)
	if got, err := plain.ReadPointer(t.Context()); err != nil || got != RemovedPointer {
		t.Fatalf("not removable: got %q, %v; want the marker as content", got, err)
	}
}

// Remove swaps whatever the pointer holds for the marker and returns what
// it replaced, creates the pointer when absent, and leaves an existing
// marker as it is.
func TestRemove(t *testing.T) {
	t.Parallel()
	for _, content := range []string{"5", "", "not an id"} {
		s := newMemStore()
		if content != "" {
			s.objects[pointer] = []byte(content)
		}
		previous, err := Remove(t.Context(), s, pointer, testErrors, new(retry.Default()))
		if err != nil || previous != content {
			t.Fatalf("Remove over %q = %q, %v", content, previous, err)
		}
		if got := string(s.objects[pointer]); got != RemovedPointer {
			t.Fatalf("Remove over %q left %q", content, got)
		}
		previous, err = Remove(t.Context(), s, pointer, testErrors, new(retry.Default()))
		if err != nil || previous != RemovedPointer {
			t.Fatalf("second Remove over %q = %q, %v", content, previous, err)
		}
	}
	s := newMemStore()
	s.fail = failOn("get", "", errBoom)
	if _, err := Remove(t.Context(), s, pointer, testErrors, new(retry.Default())); !errors.Is(err, errBoom) {
		t.Fatalf("a failed pointer read: got %v, want it returned", err)
	}
}

// A commit that conflicts reads the pointer once more. The removal is
// returned when it finds the marker, and a read that fails otherwise is
// returned too, never hidden behind the conflict.
func TestCommitLoop_ReadsTheRemovalAfterAConflict(t *testing.T) {
	t.Parallel()
	errRemoved := errors.New("removed")
	removable := testErrors
	removable.Removed = errRemoved
	conflict := func() error { return errConflict }

	s := newMemStore()
	s.objects[pointer] = []byte(RemovedPointer)
	h := New(s, testKind{}, pointer, "test manifest", removable)
	if err := h.CommitLoop(t.Context(), new(retry.Default()), conflict); !errors.Is(err, errRemoved) {
		t.Fatalf("a conflict over the marker: got %v, want errs.Removed", err)
	}

	s = newMemStore()
	s.objects[pointer] = []byte("5")
	s.fail = failOn("get", pointer, errBoom)
	h = New(s, testKind{}, pointer, "test manifest", removable)
	if err := h.CommitLoop(t.Context(), new(retry.Default()), conflict); !errors.Is(err, errBoom) {
		t.Fatalf("a conflict with a failing pointer read: got %v, want the read's error", err)
	}

	// A history that cannot be removed reads nothing after a conflict.
	h = New(s, testKind{}, pointer, "test manifest", testErrors)
	if err := h.CommitLoop(t.Context(), new(retry.Default()), conflict); !errors.Is(err, errConflict) {
		t.Fatalf("not removable: got %v, want the conflict", err)
	}
}

// errReaderStore returns a reader that fails, for ReadPointer's read error.
type errReaderStore struct{ *memStore }

func (errReaderStore) Get(context.Context, string) (io.ReadCloser, error) {
	return io.NopCloser(iotestErrReader{}), nil
}

type iotestErrReader struct{}

func (iotestErrReader) Read([]byte) (int, error) { return 0, errBoom }

func TestWritePointer(t *testing.T) {
	t.Parallel()
	t.Run("CAS store swaps against expected", func(t *testing.T) {
		s := newMemStore()
		s.objects[pointer] = []byte("1")
		h := newTestHistory(s)
		if err := h.writePointer(t.Context(), "1", "2"); err != nil {
			t.Fatal(err)
		}
		if string(s.objects[pointer]) != "2" {
			t.Fatalf("pointer = %q, want 2", s.objects[pointer])
		}
		if err := h.writePointer(t.Context(), "1", "3"); !errors.Is(err, errConflict) {
			t.Fatalf("stale expected: got %v, want conflict", err)
		}
	})
}

// assertNoScan fails if the history listed its snapshots.
func assertNoScan(t *testing.T, s *memStore) {
	t.Helper()
	if slices.ContainsFunc(s.ops, func(op string) bool { return strings.HasPrefix(op, "list ") }) {
		t.Fatalf("scanned after a failed read: ops = %v", s.ops)
	}
}

// assertForgotten fails if the history still remembers a head, which a
// later Resolve would adopt without consulting storage.
func assertForgotten(t *testing.T, h History[id, manifest]) {
	t.Helper()
	if h.head != "" || h.pointer != "" {
		t.Fatalf("memory = %q/%q, want it discarded", h.head, h.pointer)
	}
}

func TestLatest(t *testing.T) {
	t.Parallel()
	t.Run("pointer wins over a larger ID", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "1", "one")
		put(t, s, "2", "two")
		s.objects[pointer] = []byte("1")
		h := newTestHistory(s)
		got, err := h.Latest(t.Context())
		if err != nil || got.ID != "1" {
			t.Fatalf("got %+v, %v; want snapshot 1", got, err)
		}
		if h.head != "1" || h.pointer != "1" {
			t.Fatalf("memory = %q/%q, want 1/1", h.head, h.pointer)
		}
	})
	t.Run("no pointer scans for the largest ID and heals", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "1", "one")
		put(t, s, "3", "three")
		put(t, s, "2", "two")
		h := newTestHistory(s)
		got, err := h.Latest(t.Context())
		if err != nil || got.ID != "3" {
			t.Fatalf("got %+v, %v; want snapshot 3", got, err)
		}
		if string(s.objects[pointer]) != "3" || h.head != "3" || h.pointer != "3" {
			t.Fatalf("pointer = %q, memory = %q/%q", s.objects[pointer], h.head, h.pointer)
		}
	})
	// A pointer naming a snapshot with no manifest may be a commit in
	// flight; rewriting it would roll the head back over that commit.
	t.Run("stale pointer is left for the next commit", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "1", "one")
		s.objects[pointer] = []byte("9")
		h := newTestHistory(s)
		h.remember("1", "1")
		got, err := h.Latest(t.Context())
		if err != nil || got.ID != "1" {
			t.Fatalf("got %+v, %v", got, err)
		}
		if slices.Contains(s.ops, "cas "+pointer+" 9") || string(s.objects[pointer]) != "9" {
			t.Fatalf("ops = %v, pointer = %q", s.ops, s.objects[pointer])
		}
		if h.head != "" || h.pointer != "" {
			t.Fatalf("memory = %q/%q, want it dropped", h.head, h.pointer)
		}
	})
	// A failed read is not evidence that the pointer or the manifest is
	// absent; a scan would return an older snapshot as the head (lode#208).
	t.Run("failed pointer read is returned, not scanned", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "1", "one")
		s.objects[pointer] = []byte("1")
		s.fail = failOn("get", pointer, errBoom)
		h := newTestHistory(s)
		h.remember("1", "1")
		_, err := h.Latest(t.Context())
		wantMessage(t, err, "failed to read latest pointer: boom")
		assertNoScan(t, s)
		assertForgotten(t, h)
	})
	t.Run("failed head load is returned, not scanned", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "1", "one")
		put(t, s, "2", "two")
		s.objects[pointer] = []byte("1")
		s.fail = failOn("get", testKind{}.ManifestPath("1"), errBoom)
		h := newTestHistory(s)
		h.remember("2", "2")
		_, err := h.Latest(t.Context())
		wantMessage(t, err, "failed to load latest snapshot: boom")
		assertNoScan(t, s)
		assertForgotten(t, h)
	})
	t.Run("failed creation still returns the scan result", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "1", "one")
		s.fail = failOn("cas", "", errBoom)
		h := newTestHistory(s)
		got, err := h.Latest(t.Context())
		if err != nil || got.ID != "1" {
			t.Fatalf("got %+v, %v", got, err)
		}
		if h.head != "" || h.pointer != "" {
			t.Fatalf("memory = %q/%q, want none for a pointer not written", h.head, h.pointer)
		}
	})
	t.Run("empty history", func(t *testing.T) {
		h := newTestHistory(newMemStore())
		if _, err := h.Latest(t.Context()); !errors.Is(err, errNoSnaps) {
			t.Fatalf("got %v, want no snapshots", err)
		}
	})
	t.Run("scan load error is wrapped", func(t *testing.T) {
		s := newMemStore()
		s.objects[testKind{}.ManifestPath("1")] = []byte("{")
		h := newTestHistory(s)
		_, err := h.Latest(t.Context())
		wantMessage(t, err, "failed to load latest snapshot: boom")
	})
	t.Run("scan list error surfaces", func(t *testing.T) {
		s := newMemStore()
		s.fail = failOn("list", "", errBoom)
		h := newTestHistory(s)
		if _, err := h.Latest(t.Context()); !errors.Is(err, errBoom) {
			t.Fatalf("got %v", err)
		}
	})
}

func TestResolve(t *testing.T) {
	t.Parallel()
	t.Run("memory needs no storage", func(t *testing.T) {
		s := newMemStore()
		s.fail = func(string, string) error { return errBoom }
		h := newTestHistory(s)
		h.remember("4", "3")
		parent, expected, err := h.Resolve(t.Context())
		if parent != "4" || expected != "3" || err != nil || len(s.ops) != 0 {
			t.Fatalf("got %q/%q/%v, ops %v", parent, expected, err, s.ops)
		}
	})
	t.Run("pointer with a manifest", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "1", "one")
		put(t, s, "2", "two")
		s.objects[pointer] = []byte("1")
		h := newTestHistory(s)
		assertResolution(t, h, "1", "1")
	})
	// A pointer that names a snapshot without a manifest may belong to a
	// pending commit; adopting any other parent would fork the history.
	t.Run("stale pointer is the parent", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "1", "one")
		s.objects[pointer] = []byte("9")
		h := newTestHistory(s)
		assertResolution(t, h, "9", "9")
	})
	t.Run("pointer costs one Get and no manifest check", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "1", "one")
		s.objects[pointer] = []byte("1")
		h := newTestHistory(s)
		s.ops = nil
		if _, _, err := h.Resolve(t.Context()); err != nil {
			t.Fatal(err)
		}
		if len(s.ops) != 1 {
			t.Fatalf("ops = %v, want only the pointer Get", s.ops)
		}
	})
	t.Run("pointer holding no snapshot ID: parent from scan, expected is the pointer", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "1", "one")
		s.objects[pointer] = []byte("not-an-id")
		h := newTestHistory(s)
		assertResolution(t, h, "1", "not-an-id")
	})
	t.Run("failed pointer read is returned, not scanned", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "1", "one")
		put(t, s, "2", "two")
		s.objects[pointer] = []byte("1")
		s.fail = failOn("get", pointer, errBoom)
		h := newTestHistory(s)
		parent, expected, err := h.Resolve(t.Context())
		if parent != "" || expected != "" || !errors.Is(err, errBoom) {
			t.Fatalf("got %q/%q/%v", parent, expected, err)
		}
		assertNoScan(t, s)
	})
	t.Run("empty history parents on nothing", func(t *testing.T) {
		h := newTestHistory(newMemStore())
		assertResolution(t, h, "", "")
	})
	t.Run("scan error is wrapped", func(t *testing.T) {
		s := newMemStore()
		s.fail = failOn("list", "", errBoom)
		h := newTestHistory(s)
		_, _, err := h.Resolve(t.Context())
		wantMessage(t, err, "failed to get latest snapshot: failed to list snapshots: boom")
	})
}

func TestResolveParent(t *testing.T) {
	t.Parallel()
	t.Run("pointer path loads the parent once", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "1", "one")
		s.objects[pointer] = []byte("1")
		h := newTestHistory(s)
		parent, expected, err := h.ResolveParent(t.Context())
		if err != nil || parent.ID != "1" || parent.Manifest.Tag != "one" || expected != "1" {
			t.Fatalf("got %+v/%q/%v", parent, expected, err)
		}
	})
	for _, tc := range []struct {
		name               string
		stored, remembered id
		tag, expected      string
	}{
		{"memory path loads the remembered head", "2", "2", "two", "2"},
		{"remembered head gone: forget and use storage", "1", "9", "one", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMemStore()
			put(t, s, tc.stored, tc.tag)
			h := newTestHistory(s)
			h.remember(tc.remembered, string(tc.remembered))
			parent, expected, err := h.ResolveParent(t.Context())
			if err != nil || parent.ID != tc.stored || expected != tc.expected {
				t.Fatalf("got %+v/%q/%v", parent, expected, err)
			}
		})
	}
	t.Run("remembered head unreadable", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "2", "two")
		s.fail = failOn("get", "2/", errBoom)
		h := newTestHistory(s)
		h.remember("2", "2")
		_, _, err := h.ResolveParent(t.Context())
		wantMessage(t, err, "failed to load parent snapshot: boom")
	})
	t.Run("pointer's manifest unreadable", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "1", "one")
		s.objects[pointer] = []byte("1")
		s.fail = failOn("get", "1/", errBoom)
		h := newTestHistory(s)
		_, _, err := h.ResolveParent(t.Context())
		wantMessage(t, err, "failed to load snapshot: boom")
	})
	// The blocks of a pending commit cannot be merged until its manifest is
	// persisted, so the commit conflicts and retries.
	t.Run("pointer's manifest missing is a conflict", func(t *testing.T) {
		s := newMemStore()
		put(t, s, "1", "one")
		s.objects[pointer] = []byte("9")
		h := newTestHistory(s)
		parent, expected, err := h.ResolveParent(t.Context())
		if !errors.Is(err, errConflict) || parent != nil || expected != "" {
			t.Fatalf("got %+v/%q/%v, want a conflict", parent, expected, err)
		}
	})
	t.Run("first commit has no parent", func(t *testing.T) {
		h := newTestHistory(newMemStore())
		parent, expected, err := h.ResolveParent(t.Context())
		if parent != nil || expected != "" || err != nil {
			t.Fatalf("got %+v/%q/%v", parent, expected, err)
		}
	})
}

func TestForget(t *testing.T) {
	t.Parallel()
	h := newTestHistory(newMemStore())
	h.remember("1", "1")
	h.Forget()
	if h.head != "" || h.pointer != "" {
		t.Fatalf("memory = %q/%q, want empty", h.head, h.pointer)
	}
}

// --- committing ---

func TestAdvance(t *testing.T) {
	t.Parallel()
	paths := []string{prefix + "5/manifest.json", prefix + "5/copy/manifest.json"}

	t.Run("pointer first, then every manifest, then remember", func(t *testing.T) {
		s := newMemStore()
		h := newTestHistory(s)
		if err := h.Advance(t.Context(), "", "5", &manifest{Tag: "five"}, paths); err != nil {
			t.Fatal(err)
		}
		want := []string{"cas " + pointer + " ", "put " + paths[0], "put " + paths[1]}
		if !slices.Equal(s.ops, want) {
			t.Fatalf("ops = %v, want %v", s.ops, want)
		}
		if h.head != "5" || h.pointer != "5" {
			t.Fatalf("memory = %q/%q", h.head, h.pointer)
		}
		got, err := h.Snapshot(t.Context(), "5")
		if err != nil || got.Manifest.Tag != "five" {
			t.Fatalf("written manifest: %+v, %v", got, err)
		}
	})
	t.Run("pointer failure is wrapped and nothing else is written", func(t *testing.T) {
		s := newMemStore()
		s.fail = failOn("cas", pointer, errBoom)
		h := newTestHistory(s)
		err := h.Advance(t.Context(), "", "5", &manifest{}, paths)
		wantMessage(t, err, "failed to update latest pointer: boom")
		if errors.Is(err, ErrManifestUncertain) {
			t.Fatal("a pointer failure matches ErrManifestUncertain; no manifest was written")
		}
		if _, ok := s.objects[paths[0]]; ok || h.head != "" {
			t.Fatal("manifest written or head remembered after pointer failure")
		}
	})
	t.Run("manifest failure names the kind", func(t *testing.T) {
		s := newMemStore()
		s.fail = failOn("put", "manifest.json", errBoom)
		h := newTestHistory(s)
		err := h.Advance(t.Context(), "", "5", &manifest{}, paths)
		wantMessage(t, err, "failed to write test manifest: boom")
		if !errors.Is(err, ErrManifestUncertain) || !errors.Is(err, errBoom) {
			t.Fatalf("manifest failure %v must match ErrManifestUncertain and its cause", err)
		}
		if h.head != "" {
			t.Fatal("head remembered after manifest failure")
		}
	})
	t.Run("marshal failure names the kind", func(t *testing.T) {
		h := New[id, unmarshalable](newMemStore(), unmarshalableKind{}, pointer, "test manifest", testErrors)
		err := h.Advance(t.Context(), "", "5", &unmarshalable{F: func() {}}, paths)
		if err == nil || !strings.HasPrefix(err.Error(), "lode: failed to marshal test manifest: ") {
			t.Fatalf("got %v", err)
		}
	})
}

// unmarshalable is a manifest type json cannot encode.
type unmarshalable struct{ F func() }

// unmarshalableKind is testKind for unmarshalable manifests.
type unmarshalableKind struct{ testKind }

func (unmarshalableKind) ParentID(*unmarshalable) id { return "" }

func (unmarshalableKind) Decode(id, io.Reader) (*unmarshalable, error) { return nil, errBoom }

func TestRefresh(t *testing.T) {
	t.Parallel()
	t.Run("empty is not an error", func(t *testing.T) {
		h := newTestHistory(newMemStore())
		if err := h.Refresh(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("store error surfaces", func(t *testing.T) {
		s := newMemStore()
		s.fail = failOn("list", "", errBoom)
		h := newTestHistory(s)
		if err := h.Refresh(t.Context()); !errors.Is(err, errBoom) {
			t.Fatalf("got %v", err)
		}
	})
}

func fastRetry(t *testing.T, attempts int) *retry.Config {
	t.Helper()
	cfg := retry.Default()
	for _, err := range []error{cfg.SetMaxAttempts(attempts), cfg.SetBaseDelay(time.Nanosecond), cfg.SetMaxDelay(time.Nanosecond), cfg.SetJitter(0)} {
		if err != nil {
			t.Fatal(err)
		}
	}
	return &cfg
}

func TestCommitLoop(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name           string
		retries, calls int
		failure        error
	}{
		{"no retries runs once", 0, 1, errConflict},
		{"persistent conflict runs attempts+1 times", 2, 3, errConflict},
		{"other errors are not retried", 3, 1, errBoom},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newTestHistory(newMemStore())
			calls := 0
			err := h.CommitLoop(t.Context(), fastRetry(t, tc.retries), func() error {
				calls++
				return tc.failure
			})
			if !errors.Is(err, tc.failure) || calls != tc.calls {
				t.Fatalf("got %v after %d calls, want %v after %d", err, calls, tc.failure, tc.calls)
			}
		})
	}
	t.Run("succeeds after a conflict, refreshing in between", func(t *testing.T) {
		s := newMemStore()
		h := newTestHistory(s)
		calls := 0
		err := h.CommitLoop(t.Context(), fastRetry(t, 2), func() error {
			calls++
			if calls == 1 {
				return errConflict
			}
			return nil
		})
		if err != nil || calls != 2 {
			t.Fatalf("got %v after %d calls", err, calls)
		}
		if !slices.Contains(s.ops, "list "+prefix) {
			t.Fatalf("no refresh between attempts: ops %v", s.ops)
		}
	})
	t.Run("canceled backoff stops the loop", func(t *testing.T) {
		h := newTestHistory(newMemStore())
		ctx, cancel := context.WithCancel(t.Context())
		cfg := retry.Default()
		if err := cfg.SetMaxAttempts(3); err != nil {
			t.Fatal(err)
		}
		calls := 0
		err := h.CommitLoop(ctx, &cfg, func() error { calls++; cancel(); return errConflict })
		if !errors.Is(err, context.Canceled) || calls != 1 {
			t.Fatalf("got %v after %d calls", err, calls)
		}
	})
	t.Run("refresh error stops the loop", func(t *testing.T) {
		s := newMemStore()
		h := newTestHistory(s)
		calls := 0
		err := h.CommitLoop(t.Context(), fastRetry(t, 3), func() error {
			calls++
			s.fail = failOn("list", "", errBoom)
			return errConflict
		})
		if !errors.Is(err, errBoom) || calls != 1 {
			t.Fatalf("got %v after %d calls", err, calls)
		}
	})
}

// --- staging ---

// stagingKind is testKind with staged manifests at c/staged/<id>.json,
// outside the snapshots prefix.
type stagingKind struct{ testKind }

func (stagingKind) StagedPath(i id) string   { return "c/staged/" + string(i) + ".json" }
func (stagingKind) StagesCommit(string) bool { return true }

// firstStagingKind stages only a commit that expects no pointer, as a
// dataset's first commit does.
type firstStagingKind struct{ stagingKind }

func (firstStagingKind) StagesCommit(expected string) bool { return expected == "" }

func newStagingHistory(s Store) History[id, manifest] {
	return New(s, stagingKind{}, pointer, "test manifest", testErrors)
}

func TestAdvance_Staged(t *testing.T) {
	t.Parallel()
	paths := []string{prefix + "5/manifest.json"}
	staged := stagingKind{}.StagedPath("5")

	t.Run("staged copy precedes the pointer and is removed after the manifests", func(t *testing.T) {
		s := newMemStore()
		h := newStagingHistory(s)
		if err := h.Advance(t.Context(), "", "5", &manifest{Tag: "five"}, paths); err != nil {
			t.Fatal(err)
		}
		want := []string{"put " + staged, "cas " + pointer + " ", "put " + paths[0], "delete " + staged}
		if !slices.Equal(s.ops, want) {
			t.Fatalf("ops = %v, want %v", s.ops, want)
		}
		if _, ok := s.objects[staged]; ok {
			t.Fatal("staged copy remains after the manifests were persisted")
		}
	})
	t.Run("staging failure is wrapped and nothing else is written", func(t *testing.T) {
		s := newMemStore()
		s.fail = failOn("put", staged, errBoom)
		h := newStagingHistory(s)
		err := h.Advance(t.Context(), "", "5", &manifest{}, paths)
		wantMessage(t, err, "failed to stage test manifest: boom")
		if len(s.ops) != 1 || h.head != "" {
			t.Fatalf("ops = %v, head = %q; want only the staging attempt", s.ops, h.head)
		}
	})
	t.Run("manifest failure retains the staged copy", func(t *testing.T) {
		s := newMemStore()
		s.fail = failOn("put", "manifest.json", errBoom)
		h := newStagingHistory(s)
		if err := h.Advance(t.Context(), "", "5", &manifest{Tag: "five"}, paths); !errors.Is(err, ErrManifestUncertain) {
			t.Fatalf("got %v, want ErrManifestUncertain", err)
		}
		if _, ok := s.objects[staged]; !ok {
			t.Fatal("staged copy removed although the canonical manifest is absent")
		}
	})
	t.Run("lost race discards the staged copy", func(t *testing.T) {
		s := newMemStore()
		s.objects[pointer] = []byte("4")
		s.objects[testKind{}.ManifestPath("4")] = []byte(`{"tag":"rival"}`)
		h := newStagingHistory(s)
		if err := h.Advance(t.Context(), "", "5", &manifest{}, paths); !errors.Is(err, errConflict) {
			t.Fatalf("got %v, want a conflict", err)
		}
		if _, ok := s.objects[staged]; ok {
			t.Fatal("staged copy of a commit the pointer does not name remains")
		}
	})
	// A store may report a failure for a CAS it applied (a retry after a lost
	// response); the staged copy is then the only manifest of a committed
	// snapshot.
	t.Run("pointer failure the store applied publishes the original manifest", func(t *testing.T) {
		s := newMemStore()
		s.fail = func(op, _ string) error {
			if op == "cas" {
				s.objects[pointer] = []byte("5")
				return errBoom
			}
			return nil
		}
		h := newStagingHistory(s)
		if err := h.Advance(t.Context(), "", "5", &manifest{}, paths); err != nil {
			t.Fatal(err)
		}
		if _, ok := s.objects[paths[0]]; !ok {
			t.Fatal("missing canonical manifest after confirmed pointer advance")
		}
	})
}

func TestAdvancePreservesAnUncertainAttemptOnCyclicAncestry(t *testing.T) {
	t.Parallel()
	s := newMemStore()
	s.objects[pointer] = []byte("3")
	s.objects[testKind{}.ManifestPath("3")] = []byte(`{"parent":"2"}`)
	s.objects[testKind{}.ManifestPath("2")] = []byte(`{"parent":"3"}`)
	h := newStagingHistory(s)
	err := h.Advance(t.Context(), "", "5", &manifest{}, []string{testKind{}.ManifestPath("5")})
	if !errors.Is(err, ErrManifestUncertain) || !errors.Is(err, errConflict) {
		t.Fatalf("Advance = %v, want uncertain conflict", err)
	}
	if _, ok := s.objects[stagingKind{}.StagedPath("5")]; !ok {
		t.Fatal("lost staging while the ancestry was uncertain")
	}
}

// expiredKind is testKind with every snapshot expired.
type expiredKind struct{ testKind }

func (expiredKind) NotExpired(context.Context, id) (bool, error) { return false, nil }

// The writer that won the CAS persists its manifest after the pointer, so a
// loser can read the ancestry before the manifest exists.
func TestAdvanceAwaitsAPendingWinner(t *testing.T) {
	t.Parallel()
	const never = time.Hour
	errRemoved := errors.New("removed")
	removable := testErrors
	removable.Removed = errRemoved
	winner := testKind{}.ManifestPath("6")
	for _, tc := range []struct {
		name      string
		kind      Kind[id, manifest]
		publishes time.Duration // when the winner's manifest appears
		parent    string
		slow      time.Duration // how long each read of it takes
		fence     time.Duration // when the removal fence appears
		deadline  time.Duration // the caller's, 0 for none
		want      []error       // none for a commit that took effect
		uncertain bool
		within    time.Duration
	}{
		{"a winner above the predecessor makes the loss a plain conflict", testKind{}, 100 * time.Millisecond, "4", 0, never, 0, []error{errConflict}, false, 400 * time.Millisecond},
		{"a winner above the attempt confirms it", testKind{}, 100 * time.Millisecond, "5", 0, never, 0, nil, false, 400 * time.Millisecond},
		{"a winner that never publishes leaves the outcome uncertain", testKind{}, never, "", 0, never, 0, []error{errConflict, errNotFound}, true, pendingWait},
		{"slow reads count against the bound", testKind{}, never, "", 700 * time.Millisecond, never, 0, []error{errConflict, errNotFound}, true, pendingWait + time.Second},
		{"an expired ancestor is not awaited", expiredKind{}, never, "", 0, never, 0, []error{errConflict, errNotFound}, true, 0},
		{"a fence that arrives meanwhile is reported", testKind{}, never, "", 0, 100 * time.Millisecond, 0, []error{errRemoved}, false, pendingWait},
		{"the caller's deadline ends the wait", testKind{}, never, "", 0, never, 50 * time.Millisecond, []error{errConflict, context.DeadlineExceeded}, true, 50 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				ctx := t.Context()
				if tc.deadline > 0 {
					var cancel context.CancelFunc
					ctx, cancel = context.WithTimeout(ctx, tc.deadline)
					defer cancel()
				}
				s := newMemStore()
				s.objects[pointer] = []byte("6")
				s.fail = func(op, path string) error {
					if op != "get" {
						return nil
					}
					if path == pointer && time.Since(start) >= tc.fence {
						s.objects[pointer] = []byte(RemovedPointer)
					}
					if path != winner {
						return nil
					}
					time.Sleep(tc.slow)
					if time.Since(start) >= tc.publishes {
						s.objects[winner] = []byte(`{"parent":"` + tc.parent + `"}`)
					}
					return nil
				}
				h := New(s, tc.kind, pointer, "test manifest", removable)
				err := h.Advance(ctx, "4", "5", &manifest{Tag: "five"}, []string{testKind{}.ManifestPath("5")})
				if waited := time.Since(start); waited > tc.within {
					t.Errorf("waited %v, want at most %v", waited, tc.within)
				}
				if errors.Is(err, ErrManifestUncertain) != tc.uncertain {
					t.Errorf("Advance = %v, want uncertain = %v", err, tc.uncertain)
				}
				for _, want := range tc.want {
					if !errors.Is(err, want) {
						t.Errorf("Advance = %v, want %v", err, want)
					}
				}
				if tc.deadline == 0 && errors.Is(err, context.DeadlineExceeded) {
					t.Errorf("Advance = %v, want no deadline of the caller's", err)
				}
				_, published := s.objects[testKind{}.ManifestPath("5")]
				if published != (tc.want == nil) || (tc.want == nil && err != nil) {
					t.Errorf("published = %v with error %v", published, err)
				}
				if tc.fence == never && string(s.objects[pointer]) != "6" {
					t.Errorf("pointer = %q, want the winner's", s.objects[pointer])
				}
			})
		})
	}
}

// blockingStore answers the paths in get from a function.
type blockingStore struct {
	*memStore
	get map[string]func(context.Context) (io.ReadCloser, error)
}

func (s blockingStore) Get(ctx context.Context, path string) (io.ReadCloser, error) {
	if f := s.get[path]; f != nil {
		return f(ctx)
	}
	return s.memStore.Get(ctx, path)
}

func TestAdvanceReportsWhatEndsTheWait(t *testing.T) {
	t.Parallel()
	winner := testKind{}.ManifestPath("6")
	removable := testErrors
	removable.Removed = errors.New("removed")
	// misses fails the first read with a gap and answers the next ones.
	misses := func(next func(context.Context) (io.ReadCloser, error)) func(context.Context) (io.ReadCloser, error) {
		n := 0
		return func(ctx context.Context) (io.ReadCloser, error) {
			if n++; n == 1 {
				return nil, errNotFound
			}
			return next(ctx)
		}
	}
	blocked := func(ctx context.Context) (io.ReadCloser, error) {
		<-ctx.Done()
		return nil, ctx.Err()
	}
	for _, tc := range []struct {
		name string
		get  map[string]func(context.Context) (io.ReadCloser, error)
		want []error
	}{
		{"a blocked read ends at the deadline", map[string]func(context.Context) (io.ReadCloser, error){winner: misses(blocked)}, []error{errNotFound, context.DeadlineExceeded}},
		{"a read that fails after the deadline keeps its error", map[string]func(context.Context) (io.ReadCloser, error){winner: misses(func(ctx context.Context) (io.ReadCloser, error) {
			<-ctx.Done()
			return nil, errBoom
		})}, []error{errNotFound, errBoom}},
		{"a joined failure keeps its other cause", map[string]func(context.Context) (io.ReadCloser, error){winner: misses(func(ctx context.Context) (io.ReadCloser, error) {
			<-ctx.Done()
			return nil, fmt.Errorf("read: %w", errors.Join(ctx.Err(), errBoom))
		})}, []error{errNotFound, errBoom, context.DeadlineExceeded}},
		{"a last gap with another cause keeps it", map[string]func(context.Context) (io.ReadCloser, error){winner: misses(func(ctx context.Context) (io.ReadCloser, error) {
			<-ctx.Done()
			return nil, errors.Join(errNotFound, ctx.Err())
		})}, []error{errNotFound, context.DeadlineExceeded}},
		{"a failed fence check is reported", map[string]func(context.Context) (io.ReadCloser, error){
			winner:  func(context.Context) (io.ReadCloser, error) { return nil, errNotFound },
			pointer: blocked,
		}, []error{errNotFound, errBoom}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start := time.Now()
				s := newMemStore()
				s.objects[pointer] = []byte("6")
				if tc.get[pointer] != nil {
					// The first read names the winner, and the fence check fails.
					n := 0
					tc.get[pointer] = func(ctx context.Context) (io.ReadCloser, error) {
						if n++; n == 1 {
							return s.Get(ctx, pointer)
						}
						return nil, errBoom
					}
				}
				h := New(blockingStore{s, tc.get}, testKind{}, pointer, "test manifest", removable)
				err := h.Advance(t.Context(), "4", "5", &manifest{}, []string{testKind{}.ManifestPath("5")})
				for _, want := range append(tc.want, ErrManifestUncertain, errConflict) {
					if !errors.Is(err, want) {
						t.Errorf("Advance = %v, want %v", err, want)
					}
				}
				if waited := time.Since(start); waited > pendingWait {
					t.Errorf("waited %v, want at most %v", waited, pendingWait)
				}
			})
		})
	}
}

func TestAdvanceKeepsCancellationBesideALateReadError(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		s := newMemStore()
		s.objects[pointer] = []byte("6")
		winner, n := testKind{}.ManifestPath("6"), 0
		store := blockingStore{s, map[string]func(context.Context) (io.ReadCloser, error){winner: func(context.Context) (io.ReadCloser, error) {
			if n++; n == 1 {
				return nil, errNotFound
			}
			cancel()
			return nil, errBoom
		}}}
		h := New(store, testKind{}, pointer, "test manifest", testErrors)
		err := h.Advance(ctx, "4", "5", &manifest{}, []string{testKind{}.ManifestPath("5")})
		if !errors.Is(err, ErrManifestUncertain) || !errors.Is(err, context.Canceled) || !errors.Is(err, errBoom) {
			t.Fatalf("Advance = %v, want uncertain with both causes", err)
		}
	})
}

func TestAdvanceResumesAtTheMissingAncestor(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		s := newMemStore()
		s.objects[pointer] = []byte("8")
		s.objects[testKind{}.ManifestPath("8")] = []byte(`{"parent":"7"}`)
		// 7 appears late in the wait, and 6 never does.
		seven, headRead := testKind{}.ManifestPath("7"), "get "+testKind{}.ManifestPath("8")
		s.fail = func(op, path string) error {
			if op == "get" && path == seven && time.Since(start) >= 1500*time.Millisecond {
				s.objects[seven] = []byte(`{"parent":"6"}`)
			}
			return nil
		}
		h := newTestHistory(s)
		err := h.Advance(t.Context(), "4", "5", &manifest{}, []string{testKind{}.ManifestPath("5")})
		if !errors.Is(err, ErrManifestUncertain) {
			t.Fatalf("Advance = %v, want uncertain", err)
		}
		reads, missing := 0, 0
		for _, op := range s.ops {
			switch op {
			case headRead:
				reads++
			case "get " + testKind{}.ManifestPath("6"):
				missing++
			}
		}
		if reads != 1 || missing < 2 {
			t.Errorf("read the head %d times and the second gap %d times, want 1 and several", reads, missing)
		}
		if waited := time.Since(start); waited != pendingWait {
			t.Errorf("waited %v over both gaps, want %v", waited, pendingWait)
		}
	})
}

func TestAdvanceRemovesTheStagedCopyBehindALateFence(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		s := newMemStore()
		s.objects[pointer] = []byte("6")
		s.fail = func(op, path string) error {
			if op == "get" && path == pointer && time.Since(start) > time.Second {
				s.objects[pointer] = []byte(RemovedPointer)
			}
			return nil
		}
		removable := testErrors
		removable.Removed = errors.New("removed")
		deletes := &deadlineStore{memStore: s}
		h := New(deletes, stagingKind{}, pointer, "test manifest", removable)
		err := h.Advance(t.Context(), "4", "5", &manifest{}, []string{testKind{}.ManifestPath("5")})
		if !errors.Is(err, removable.Removed) {
			t.Fatalf("Advance = %v, want the removal", err)
		}
		_, staged := s.objects[stagingKind{}.StagedPath("5")]
		if staged || !deletes.bounded {
			t.Errorf("staged copy remains = %v, deletion bounded = %v", staged, deletes.bounded)
		}
	})
}

// deadlineStore records whether the last Delete had a deadline.
type deadlineStore struct {
	*memStore
	bounded bool
}

func (s *deadlineStore) Delete(ctx context.Context, path string) error {
	_, s.bounded = ctx.Deadline()
	return s.memStore.Delete(ctx, path)
}

// cancelingStore refuses a read whose context has ended, and counts the reads of
// the pointer.
type cancelingStore struct {
	*memStore
	reads  int
	onRead func() // runs once, as the first read of the pointer starts
}

func (s *cancelingStore) Get(ctx context.Context, path string) (io.ReadCloser, error) {
	if path == pointer {
		s.reads++
		if f := s.onRead; f != nil {
			s.onRead = nil
			f()
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.memStore.Get(ctx, path)
}

// What Advance reports and removes when the removal fence, a failure, or the
// caller's cancellation meets a commit whose manifest is already written.
func TestAdvanceReconcilesAPublication(t *testing.T) {
	t.Parallel()
	errRemoved := errors.New("removed")
	removable := testErrors
	removable.Removed = errRemoved
	path, staged := testKind{}.ManifestPath("5"), stagingKind{}.StagedPath("5")
	for _, tc := range []struct {
		name       string
		published  func(s *cancelingStore, cancel func()) // runs as the manifest is written
		fence      error                                  // fails each fence read
		failDelete bool                                   // fails the deletion of the staged copy
		want       []error
		reads      int // of the fence, 0 for one
		keeps      []string
	}{
		{name: "nothing meets it", keeps: []string{path}},
		{
			name: "a fence check that fails leaves it uncertain", fence: errBoom,
			want: []error{ErrManifestUncertain, errBoom}, keeps: []string{path, staged},
		},
		{
			name:      "a caller canceled before the check has the fence read once",
			published: func(_ *cancelingStore, cancel func()) { cancel() },
			keeps:     []string{path},
		},
		{
			name: "a caller canceled during the check has the fence read again",
			published: func(s *cancelingStore, cancel func()) {
				s.onRead = func() {
					cancel()
					s.objects[pointer] = []byte(RemovedPointer)
				}
			},
			want: []error{errRemoved}, reads: 2,
		},
		{
			name:      "a fence removes the manifest and the staged copy",
			published: func(s *cancelingStore, _ func()) { s.objects[pointer] = []byte(RemovedPointer) },
			want:      []error{errRemoved},
		},
		{
			name:      "a staged copy that cannot be deleted is reported",
			published: func(s *cancelingStore, _ func()) { s.objects[pointer] = []byte(RemovedPointer) }, failDelete: true,
			want: []error{errRemoved, errBoom}, keeps: []string{staged},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			s := newMemStore()
			s.objects[pointer] = []byte("4")
			store := &cancelingStore{memStore: s}
			written := false
			s.fail = func(op, p string) error {
				switch {
				case op == "put" && p == path:
					written, store.reads = true, 0
					if tc.published != nil {
						tc.published(store, cancel)
					}
				case op == "get" && p == pointer && written:
					return tc.fence
				case op == "delete" && p == staged && tc.failDelete:
					return errBoom
				}
				return nil
			}
			h := New(store, stagingKind{}, pointer, "test manifest", removable)
			err := h.Advance(ctx, "4", "5", &manifest{Tag: "five"}, []string{path})
			if (err == nil) != (tc.want == nil) {
				t.Errorf("Advance = %v, want %v", err, tc.want)
			}
			for _, class := range []error{ErrManifestUncertain, errRemoved, errBoom, context.Canceled} {
				if errors.Is(err, class) != slices.Contains(tc.want, class) {
					t.Errorf("Advance = %v, want %v and no other", err, tc.want)
				}
			}
			if store.reads != max(tc.reads, 1) {
				t.Errorf("read the fence %d times, want %d", store.reads, max(tc.reads, 1))
			}
			for _, p := range []string{path, staged} {
				if _, kept := s.objects[p]; kept != slices.Contains(tc.keeps, p) {
					t.Errorf("%s kept = %v, want %v", p, kept, !kept)
				}
			}
		})
	}
}

// blockedDeleteStore's deletions end with their context.
type blockedDeleteStore struct{ *memStore }

func (blockedDeleteStore) Delete(ctx context.Context, _ string) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestAdvanceBoundsTheCleanupBehindAFence(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		s := newMemStore()
		s.objects[pointer] = []byte(RemovedPointer)
		removable := testErrors
		removable.Removed = errors.New("removed")
		h := New(blockedDeleteStore{s}, stagingKind{}, pointer, "test manifest", removable)
		err := h.Advance(ctx, "4", "5", &manifest{}, []string{testKind{}.ManifestPath("5")})
		if !errors.Is(err, removable.Removed) {
			t.Errorf("Advance = %v, want the removal", err)
		}
		if waited := time.Since(start); waited != 10*time.Second {
			t.Errorf("waited %v, want ten seconds", waited)
		}
	})
}

func TestAdvance_StagesOnlyAcceptedCommits(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, expected string
		staged         bool
	}{
		{"a commit that expects no pointer stages", "", true},
		{"a commit that expects a pointer does not", "4", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := newMemStore()
			if tc.expected != "" {
				s.objects[pointer] = []byte(tc.expected)
			}
			h := New(s, firstStagingKind{}, pointer, "test manifest", testErrors)
			if err := h.Advance(t.Context(), tc.expected, "5", &manifest{}, []string{prefix + "5/manifest.json"}); err != nil {
				t.Fatal(err)
			}
			staged := slices.Contains(s.ops, "put "+firstStagingKind{}.StagedPath("5"))
			if staged != tc.staged {
				t.Fatalf("staged = %v, want %v; ops = %v", staged, tc.staged, s.ops)
			}
		})
	}
}

func TestLoadStaged(t *testing.T) {
	t.Parallel()
	s := newMemStore()
	putAt(t, s, stagingKind{}.StagedPath("9"), "nine")
	h := newStagingHistory(s)
	got, err := h.LoadStaged(t.Context(), "9")
	if err != nil || got.Manifest.Tag != "nine" {
		t.Fatalf("got %+v/%v, want the staged copy", got, err)
	}
	plain := New(s, testKind{}, pointer, "test manifest", testErrors)
	if _, err := plain.LoadStaged(t.Context(), "9"); !errors.Is(err, testErrors.NotFound) {
		t.Fatalf("got %v, want NotFound for a kind that stages nothing", err)
	}
}

func TestResolveParent_Staged(t *testing.T) {
	t.Parallel()
	staged := stagingKind{}.StagedPath("9")
	pending := func(t *testing.T) *memStore {
		t.Helper()
		s := newMemStore()
		put(t, s, "1", "one")
		s.objects[pointer] = []byte("9")
		return s
	}
	t.Run("an abandoned commit's staged copy is the parent", func(t *testing.T) {
		s := pending(t)
		putAt(t, s, staged, "nine")
		h := newStagingHistory(s)
		parent, expected, err := h.ResolveParent(t.Context())
		if err != nil || parent.ID != "9" || parent.Manifest.Tag != "nine" || expected != "9" {
			t.Fatalf("got %+v/%q/%v, want 9 from its staged copy", parent, expected, err)
		}
	})
	// The writer persisted the canonical manifest and removed the staged copy
	// between the two reads.
	t.Run("a staged copy removed meanwhile falls back to the canonical manifest", func(t *testing.T) {
		s := pending(t)
		s.fail = func(op, path string) error {
			if op == "get" && path == staged {
				putAt(t, s, testKind{}.ManifestPath("9"), "nine")
			}
			return nil
		}
		h := newStagingHistory(s)
		parent, _, err := h.ResolveParent(t.Context())
		if err != nil || parent.Manifest.Tag != "nine" {
			t.Fatalf("got %+v/%v, want 9 from its canonical manifest", parent, err)
		}
	})
	t.Run("neither copy is a conflict", func(t *testing.T) {
		h := newStagingHistory(pending(t))
		parent, expected, err := h.ResolveParent(t.Context())
		if !errors.Is(err, errConflict) || parent != nil || expected != "" {
			t.Fatalf("got %+v/%q/%v, want a conflict", parent, expected, err)
		}
	})
	t.Run("an unreadable staged copy is returned", func(t *testing.T) {
		s := pending(t)
		s.fail = failOn("get", staged, errBoom)
		h := newStagingHistory(s)
		_, _, err := h.ResolveParent(t.Context())
		wantMessage(t, err, "failed to load staged snapshot: boom")
	})
	t.Run("an unreadable canonical manifest after a removed staged copy is returned", func(t *testing.T) {
		s := pending(t)
		canonical := testKind{}.ManifestPath("9")
		gets := 0
		s.fail = func(op, path string) error {
			if op == "get" && path == canonical {
				if gets++; gets > 1 {
					return errBoom
				}
			}
			return nil
		}
		h := newStagingHistory(s)
		_, _, err := h.ResolveParent(t.Context())
		wantMessage(t, err, "failed to load snapshot: boom")
	})
}

func TestCompletePending(t *testing.T) {
	t.Parallel()
	canonical := testKind{}.ManifestPath("5")
	staged := stagingKind{}.StagedPath("5")
	pending := func() *memStore {
		s := newMemStore()
		s.objects[pointer] = []byte("5")
		putAt(t, s, staged, "five")
		return s
	}
	// immutable refuses a Put on a filled path, as every store does.
	immutable := func(s *memStore) func(string, string) error {
		return func(op, p string) error {
			if _, filled := s.objects[p]; op == "put" && filled {
				return errPathExists
			}
			return nil
		}
	}

	t.Run("persists the staged copy byte for byte and removes it", func(t *testing.T) {
		s := pending()
		want := s.objects[staged]
		h := newStagingHistory(s)
		if err := h.CompletePending(t.Context(), "5"); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(s.objects[canonical], want) {
			t.Fatalf("canonical manifest = %q, want the staged copy %q", s.objects[canonical], want)
		}
		if _, ok := s.objects[staged]; ok {
			t.Fatal("staged copy remains after the commit was completed")
		}
		if h.head != "5" {
			t.Fatalf("head = %q, want the completed snapshot", h.head)
		}
	})
	t.Run("a pointer past the snapshot completes it without remembering it", func(t *testing.T) {
		s := pending()
		s.objects[pointer] = []byte("6")
		h := newStagingHistory(s)
		if err := h.CompletePending(t.Context(), "5"); err != nil {
			t.Fatal(err)
		}
		if h.head != "" {
			t.Fatalf("head = %q, want none", h.head)
		}
	})
	t.Run("a manifest another writer persisted first completes it", func(t *testing.T) {
		s := pending()
		s.objects[canonical] = bytes.Clone(s.objects[staged])
		s.fail = immutable(s)
		h := newStagingHistory(s)
		if err := h.CompletePending(t.Context(), "5"); err != nil {
			t.Fatalf("CompletePending over a filled path: %v", err)
		}
		if slices.Contains(s.ops, "get "+canonical) || slices.Contains(s.ops, "delete "+canonical) {
			t.Fatalf("ops = %v, want the refused path neither read nor deleted", s.ops)
		}
		if _, ok := s.objects[staged]; ok {
			t.Fatal("staged copy remains after the commit was completed")
		}
	})
	t.Run("a writer that completed it and removed the copy completes it", func(t *testing.T) {
		s := pending()
		s.objects[canonical] = s.objects[staged]
		delete(s.objects, staged)
		h := newStagingHistory(s)
		if err := h.CompletePending(t.Context(), "5"); err != nil || h.head != "5" {
			t.Fatalf("CompletePending = %v, head %q; want nil, 5", err, h.head)
		}
	})
	t.Run("no copy of either kind is not found", func(t *testing.T) {
		s := pending()
		delete(s.objects, staged)
		h := newStagingHistory(s)
		if err := h.CompletePending(t.Context(), "5"); !errors.Is(err, errNotFound) {
			t.Fatalf("got %v, want not found", err)
		}
	})
	t.Run("a kind that stages nothing is not found", func(t *testing.T) {
		s := pending()
		h := newTestHistory(s)
		if err := h.CompletePending(t.Context(), "5"); !errors.Is(err, errNotFound) {
			t.Fatalf("got %v, want not found", err)
		}
		if _, ok := s.objects[canonical]; ok {
			t.Fatal("a kind that stages nothing wrote a manifest")
		}
	})
	t.Run("a removed history writes nothing", func(t *testing.T) {
		errRemoved := errors.New("removed")
		removable := testErrors
		removable.Removed = errRemoved
		s := pending()
		s.objects[pointer] = []byte(RemovedPointer)
		h := New(s, stagingKind{}, pointer, "test manifest", removable)
		assertRemovedPending(t, &h, s, canonical, errRemoved)
	})
	t.Run("a failed write keeps the staged copy and is uncertain", func(t *testing.T) {
		s := pending()
		s.fail = failOn("put", "manifest.json", errBoom)
		h := newStagingHistory(s)
		if err := h.CompletePending(t.Context(), "5"); !errors.Is(err, ErrManifestUncertain) || !errors.Is(err, errBoom) {
			t.Fatalf("got %v, want ErrManifestUncertain wrapping boom", err)
		}
		if _, ok := s.objects[staged]; !ok {
			t.Fatal("staged copy removed although the canonical manifest is absent")
		}
	})
	t.Run("a failed read of the staged copy is returned", func(t *testing.T) {
		s := pending()
		s.fail = failOn("get", staged, errBoom)
		h := newStagingHistory(s)
		wantMessage(t, h.CompletePending(t.Context(), "5"), "failed to load staged test manifest: boom")
	})
}

type publicationCleanupStore struct {
	*memStore
	afterPut       func(string)
	fenceDeadline  time.Time
	deleteDeadline time.Time
}

func (s *publicationCleanupStore) Put(ctx context.Context, path string, r io.Reader) error {
	if err := s.memStore.Put(ctx, path, r); err != nil {
		return err
	}
	s.afterPut(path)
	return nil
}

func (s *publicationCleanupStore) Get(ctx context.Context, path string) (io.ReadCloser, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if path == pointer {
		s.fenceDeadline, _ = ctx.Deadline()
	}
	return s.memStore.Get(ctx, path)
}

func (s *publicationCleanupStore) Delete(ctx context.Context, path string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s.deleteDeadline, _ = ctx.Deadline()
	return s.memStore.Delete(ctx, path)
}

func TestPublication_CanceledCallerDeletesStagedManifest(t *testing.T) {
	t.Parallel()
	const snapshot id = "5"
	canonical := testKind{}.ManifestPath(snapshot)
	staged := stagingKind{}.StagedPath(snapshot)
	for _, tc := range []struct {
		name     string
		complete bool
	}{
		{name: "advance"},
		{name: "complete pending", complete: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			s := &publicationCleanupStore{
				memStore: newMemStore(),
				afterPut: func(path string) {
					if path == canonical {
						cancel()
					}
				},
			}
			errs := testErrors
			errs.Removed = errors.New("removed")
			h := New(s, stagingKind{}, pointer, "test manifest", errs)
			if tc.complete {
				s.objects[pointer] = []byte(snapshot)
				putAt(t, s.memStore, staged, "five")
				if err := h.CompletePending(ctx, snapshot); err != nil {
					t.Fatal(err)
				}
			} else if err := h.Advance(ctx, "", snapshot, &manifest{Tag: "five"}, []string{canonical}); err != nil {
				t.Fatal(err)
			}

			if got := string(s.objects[pointer]); got != string(snapshot) {
				t.Errorf("pointer = %q, want %q", got, snapshot)
			}
			if _, exists := s.objects[canonical]; !exists {
				t.Error("canonical manifest is missing")
			}
			if _, exists := s.objects[staged]; exists {
				t.Error("staged manifest remains after successful publication")
			}
			if s.fenceDeadline.IsZero() || !s.fenceDeadline.Equal(s.deleteDeadline) {
				t.Errorf("fence deadline = %v, delete deadline = %v, want a shared deadline", s.fenceDeadline, s.deleteDeadline)
			}
		})
	}
}

// TestCompletePending_Removal verifies that a completion never leaves a
// manifest in a removed history, whenever the removal lands.
func TestCompletePending_Removal(t *testing.T) {
	t.Parallel()
	canonical := testKind{}.ManifestPath("5")
	staged := stagingKind{}.StagedPath("5")
	pending := func() *memStore {
		s := newMemStore()
		s.objects[pointer] = []byte("5")
		putAt(t, s, staged, "five")
		return s
	}
	// A removal fences the pointer and deletes the objects while this call
	// holds the staged copy, before its manifest write lands.
	removable := testErrors
	errRemoved := errors.New("removed")
	removable.Removed = errRemoved
	removedDuringWrite := func(s *memStore) func(string, string) error {
		return func(op, p string) error {
			if op == "put" && p == canonical {
				s.objects[pointer] = []byte(RemovedPointer)
				delete(s.objects, staged)
			}
			return nil
		}
	}
	t.Run("a removal before the write lands leaves no manifest", func(t *testing.T) {
		s := pending()
		s.fail = removedDuringWrite(s)
		h := New(s, stagingKind{}, pointer, "test manifest", removable)
		assertRemovedPending(t, &h, s, canonical, errRemoved)
	})
	t.Run("a removal that deleted both copies is the removal", func(t *testing.T) {
		s := pending()
		s.objects[pointer] = []byte(RemovedPointer)
		delete(s.objects, staged)
		h := New(s, stagingKind{}, pointer, "test manifest", removable)
		// The pointer read that precedes the load sees the marker first.
		if err := h.CompletePending(t.Context(), "5"); !errors.Is(err, errRemoved) {
			t.Fatalf("got %v, want the removal", err)
		}
	})
	t.Run("a pointer that cannot be read after the write is returned", func(t *testing.T) {
		s := pending()
		reads := 0
		s.fail = func(op, p string) error {
			if op == "get" && p == pointer {
				if reads++; reads > 1 {
					return errBoom
				}
			}
			return nil
		}
		h := New(s, stagingKind{}, pointer, "test manifest", removable)
		wantMessage(t, h.CompletePending(t.Context(), "5"), "failed to resolve head after completing a commit: failed to read latest pointer: boom")
	})
	t.Run("a removal after another writer completed it is the removal", func(t *testing.T) {
		// The other writer persisted the manifest and removed the copy, and
		// the removal fenced before it listed: the manifest is still there.
		s := pending()
		s.objects[canonical] = s.objects[staged]
		delete(s.objects, staged)
		s.fail = func(op, p string) error {
			if op == "get" && p == canonical {
				s.objects[pointer] = []byte(RemovedPointer)
			}
			return nil
		}
		h := New(s, stagingKind{}, pointer, "test manifest", removable)
		if err := h.CompletePending(t.Context(), "5"); !errors.Is(err, errRemoved) {
			t.Fatalf("got %v, want the removal", err)
		}
	})
	t.Run("a removal beside a refused write deletes nothing it did not write", func(t *testing.T) {
		s := pending()
		s.objects[canonical] = s.objects[staged]
		s.fail = func(op, p string) error {
			if op == "put" && p == canonical {
				s.objects[pointer] = []byte(RemovedPointer)
				return errPathExists
			}
			return nil
		}
		h := New(s, stagingKind{}, pointer, "test manifest", removable)
		if err := h.CompletePending(t.Context(), "5"); !errors.Is(err, errRemoved) {
			t.Fatalf("got %v, want the removal", err)
		}
		if slices.Contains(s.ops, "delete "+canonical) {
			t.Fatalf("ops = %v, want the other writer's manifest left to the removal", s.ops)
		}
	})
}

// TestAdvance_ManifestFailureForgetsTheHead verifies that a commit whose
// manifest write fails after the pointer advanced drops the remembered
// head, so the next commit resolves the pointer and adopts the pending
// snapshot instead of expecting the stale pointer and conflicting.
func TestAdvance_ManifestFailureForgetsTheHead(t *testing.T) {
	t.Parallel()
	s := newMemStore()
	h := newStagingHistory(s)
	if err := h.Advance(t.Context(), "", "4", &manifest{Tag: "four"}, []string{prefix + "4/manifest.json"}); err != nil {
		t.Fatal(err)
	}
	s.fail = failOn("put", "manifest.json", errBoom)
	if err := h.Advance(t.Context(), "4", "5", &manifest{Tag: "five"}, []string{prefix + "5/manifest.json"}); !errors.Is(err, ErrManifestUncertain) {
		t.Fatalf("got %v, want ErrManifestUncertain", err)
	}
	s.fail = nil
	assertForgotten(t, h)
	parent, expected, err := h.ResolveParent(t.Context())
	if err != nil || parent.ID != "5" || expected != "5" {
		t.Fatalf("ResolveParent = %v, %q, %v; want the pending 5", parent, expected, err)
	}
}

// A removal retries a conflicted swap until its attempts are spent, and a
// backoff that the context ends is returned.
func TestRemove_RetriesAConflict(t *testing.T) {
	t.Parallel()
	s := newMemStore()
	s.fail = failOn("cas", pointer, errConflict)
	if _, err := Remove(t.Context(), s, pointer, testErrors, fastRetry(t, 2)); !errors.Is(err, errConflict) {
		t.Fatalf("got %v, want the conflict once the attempts are spent", err)
	}
	swaps := slices.DeleteFunc(slices.Clone(s.ops), func(op string) bool { return !strings.HasPrefix(op, "cas ") })
	if len(swaps) != 3 {
		t.Fatalf("swaps = %v, want 3 attempts", swaps)
	}
	// A delay no run reaches, so the canceled context alone ends the backoff.
	slow := retry.Default()
	for _, err := range []error{slow.SetMaxAttempts(2), slow.SetBaseDelay(time.Hour), slow.SetMaxDelay(time.Hour)} {
		if err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := Remove(ctx, s, pointer, testErrors, &slow); !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v, want the backoff's context error", err)
	}
}

// pointedStore holds the pointer content, the manifests, and the failure
// of one table case.
type pointedStore struct {
	pointer   string // "" leaves the pointer absent
	manifests []id
	fail      func(op, path string) error
}

func (c pointedStore) build(t *testing.T) *memStore {
	t.Helper()
	s := newMemStore()
	if c.pointer != "" {
		s.objects[pointer] = []byte(c.pointer)
	}
	for _, m := range c.manifests {
		put(t, s, m, string(m))
	}
	s.fail = c.fail
	return s
}

func TestCommittedHead(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		store pointedStore
		known id
		want  id
		err   error
	}{
		{name: "an empty history has no head", store: pointedStore{}},
		{name: "manifests without a pointer", store: pointedStore{manifests: []id{"5"}}, err: errHead},
		{name: "a failed pointer read", store: pointedStore{pointer: "5", fail: failOn("get", pointer, errBoom)}, err: errBoom},
		{name: "a known head costs no further call", store: pointedStore{pointer: "5", fail: failOn("exists", "", errBoom)}, known: "5", want: "5"},
		{name: "a committed head", store: pointedStore{pointer: "5", manifests: []id{"5"}}, want: "5"},
		{name: "a pending head", store: pointedStore{pointer: "5", manifests: []id{"4"}}, want: "5", err: errHead},
		{name: "a failed manifest check", store: pointedStore{pointer: "5", fail: failOn("exists", "", errBoom)}, want: "5", err: errBoom},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newTestHistory(c.store.build(t))
			got, err := h.CommittedHead(t.Context(), c.known)
			if got != c.want || !errors.Is(err, c.err) || (c.err == nil) != (err == nil) {
				t.Fatalf("got %q, %v; want %q, %v", got, err, c.want, c.err)
			}
		})
	}
	h := newTestHistory(pointedStore{pointer: "not an id"}.build(t))
	if _, err := h.CommittedHead(t.Context(), ""); !errors.Is(err, ErrPointerNotSnapshotID) {
		t.Fatalf("got %v, want a pointer that holds no snapshot ID rejected", err)
	}
}

func TestPointedHead(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		store pointedStore
		want  id
		err   error
	}{
		{name: "an empty history", store: pointedStore{}, err: errNoSnaps},
		{name: "manifests without a pointer", store: pointedStore{manifests: []id{"5"}}, err: errHead},
		{name: "a failed listing without a pointer", store: pointedStore{fail: failOn("list", "", errBoom)}, err: errBoom},
		{name: "a failed pointer read", store: pointedStore{pointer: "5", fail: failOn("get", pointer, errBoom)}, err: errBoom},
		{name: "a pending head is named", store: pointedStore{pointer: "5"}, want: "5"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			h := newTestHistory(c.store.build(t))
			got, err := h.PointedHead(t.Context())
			if got != c.want || !errors.Is(err, c.err) || (c.err == nil) != (err == nil) {
				t.Fatalf("got %q, %v; want %q, %v", got, err, c.want, c.err)
			}
		})
	}
	h := newTestHistory(pointedStore{pointer: "not an id"}.build(t))
	if _, err := h.PointedHead(t.Context()); !errors.Is(err, ErrPointerNotSnapshotID) {
		t.Fatalf("got %v, want a pointer that holds no snapshot ID rejected", err)
	}
}

// A snapshot written before canonical manifests is committed through any
// listed copy, and a listing that fails is returned.
func TestConfirmCommitted_ListedCopy(t *testing.T) {
	t.Parallel()
	s := newMemStore()
	putAt(t, s, prefix+"5/copy/manifest.json", "five")
	h := newTestHistory(s)
	if err := h.ConfirmCommitted(t.Context(), "5"); err != nil {
		t.Fatalf("got %v, want the listed copy to confirm 5", err)
	}
	s.fail = failOn("list", "", errBoom)
	if err := h.ConfirmCommitted(t.Context(), "5"); !errors.Is(err, errBoom) {
		t.Fatalf("got %v, want the listing's error", err)
	}
}

// A commit on an adopted pending commit removes the adopted commit's staged
// copy and, when the parent is another pending commit, the parent's too:
// one Delete for each copy.
func TestAdvance_ReleasesTheAdoptedCopies(t *testing.T) {
	t.Parallel()
	for _, parent := range []id{"9", "7"} {
		s := newMemStore()
		putAt(t, s, stagingKind{}.StagedPath("9"), "nine")
		putAt(t, s, stagingKind{}.StagedPath("7"), "seven")
		s.objects[pointer] = []byte(parent)
		h := newStagingHistory(s)
		if _, err := h.LoadStaged(t.Context(), "9"); err != nil {
			t.Fatal(err)
		}
		if err := h.Advance(t.Context(), string(parent), "10", &manifest{Tag: "ten"}, []string{testKind{}.ManifestPath("10")}); err != nil {
			t.Fatal(err)
		}
		for _, staged := range []id{"9", parent} {
			if _, ok := s.objects[stagingKind{}.StagedPath(staged)]; ok {
				t.Errorf("parent %s: the staged copy of %s remains", parent, staged)
			}
		}
		deletes := slices.DeleteFunc(slices.Clone(s.ops), func(op string) bool { return !strings.HasPrefix(op, "delete c/staged/") })
		if want := map[id]int{"9": 2, "7": 3}[parent]; len(deletes) != want {
			t.Errorf("parent %s: deletes = %v, want %d", parent, deletes, want)
		}
	}
}

func assertResolution(t *testing.T, h History[id, manifest], wantParent id, wantExpected string) {
	t.Helper()
	parent, expected, err := h.Resolve(t.Context())
	if parent != wantParent || expected != wantExpected || err != nil {
		t.Fatalf("Resolve = %q/%q/%v, want %q/%q/nil", parent, expected, err, wantParent, wantExpected)
	}
}

func assertRemovedPending(t *testing.T, h *History[id, manifest], s *memStore, canonical string, removed error) {
	t.Helper()
	if err := h.CompletePending(t.Context(), "5"); !errors.Is(err, removed) {
		t.Fatalf("got %v, want the removal", err)
	}
	if _, ok := s.objects[canonical]; ok {
		t.Fatal("completion left a manifest in a removed history")
	}
}

type attemptStagingKind struct{ stagingKind }

func (attemptStagingKind) StagedAttemptPath(i id, attempt int) string {
	return fmt.Sprintf("c/staged/%s/%06d.json", i, attempt)
}

func TestAttemptStaged_ConcurrentCleanupAndOverflow(t *testing.T) {
	t.Parallel()
	snapID := id(NewID())
	parentA := id(NewID())
	parentB := id(NewID())

	t.Run("descending cleanup race during ascending probe resolves canonical commit", func(t *testing.T) {
		s := newMemStore()
		put(t, s, parentA, "parent-a")
		put(t, s, parentB, "parent-b")
		s.objects[pointer] = []byte(snapID)

		attempt0 := attemptStagingKind{}.StagedAttemptPath(snapID, 0)
		attempt1 := attemptStagingKind{}.StagedAttemptPath(snapID, 1)
		canonical := testKind{}.ManifestPath(snapID)

		s.objects[attempt0] = []byte(fmt.Sprintf(`{"tag":"attempt0","parent":%q}`, parentA))
		s.objects[attempt1] = []byte(fmt.Sprintf(`{"tag":"attempt1","parent":%q}`, parentB))

		// Simulate concurrent publisher finishing canonical manifest and deleting
		// attempt 1 and attempt 0 right after the reader reads attempt 0.
		s.fail = func(op, p string) error {
			if op == "get" && p == attempt1 {
				s.objects[canonical] = []byte(fmt.Sprintf(`{"tag":"winner","parent":%q}`, parentB))
				delete(s.objects, attempt1)
				delete(s.objects, attempt0)
			}
			return nil
		}

		h := New(s, attemptStagingKind{}, pointer, "test manifest", testErrors)
		got, err := h.Latest(t.Context())
		if err != nil {
			t.Fatalf("Latest: %v", err)
		}
		if got.ID != snapID || got.Manifest.Tag != "winner" {
			t.Fatalf("Latest = %+v (%+v), want canonical winner %s", got, got.Manifest, snapID)
		}
	})

	t.Run("complete pending rechecks canonical state when cleanup races", func(t *testing.T) {
		s := newMemStore()
		s.objects[pointer] = []byte(snapID)

		attempt0 := attemptStagingKind{}.StagedAttemptPath(snapID, 0)
		attempt1 := attemptStagingKind{}.StagedAttemptPath(snapID, 1)
		canonical := testKind{}.ManifestPath(snapID)

		s.objects[attempt0] = []byte(fmt.Sprintf(`{"tag":"stale","parent":%q}`, parentA))
		s.objects[attempt1] = []byte(fmt.Sprintf(`{"tag":"winner","parent":%q}`, parentB))
		winnerBytes := []byte(fmt.Sprintf(`{"tag":"winner","parent":%q}`, parentB))

		s.fail = func(op, p string) error {
			if op == "get" && p == attempt1 {
				s.objects[canonical] = bytes.Clone(winnerBytes)
				delete(s.objects, attempt1)
			}
			return nil
		}

		h := New(s, attemptStagingKind{}, pointer, "test manifest", testErrors)
		if err := h.CompletePending(t.Context(), snapID); err != nil {
			t.Fatalf("CompletePending: %v", err)
		}
		if !bytes.Equal(s.objects[canonical], winnerBytes) {
			t.Fatalf("canonical = %s, want winner %s", s.objects[canonical], winnerBytes)
		}
		if _, exists := s.objects[attempt0]; exists {
			t.Fatal("leftover attempt 0 was not cleaned up")
		}
	})

	t.Run("attempt overflow is rejected explicitly in Advance and probing", func(t *testing.T) {
		s := newMemStore()
		h := New(s, attemptStagingKind{}, pointer, "test manifest", testErrors)
		h.inLoop = true
		h.attempt = maxStagedAttempts
		err := h.Advance(t.Context(), "", snapID, &manifest{Tag: "overflow"}, []string{testKind{}.ManifestPath(snapID)})
		if err == nil || !strings.Contains(err.Error(), "exceeded maximum staged attempts") {
			t.Fatalf("Advance at maxStagedAttempts = %v, want explicit overflow error", err)
		}

		// Also verify probing rejects a store holding maxStagedAttempts+1 attempt slots.
		for i := range maxStagedAttempts + 1 {
			p := attemptStagingKind{}.StagedAttemptPath(snapID, i)
			s.objects[p] = []byte(fmt.Sprintf(`{"tag":"a-%d"}`, i))
		}
		s.objects[pointer] = []byte(snapID)
		if _, err := h.PeekStaged(t.Context(), snapID); err == nil || !strings.Contains(err.Error(), "exceeds maximum attempt limit") {
			t.Fatalf("PeekStaged overflow = %v, want explicit overflow error", err)
		}
		if err := h.CompletePending(t.Context(), snapID); err == nil || !strings.Contains(err.Error(), "exceeds maximum attempt limit") {
			t.Fatalf("CompletePending overflow = %v, want explicit overflow error", err)
		}
	})
}
