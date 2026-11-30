// Package history is the snapshot-history core shared by Lode's containers.
//
// A History is an append-only sequence of immutable snapshots with a head
// pointer. Dataset and Volume are both histories; they differ only in their
// path grammar and manifest type, which they supply as a Kind.
//
// History owns everything about the head that the containers would otherwise
// duplicate: the persisted pointer, the in-process memory of the last head
// this writer observed (the CAS expected value for the next advance),
// creating a missing pointer after a scan, the scan itself, and manifest I/O.
//
// The package does not import lode: it reads the store through the Store
// subset below and returns the sentinels the container passes in (Errors),
// so callers still see lode's error identities.
//
// Single-writer per process: no mutex (CONTRACT_WRITE_API §Concurrency).
package history

import (
	"bytes"
	"container/heap"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/pithecene/lode/internal/errs"

	"github.com/pithecene/lode/internal/retry"
)

// Store is the subset of lode.Store a history uses. Any lode.Store satisfies
// it.
type Store interface {
	Put(ctx context.Context, path string, r io.Reader) error
	Get(ctx context.Context, path string) (io.ReadCloser, error)
	Exists(ctx context.Context, path string) (bool, error)
	List(ctx context.Context, prefix string) ([]string, error)
	Delete(ctx context.Context, path string) error
	CompareAndSwap(ctx context.Context, path, expected, replacement string) error
}

// Errors are the sentinels a history returns and matches. The container
// passes lode's own (ErrNotFound, ErrNoSnapshots, ErrSnapshotConflict), so
// errors keep their public identity.
type Errors struct {
	NotFound         error
	NoSnapshots      error
	SnapshotConflict error
	// HeadUncommitted is returned by CommittedHead when the pointer names a
	// snapshot with no manifest, or is missing beside existing snapshots.
	HeadUncommitted error
	// Removed is returned wherever the head is read when the pointer holds
	// RemovedPointer. A container that is never removed leaves it nil, and
	// its pointer is then read as before.
	Removed error
	// PathExists is the store's refusal of a Put on a filled path. A
	// container whose commits CompletePending completes passes it; others
	// leave it nil.
	PathExists error
}

// RemovedPointer is the content of the head pointer of a removed history
// (CONTRACT_CORE §Head Pointer). It is not a snapshot ID, so no commit can
// parent on it, and Remove never deletes it, so a writer that held the
// history open through the removal can never advance the pointer again.
const RemovedPointer = "lode:removed"

const removalCleanupTimeout = 10 * time.Second

// Kind is what a container knows about its own snapshots: where they live
// and how to read one. Implemented by small value types, not closures.
type Kind[ID ~string, M any] interface {
	// SnapshotsPrefix lists every manifest of the container.
	SnapshotsPrefix() string
	// ManifestPath is the canonical manifest for a snapshot.
	ManifestPath(id ID) string
	// ParseManifest returns the snapshot ID a manifest path names, or false
	// for any other path.
	ParseManifest(path string) (ID, bool)
	// Decode reads and validates a manifest for snapshot id.
	Decode(id ID, r io.Reader) (*M, error)
	// AlternateAncestorPath is a second authoritative source of the parent ID
	// when the canonical manifest is absent, or "" when there is none.
	AlternateAncestorPath(ID) string
	// ParentID reads the parent recorded in a validated manifest.
	ParentID(*M) ID
	// NotExpired reports whether a pointer-less scan may take snapshot id as
	// the head: false only for one retention has expired.
	NotExpired(ctx context.Context, id ID) (bool, error)
}

// CanonicalKind is optionally implemented by a Kind that knows when every
// committed snapshot of its container has a canonical manifest at ManifestPath,
// eliminating full-container fallback listings on canonical misses and scoping
// full snapshot enumerations to the canonical directory.
type CanonicalKind interface {
	HasCanonicalAll(ctx context.Context) (bool, error)
	CanonicalSnapshotsPrefix(ctx context.Context) (string, bool, error)
}

// Stager is implemented by a Kind whose commits must be loadable while
// pending: a Volume merges its parent's blocks, and a dataset's writer
// checks its settings against the head's manifest. For each commit that
// StagesCommit accepts, Advance persists a staged copy of the manifest at
// StagedPath before it advances the pointer, so the next commit can load the
// parent even when its writer terminated before persisting the canonical
// manifest (CONTRACT_CORE §Head Pointer). StagedPath MUST NOT parse as a
// manifest of the kind: a staged copy is never listed as a snapshot.
type Stager[ID ~string] interface {
	StagedPath(id ID) string
	// StagesCommit reports whether a commit that expects the given pointer
	// content stages its manifest.
	StagesCommit(expected string) bool
}

// AttemptStager is implemented by a Stager whose commits retain their snapshot
// ID across CAS retries. Each attempt writes to a distinct immutable key at
// StagedAttemptPath(id, attempt). Attempts are created in ascending order
// (0, 1, ...) and removed in descending order (k, k-1, ..., 0), so existing
// attempt objects always form a contiguous prefix starting at 0 and can be
// probed without listing.
type AttemptStager[ID ~string] interface {
	Stager[ID]
	StagedAttemptPath(id ID, attempt int) string
}

// AbortChecker is optionally implemented by a Kind whose uncommitted commits
// an orphan sweep can fence after staging and before advancing the pointer.
type AbortChecker[ID ~string] interface {
	CheckNotAborted(ctx context.Context, id ID) error
}

const (
	maxPendingAncestors = 2
	maxStagedAttempts   = 1024
)

type stagedCleanup[ID ~string] struct {
	id       ID
	attempts int
	single   string
}

func (c stagedCleanup[ID]) empty() bool {
	return c.attempts == 0 && c.single == ""
}

// Snapshot pairs a snapshot ID with its decoded manifest.
type Snapshot[ID ~string, M any] struct {
	ID       ID
	Manifest *M
	// Pending is true for a parent that ResolveParent loaded from its staged
	// copy: the canonical manifest was absent, so the commit was pending.
	Pending bool
}

// History is one container's snapshot sequence and head pointer.
type History[ID ~string, M any] struct {
	noun          string // what the kind calls its manifest in errors ("manifest", "volume manifest")
	store         Store
	kind          Kind[ID, M]
	errs          Errors
	stager        Stager[ID]
	attemptStager AttemptStager[ID]
	abortChecker  AbortChecker[ID]
	// pointerPath is the head pointer object, fixed at construction.
	pointerPath string
	attempt     int
	inLoop      bool
	stagedID    ID
	stagedCount int
	stagedWrote bool

	// head is the snapshot this process last observed or committed as the
	// head ("" = unknown); pointer is the pointer content that corresponds to
	// it — what a CAS advance must expect. They differ only when a pointer
	// write failed after a commit.
	head    ID
	pointer string

	// adopted is the pending commit that LoadStaged loaded since a commit of
	// this history last persisted its canonical manifest ("" = none). A
	// dataset writer loads a staged copy at most once, because the copy
	// settles its settings check. While adopted is set, the container may
	// hold no canonical manifest, so every commit stages its manifest: a
	// commit abandoned on a pending one would otherwise leave no manifest of
	// its own or of its parent.
	adopted ID
}

// New returns an empty-memory history over store whose head pointer is the
// object at pointerPath. The path is a value, not a Kind method, so it
// cannot change during the life of the history. noun is what the kind
// calls its manifest in error messages, so a Volume failure still reads
// "volume manifest" after the protocol was shared.
func New[ID ~string, M any](store Store, kind Kind[ID, M], pointerPath, noun string, errs Errors) History[ID, M] {
	stager, _ := kind.(Stager[ID])
	attemptStager, _ := kind.(AttemptStager[ID])
	abortChecker, _ := kind.(AbortChecker[ID])
	return History[ID, M]{
		noun: noun, store: store, kind: kind, errs: errs,
		stager: stager, attemptStager: attemptStager, abortChecker: abortChecker, pointerPath: pointerPath,
	}
}

// -----------------------------------------------------------------------------
// Reading snapshots
// -----------------------------------------------------------------------------

// LoadAt decodes the manifest copy at path as snapshot id.
func (h *History[ID, M]) LoadAt(ctx context.Context, id ID, path string) (*Snapshot[ID, M], error) {
	rc, err := h.store.Get(ctx, path)
	if err != nil {
		return nil, err
	}
	defer func() { errs.DiscardClose(rc) }() // read-only stream
	m, err := h.kind.Decode(id, rc)
	if err != nil {
		return nil, err
	}
	return &Snapshot[ID, M]{ID: id, Manifest: m}, nil
}

// CompletePending completes the pending commit of snapshot id, a parent
// that ResolveParent loaded from its staged copy. It persists the
// canonical manifest from the staged copy, byte for byte, and then removes
// the copy, as the commit's own writer does (Advance). The writer of the
// commit, or another handle, may complete it concurrently, and the commit
// is complete all the same (putManifest). Every outcome is checked against
// the removal fence last: a removed history returns errs.Removed, and a
// manifest this call may have written into it is deleted. On success id is
// remembered as the head when the pointer still names it. A failed write
// matches ErrManifestUncertain.
func (h *History[ID, M]) CompletePending(ctx context.Context, id ID) error {
	if h.stager == nil {
		return fmt.Errorf("lode: %s %s has no staged copy: %w", h.noun, id, h.errs.NotFound)
	}
	pointed, err := h.ReadPointer(ctx)
	if err != nil && !errors.Is(err, h.errs.NotFound) {
		return err
	}
	canonical := h.kind.ManifestPath(id)
	cleanup, mayHavePersisted, err := h.persistPending(ctx, id, canonical)
	var attempted []string
	var putErr error
	if mayHavePersisted {
		attempted = []string{canonical}
		putErr = err
	} else if err != nil {
		// A failed load did not establish that the commit is complete.
		cleanup = stagedCleanup[ID]{}
	}
	if fenceErr := h.reconcilePublication(ctx, "after completing a commit", putErr, cleanup, mayHavePersisted, attempted); fenceErr != nil {
		return fenceErr
	}
	if err != nil {
		return err
	}
	if pointed == id {
		h.remember(id, string(id))
	}
	return nil
}

// persistPending persists the canonical manifest of snapshot id from its
// staged copy. It reports the staged copies to remove on completion and whether
// this call's Put may have stored the canonical manifest.
func (h *History[ID, M]) persistPending(ctx context.Context, id ID, canonical string) (stagedCleanup[ID], bool, error) {
	data, cleanup, committed, err := h.readStagedBytes(ctx, id)
	switch {
	case errors.Is(err, h.errs.NotFound):
		if _, err := h.Snapshot(ctx, id); err != nil {
			return stagedCleanup[ID]{}, false, fmt.Errorf("failed to load %s: %w", h.noun, err)
		}
		return stagedCleanup[ID]{}, false, nil
	case err != nil:
		return stagedCleanup[ID]{}, false, fmt.Errorf("failed to load staged %s: %w", h.noun, err)
	case committed:
		return cleanup, false, nil
	}
	mayHavePersisted, err := h.putManifest(ctx, canonical, data)
	if err != nil {
		return cleanup, mayHavePersisted, manifestUncertain{fmt.Errorf("failed to write %s: %w", h.noun, err)}
	}
	return cleanup, mayHavePersisted, nil
}

func (h *History[ID, M]) readStagedBytes(ctx context.Context, id ID) ([]byte, stagedCleanup[ID], bool, error) {
	if h.attemptStager != nil {
		data, count, committed, err := h.readAttemptStagedBytes(ctx, id)
		if !errors.Is(err, h.errs.NotFound) {
			return data, stagedCleanup[ID]{id: id, attempts: count}, committed, err
		}
	}
	legacy := h.stager.StagedPath(id)
	data, err := h.readAll(ctx, legacy)
	if err != nil {
		return nil, stagedCleanup[ID]{}, false, err
	}
	if _, decErr := h.kind.Decode(id, bytes.NewReader(data)); decErr != nil {
		return nil, stagedCleanup[ID]{}, false, decErr
	}
	return data, stagedCleanup[ID]{single: legacy}, false, nil
}

func (h *History[ID, M]) readAttemptStagedBytes(ctx context.Context, id ID) ([]byte, int, bool, error) {
	var latest []byte
	count := 0
	for i := range maxStagedAttempts + 1 {
		data, readErr := h.readAll(ctx, h.attemptStager.StagedAttemptPath(id, i))
		if errors.Is(readErr, h.errs.NotFound) {
			break
		}
		if readErr != nil {
			return nil, 0, false, readErr
		}
		if _, decErr := h.kind.Decode(id, bytes.NewReader(data)); decErr != nil {
			return nil, 0, false, decErr
		}
		if i == maxStagedAttempts {
			return nil, 0, false, fmt.Errorf("lode: staged %s %s exceeds maximum attempt limit (%d)", h.noun, id, maxStagedAttempts)
		}
		latest = data
		count = i + 1
	}
	if count == 0 {
		return nil, 0, false, h.errs.NotFound
	}
	if _, cErr := h.Snapshot(ctx, id); cErr == nil {
		return nil, count, true, nil
	} else if !errors.Is(cErr, h.errs.NotFound) {
		return nil, 0, false, cErr
	}
	return latest, count, false, nil
}

// CheckLive reads the removal fence. A history without a pointer can still
// contain committed snapshots from before pointers existed.
func (h *History[ID, M]) CheckLive(ctx context.Context) error {
	if h.errs.Removed == nil {
		return nil
	}
	_, err := h.ReadPointer(ctx)
	if errors.Is(err, h.errs.NotFound) {
		return nil
	}
	return err
}

// checkRemoval is errs.Removed when the pointer now holds the removal
// marker, nil when it holds anything else or is absent, and the read's
// error when the pointer cannot be read: the removal may then be the
// reason (CONTRACT_CORE §Head Pointer).
func (h *History[ID, M]) checkRemoval(ctx context.Context, phase string) error {
	if h.errs.Removed == nil {
		return nil
	}
	_, err := h.ReadPointer(ctx)
	switch {
	case err == nil, errors.Is(err, h.errs.NotFound):
		return nil
	case errors.Is(err, h.errs.Removed):
		h.Forget()
		return err
	default:
		return fmt.Errorf("failed to resolve head %s: %w", phase, err)
	}
}

// putManifest persists data at path, the canonical manifest of a pending
// commit. A snapshot ID carries a random nonce, so the only writers of that
// path are the commit's own writer and the handles that complete it, and
// each writes the staged copy's bytes. A Put refused with errs.PathExists
// therefore finds the commit complete without a read. The path belongs to
// another writer (CONTRACT_STORAGE §Put). Other write errors can leave this
// call's manifest persisted.
func (h *History[ID, M]) putManifest(ctx context.Context, path string, data []byte) (bool, error) {
	err := h.store.Put(ctx, path, bytes.NewReader(data))
	if h.errs.PathExists != nil && errors.Is(err, h.errs.PathExists) {
		return false, nil
	}
	return true, err
}

// readAll reads the object at path whole.
func (h *History[ID, M]) readAll(ctx context.Context, path string) ([]byte, error) {
	rc, err := h.store.Get(ctx, path)
	if err != nil {
		return nil, err
	}
	defer func() { errs.DiscardClose(rc) }() // read-only stream
	return io.ReadAll(rc)
}

// Snapshot loads a snapshot by ID from its canonical manifest.
func (h *History[ID, M]) Snapshot(ctx context.Context, id ID) (*Snapshot[ID, M], error) {
	return h.LoadAt(ctx, id, h.kind.ManifestPath(id))
}

// manifests lists every manifest path with the snapshot ID it names, one
// entry per snapshot, in no particular order. A snapshot may have several
// manifest copies (canonical plus one per partition); all are kept, the
// lexicographically smallest first, so the same storage state always loads
// the same copy and a copy deleted after the listing falls back to another.
// One pass, no sort: a dataset prefix covers every data file too,
// and CONTRACT_COMPLEXITY bounds degraded Latest/Snapshot at O(N) in listed
// keys. Snapshots orders the entries itself, within its own S log S bound.
func (h *History[ID, M]) manifests(ctx context.Context) ([]manifestEntry[ID], error) {
	prefix := h.kind.SnapshotsPrefix()
	if ck, ok := h.kind.(CanonicalKind); ok {
		cPrefix, useCanonical, err := ck.CanonicalSnapshotsPrefix(ctx)
		if err != nil {
			return nil, fmt.Errorf("failed to list snapshots: %w", err)
		}
		if useCanonical {
			prefix = cPrefix
		}
	}
	paths, err := h.store.List(ctx, prefix)
	if err != nil {
		return nil, fmt.Errorf("failed to list snapshots: %w", err)
	}
	byID := make(map[ID][]string)
	for _, p := range paths {
		if id, ok := h.kind.ParseManifest(p); ok {
			byID[id] = smallestFirst(append(byID[id], p))
		}
	}
	out := make([]manifestEntry[ID], 0, len(byID))
	for id, copies := range byID {
		out = append(out, manifestEntry[ID]{id, copies})
	}
	return out, nil
}

// smallestFirst moves the last path to the front when it is the smallest,
// so the front is always the minimum without sorting the rest.
func smallestFirst(paths []string) []string {
	if last := len(paths) - 1; paths[last] < paths[0] {
		paths[0], paths[last] = paths[last], paths[0]
	}
	return paths
}

// manifestEntry is one snapshot a listing found, with every manifest copy
// it showed, smallest path first.
type manifestEntry[ID ~string] struct {
	id    ID
	paths []string
}

// loadEntry loads the snapshot from the first of its listed copies that is
// still present. errs.NotFound means an expiry removed every copy after the
// listing, which enumeration skips rather than reports
// (CONTRACT_RETENTION §Lineage).
func (h *History[ID, M]) loadEntry(ctx context.Context, e manifestEntry[ID]) (*Snapshot[ID, M], error) {
	for _, p := range e.paths {
		s, err := h.LoadAt(ctx, e.id, p)
		if !errors.Is(err, h.errs.NotFound) {
			return s, err
		}
	}
	return nil, fmt.Errorf("lode: snapshot %s: every listed manifest is gone: %w", e.id, h.errs.NotFound)
}

// Snapshots loads every snapshot, ordered by ID so that callers sorting on
// a manifest field get a deterministic tie-break.
func (h *History[ID, M]) Snapshots(ctx context.Context) ([]*Snapshot[ID, M], error) {
	if err := h.CheckLive(ctx); err != nil {
		return nil, err
	}
	entries, err := h.manifests(ctx)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(entries, func(a, b manifestEntry[ID]) int { return strings.Compare(string(a.id), string(b.id)) })
	out := make([]*Snapshot[ID, M], 0, len(entries))
	for _, e := range entries {
		// A manifest an expiry deleted after the listing is skipped, not
		// reported (CONTRACT_RETENTION §Lineage).
		s, err := h.loadSnapshotEntry(ctx, e)
		if errors.Is(err, h.errs.NotFound) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("failed to load snapshot %s: %w", e.id, err)
		}
		out = append(out, s)
	}
	return out, nil
}

func (h *History[ID, M]) loadSnapshotEntry(ctx context.Context, e manifestEntry[ID]) (*Snapshot[ID, M], error) {
	if !slices.Contains(e.paths, h.kind.ManifestPath(e.id)) {
		return h.loadUnexpired(ctx, e)
	}
	return h.loadEntry(ctx, e)
}

// ListByCreation returns the container's public snapshots in creation order.
// Snapshots supplies snapshot-ID order as the tie breaker.
func ListByCreation[ID ~string, M, S any](ctx context.Context, h *History[ID, M], convert func(*Snapshot[ID, M]) *S, created func(*S) time.Time) ([]*S, error) {
	all, err := h.Snapshots(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]*S, len(all))
	for i, snap := range all {
		out[i] = convert(snap)
	}
	slices.SortStableFunc(out, func(a, b *S) int { return created(a).Compare(created(b)) })
	return out, nil
}

// Find locates a snapshot by scanning, for IDs whose canonical manifest is
// absent (pre-canonical layouts).
func (h *History[ID, M]) Find(ctx context.Context, id ID) (*Snapshot[ID, M], error) {
	entries, err := h.manifests(ctx)
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if e.id == id {
			return h.loadEntry(ctx, e)
		}
	}
	return nil, h.errs.NotFound
}

// scan finds the latest snapshot by listing: IDs begin with a nanosecond
// instant, so the lexicographically largest ID is the latest. A manifest
// expired after the listing is passed over for the next largest. Returns
// errs.NoSnapshots when the container is empty.
func (h *History[ID, M]) scan(ctx context.Context) (*Snapshot[ID, M], error) {
	entries, err := h.manifests(ctx)
	if err != nil {
		return nil, err
	}
	// A max-heap, not a sort: building it is O(N), the bound
	// CONTRACT_COMPLEXITY sets for the degraded path, and each manifest that
	// vanished mid-scan costs only O(log N) more.
	byNewest := newestFirst[ID](entries)
	heap.Init(&byNewest)
	for byNewest.Len() > 0 {
		e := heap.Pop(&byNewest).(manifestEntry[ID])
		s, err := h.loadUnexpired(ctx, e)
		if errors.Is(err, h.errs.NotFound) {
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("failed to load latest snapshot: %w", err)
		}
		return s, nil
	}
	return nil, h.errs.NoSnapshots
}

// loadUnexpired loads entry e unless retention expired it: an interrupted
// expiry can leave a partition copy of the newest snapshot, which must
// never become the head. A passed-over entry reads as errs.NotFound.
func (h *History[ID, M]) loadUnexpired(ctx context.Context, e manifestEntry[ID]) (*Snapshot[ID, M], error) {
	live, err := h.kind.NotExpired(ctx, e.id)
	if err != nil {
		return nil, err
	}
	if !live {
		return nil, fmt.Errorf("lode: snapshot %s is expired: %w", e.id, h.errs.NotFound)
	}
	return h.loadEntry(ctx, e)
}

// newestFirst is a max-heap of manifest entries by ID (container/heap).
type newestFirst[ID ~string] []manifestEntry[ID]

func (q newestFirst[ID]) Len() int           { return len(q) }
func (q newestFirst[ID]) Less(i, j int) bool { return q[i].id > q[j].id }
func (q newestFirst[ID]) Swap(i, j int)      { q[i], q[j] = q[j], q[i] }
func (q *newestFirst[ID]) Push(x any)        { *q = append(*q, x.(manifestEntry[ID])) }
func (q *newestFirst[ID]) Pop() any {
	old := *q
	e := old[len(old)-1]
	*q = old[:len(old)-1]
	return e
}

// -----------------------------------------------------------------------------
// The head pointer
// -----------------------------------------------------------------------------

// ReadPointer returns the ID the persisted pointer names, errs.NotFound when
// the pointer is absent or empty, and errs.Removed when it holds
// RemovedPointer and the container passed errs.Removed.
func (h *History[ID, M]) ReadPointer(ctx context.Context) (ID, error) {
	content, err := readPointer(ctx, h.store, h.pointerPath)
	if err != nil {
		return "", err
	}
	id := ID(strings.TrimSpace(content))
	if id == "" {
		return "", h.errs.NotFound
	}
	if h.errs.Removed != nil && id == RemovedPointer {
		return "", h.errs.Removed
	}
	return id, nil
}

// readPointer returns the pointer's content as stored.
func readPointer(ctx context.Context, store Store, pointerPath string) (string, error) {
	rc, err := store.Get(ctx, pointerPath)
	if err != nil {
		return "", fmt.Errorf("failed to read latest pointer: %w", err)
	}
	defer func() { errs.DiscardClose(rc) }() // read-only stream
	data, err := io.ReadAll(rc)
	if err != nil {
		return "", fmt.Errorf("lode: failed to read latest pointer: %w", err)
	}
	return string(data), nil
}

// Remove replaces the pointer at pointerPath with RemovedPointer through
// CompareAndSwap against the content it read, so a commit that races the
// removal fails its own swap and, on retry, reads the removal. It returns
// the content it replaced: "" when the pointer was absent, and
// RemovedPointer when the pointer already held it, in which case nothing
// is written. A conflict is retried as a commit's is, and
// errs.SnapshotConflict is returned once cfg's attempts are spent. The
// caller removes the history's other objects afterwards and never the
// pointer.
func Remove(ctx context.Context, store Store, pointerPath string, errs Errors, cfg *retry.Config) (string, error) {
	var lastErr error
	// n reaches cfg.MaxAttempts() and stops there: neither MaxAttempts()+1
	// nor n++ past it is computed, so the largest retry count neither
	// overflows into zero attempts nor into an endless loop.
	for n := 0; ; n++ {
		if n > 0 {
			if err := cfg.Backoff(ctx, n); err != nil {
				return "", err
			}
		}
		content, err := readPointer(ctx, store, pointerPath)
		if errors.Is(err, errs.NotFound) {
			content = "" // CompareAndSwap creates the pointer
		} else if err != nil {
			return "", err
		}
		previous := strings.TrimSpace(content)
		if previous == RemovedPointer {
			return previous, nil
		}
		err = store.CompareAndSwap(ctx, pointerPath, content, RemovedPointer)
		if err == nil {
			return previous, nil
		}
		if !errors.Is(err, errs.SnapshotConflict) {
			return "", fmt.Errorf("failed to replace latest pointer: %w", err)
		}
		lastErr = err
		if n >= cfg.MaxAttempts() {
			return "", lastErr
		}
	}
}

// CommittedHead returns the head retention must never remove: the snapshot
// the pointer names ("" for a history with no snapshot at all). known is a
// head an earlier call confirmed; a pointer still naming it costs no
// further call. A pointer naming a snapshot with no manifest is a commit in
// flight, whose parent the pointer no longer names: errs.HeadUncommitted.
func (h *History[ID, M]) CommittedHead(ctx context.Context, known ID) (ID, error) {
	id, err := h.ReadPointer(ctx)
	if errors.Is(err, h.errs.NotFound) {
		return "", h.pointerless(ctx)
	}
	if err != nil {
		return "", fmt.Errorf("failed to resolve head: %w", err)
	}
	if id == known {
		return id, nil
	}
	return id, h.ConfirmCommitted(ctx, id)
}

// PointedHead returns the snapshot the pointer names, whether its commit
// is complete or pending, without loading any manifest. It returns
// errs.NoSnapshots for a history with no snapshot, errs.Removed for a
// removed one, errs.HeadUncommitted when the pointer is absent while
// manifests exist, and an error when the pointer holds no snapshot ID.
func (h *History[ID, M]) PointedHead(ctx context.Context) (ID, error) {
	id, err := h.ReadPointer(ctx)
	if errors.Is(err, h.errs.NotFound) {
		if err := h.pointerless(ctx); err != nil {
			return "", err
		}
		return "", h.errs.NoSnapshots
	}
	if err != nil {
		return "", fmt.Errorf("failed to resolve head: %w", err)
	}
	if !IsGeneratedID(id) {
		return "", pointerNotSnapshotID{content: string(id)}
	}
	return id, nil
}

// ConfirmCommitted returns nil when snapshot id, read from the pointer, has
// a manifest, and errs.HeadUncommitted when it has none: the commit is
// pending, and the pointer no longer names its parent. A pointer that does
// not contain a snapshot ID is corrupt and is never confirmed.
func (h *History[ID, M]) ConfirmCommitted(ctx context.Context, id ID) error {
	// A corrupt pointer must not reach a path or stand for the head: Lode
	// writes only generated IDs there, which are path-safe.
	if !IsGeneratedID(id) {
		return pointerNotSnapshotID{content: string(id)}
	}
	committed, err := h.hasManifest(ctx, id)
	if err != nil {
		return fmt.Errorf("failed to resolve head: %w", err)
	}
	if !committed {
		return fmt.Errorf("lode: latest pointer names %s: %w", id, h.errs.HeadUncommitted)
	}
	return nil
}

// pointerless is nil for a history with no snapshot and errs.HeadUncommitted
// otherwise. Every commit writes the pointer, so it is missing beside a
// snapshot only in a history written before the pointer existed, after a
// hand edit, or after a failed Put in lode.SingleProcess's replacement. In none of these can the head be told safely: a
// clock that rolled back may have given the last commit a smaller ID.
func (h *History[ID, M]) pointerless(ctx context.Context) error {
	entries, err := h.manifests(ctx)
	if err != nil {
		return err
	}
	if len(entries) == 0 {
		return nil
	}
	return fmt.Errorf("lode: latest pointer is absent: %w", h.errs.HeadUncommitted)
}

// hasManifest reports whether snapshot id has any manifest: its canonical
// one (one Exists), or, for data written before canonical manifests, any
// listed copy (one List, only on that miss).
func (h *History[ID, M]) hasManifest(ctx context.Context, id ID) (bool, error) {
	exists, err := h.store.Exists(ctx, h.kind.ManifestPath(id))
	if err != nil || exists {
		return exists, err
	}
	if ck, ok := h.kind.(CanonicalKind); ok {
		canonicalAll, ckErr := ck.HasCanonicalAll(ctx)
		if ckErr != nil || canonicalAll {
			return false, ckErr
		}
	}
	entries, err := h.manifests(ctx)
	if err != nil {
		return false, err
	}
	return slices.ContainsFunc(entries, func(e manifestEntry[ID]) bool { return e.id == id }), nil
}

// writePointer persists id as the pointer through a CAS against expected,
// the pointer content the writer believes is current.
func (h *History[ID, M]) writePointer(ctx context.Context, expected string, id ID) error {
	return h.store.CompareAndSwap(ctx, h.pointerPath, expected, string(id))
}

// remember records id as the observed head and what the pointer now holds.
func (h *History[ID, M]) remember(id ID, pointer string) {
	h.head, h.pointer = id, pointer
}

// Forget drops the in-process memory so the next Resolve consults storage.
func (h *History[ID, M]) Forget() {
	h.head, h.pointer = "", ""
}

// Latest returns the head snapshot: through the pointer when it names a
// loadable snapshot, otherwise by scan. A failed read of the pointer or of
// its manifest is returned unless the store reports the object as not found;
// a scan in its place could return the head's parent (CONTRACT_CORE §Head
// Pointer). A missing pointer is then created
// from the scan result; an existing pointer is never replaced. A pointer that
// names a snapshot without a manifest may belong to a pending commit
// (Advance writes the pointer first), and replacing it would revert the head
// past that commit (CONTRACT_CORE §Head Pointer). The head is retained in
// memory only while the pointer is known to name it; otherwise the memory is
// discarded, so the next Resolve consults storage and adopts the pending
// commit as parent.
func (h *History[ID, M]) Latest(ctx context.Context) (*Snapshot[ID, M], error) {
	s, pointerMissing, err := h.resolveHead(ctx)
	if err != nil {
		return nil, err
	}
	if pointerMissing {
		h.createPointer(ctx, s.ID)
	}
	return s, nil
}

// Head is Latest for a reader that never writes: it resolves the head the
// same way but never creates a missing pointer (CONTRACT_CORE §Head
// Pointer), so it needs no CompareAndSwap.
func (h *History[ID, M]) Head(ctx context.Context) (*Snapshot[ID, M], error) {
	s, _, err := h.resolveHead(ctx)
	return s, err
}

// resolveHead resolves the head through the pointer, or by scan when the pointer
// names no loadable snapshot, and reports whether the pointer was missing.
func (h *History[ID, M]) resolveHead(ctx context.Context) (s *Snapshot[ID, M], pointerMissing bool, err error) {
	id, err := h.ReadPointer(ctx)
	pointerMissing = errors.Is(err, h.errs.NotFound)
	if err == nil {
		s, loadErr := h.Snapshot(ctx, id)
		if loadErr == nil {
			h.remember(id, string(id))
			return s, false, nil
		}
		if !errors.Is(loadErr, h.errs.NotFound) {
			err = fmt.Errorf("failed to load latest snapshot: %w", loadErr)
		} else if resolved, ok, pendErr := h.resolvePendingHead(ctx, id); pendErr != nil || ok {
			if pendErr != nil {
				h.Forget()
				return nil, false, pendErr
			}
			if resolved.ID == id {
				h.remember(id, string(id))
			} else {
				h.Forget()
			}
			return resolved, false, nil
		}
	}
	// The pointer confirms no loadable head, so the remembered head may be
	// stale; the next Resolve must consult storage.
	h.Forget()
	if err != nil && !pointerMissing {
		return nil, false, err
	}

	s, err = h.scan(ctx)
	if err != nil {
		return nil, false, err
	}
	return s, pointerMissing, nil
}

// HasCommitted reports whether the history contains at least one committed
// snapshot without scanning the container when the pointer is present.
func (h *History[ID, M]) HasCommitted(ctx context.Context) (bool, error) {
	id, err := h.ReadPointer(ctx)
	if err != nil && !errors.Is(err, h.errs.NotFound) {
		return false, err
	}
	if err == nil && IsGeneratedID(id) {
		ok, exErr := h.store.Exists(ctx, h.kind.ManifestPath(id))
		if exErr != nil {
			return false, fmt.Errorf("failed to resolve head: %w", exErr)
		}
		if ok {
			return true, nil
		}
	}
	_, _, headErr := h.resolveHead(ctx)
	if headErr == nil {
		return true, nil
	}
	if errors.Is(headErr, h.errs.NoSnapshots) {
		return false, nil
	}
	return false, headErr
}

func (h *History[ID, M]) resolvePendingHead(ctx context.Context, id ID) (*Snapshot[ID, M], bool, error) {
	if h.stager == nil || !IsGeneratedID(id) {
		return nil, false, nil
	}
	cur := id
	for range maxPendingAncestors {
		staged, err := h.PeekStaged(ctx, cur)
		if err == nil {
			if !staged.Pending {
				return staged, true, nil
			}
			parent := h.kind.ParentID(staged.Manifest)
			if parent == "" {
				return nil, false, h.errs.NoSnapshots
			}
			committed, cErr := h.Snapshot(ctx, parent)
			if cErr == nil {
				return committed, true, nil
			}
			if !errors.Is(cErr, h.errs.NotFound) {
				return nil, false, fmt.Errorf("failed to load latest snapshot: %w", cErr)
			}
			cur = parent
			continue
		}
		if !errors.Is(err, h.errs.NotFound) {
			return nil, false, fmt.Errorf("failed to load staged %s: %w", h.noun, err)
		}
		// Staged copy is absent: check whether the commit completed concurrently.
		committed, cErr := h.Snapshot(ctx, cur)
		if cErr == nil {
			return committed, true, nil
		}
		if !errors.Is(cErr, h.errs.NotFound) {
			return nil, false, fmt.Errorf("failed to load latest snapshot: %w", cErr)
		}
		return nil, false, nil
	}
	return nil, false, fmt.Errorf("lode: pending ancestry from %s exceeds %d hops: %w", id, maxPendingAncestors, h.errs.HeadUncommitted)
}

// createPointer creates a missing pointer naming head, the scan's result.
// Best-effort: a conflict means a concurrent commit created it first, and
// any other failure leaves the next Latest to scan again.
func (h *History[ID, M]) createPointer(ctx context.Context, head ID) {
	if h.writePointer(ctx, "", head) == nil {
		h.remember(head, string(head))
	}
}

// Resolve returns the ID a new commit parents on ("" for the first) and the
// pointer content a CAS advance must expect. Order: the in-process memory
// (authoritative within one writer), then the pointer (one Get on cold
// start), then scan. The snapshot that the pointer names is the parent even
// before its manifest is persisted: Advance writes the pointer first, so the
// snapshot may belong to a pending commit, and adopting any other parent
// would fork the history (CONTRACT_CORE §Head Pointer).
func (h *History[ID, M]) Resolve(ctx context.Context) (parent ID, expected string, err error) {
	id, _, expected, err := h.resolve(ctx)
	return id, expected, err
}

// ResolveParent is Resolve for containers whose commit needs the parent's
// manifest (a Volume merges its blocks): the parent is loaded, never
// re-fetched, and a remembered head whose manifest is gone is forgotten so
// storage is consulted instead. parent is nil for the first commit. A
// pointer that names a snapshot without a persisted manifest yields its
// staged copy (stagedParent).
func (h *History[ID, M]) ResolveParent(ctx context.Context) (parent *Snapshot[ID, M], expected string, err error) {
	for {
		fromMemory := h.head != ""
		id, scanned, expected, err := h.resolve(ctx)
		if err != nil || id == "" || scanned != nil {
			return scanned, expected, err
		}
		parent, err := h.Snapshot(ctx, id)
		switch {
		case err == nil:
			return parent, expected, nil
		case !errors.Is(err, h.errs.NotFound) && fromMemory:
			return nil, "", fmt.Errorf("failed to load parent snapshot: %w", err)
		case !errors.Is(err, h.errs.NotFound):
			return nil, "", fmt.Errorf("failed to load snapshot: %w", err)
		case !fromMemory:
			return h.stagedParent(ctx, id, expected)
		}
		h.Forget() // the remembered head is gone; consult storage
	}
}

// stagedParent loads snapshot id, which the pointer names but whose
// canonical manifest is absent, from the staged copy its commit persisted
// before advancing the pointer: the commit is pending, or abandoned by a
// writer that terminated. A staged copy that is absent too was removed after
// the canonical manifest was persisted, which is read again; without either
// (a commit staged nothing, or the pointer was edited by hand) the parent's
// blocks cannot be merged, so the commit conflicts and retries as after any
// other conflict.
func (h *History[ID, M]) stagedParent(ctx context.Context, id ID, expected string) (*Snapshot[ID, M], string, error) {
	if h.stager == nil {
		return nil, "", h.unmerged(id)
	}
	staged, err := h.PeekStaged(ctx, id)
	if err == nil {
		return staged, expected, nil
	}
	if !errors.Is(err, h.errs.NotFound) {
		return nil, "", fmt.Errorf("failed to load staged snapshot: %w", err)
	}
	canonical, err := h.Snapshot(ctx, id)
	if errors.Is(err, h.errs.NotFound) {
		return nil, "", h.unmerged(id)
	}
	if err != nil {
		return nil, "", fmt.Errorf("failed to load snapshot: %w", err)
	}
	return canonical, expected, nil
}

// unmerged is the conflict for a parent whose manifest no copy holds.
func (h *History[ID, M]) unmerged(id ID) error {
	return fmt.Errorf("lode: latest pointer names %s, whose manifest has not been persisted: %w", id, h.errs.SnapshotConflict)
}

// resolve walks memory → pointer → scan. scanned is the snapshot the scan
// loaded, nil on the memory and pointer paths, which load nothing. A
// pointer that does not contain a snapshot ID (a manual edit) cannot name
// a commit, so the scan determines the parent; the pointer's content remains
// the value that CAS must expect. A failed pointer read other than not-found
// is returned, because the scan may select the head's parent.
func (h *History[ID, M]) resolve(ctx context.Context) (id ID, scanned *Snapshot[ID, M], expected string, err error) {
	if h.head != "" {
		return h.head, nil, h.pointer, nil
	}

	var observed string
	pointed, err := h.ReadPointer(ctx)
	if err != nil && !errors.Is(err, h.errs.NotFound) {
		return "", nil, "", err
	}
	if err == nil {
		if IsGeneratedID(pointed) {
			return pointed, nil, string(pointed), nil
		}
		observed = string(pointed)
	}

	s, err := h.scan(ctx)
	if errors.Is(err, h.errs.NoSnapshots) {
		return "", nil, observed, nil
	}
	if err != nil {
		return "", nil, "", fmt.Errorf("failed to get latest snapshot: %w", err)
	}
	return s.ID, s, observed, nil
}

// ErrManifestUncertain marks a commit whose pointer or manifests may have
// reached storage. Retrying the same ID or deleting its data could corrupt
// a snapshot already present in the history.
var ErrManifestUncertain = errors.New("the commit's manifest may have been persisted")

// manifestUncertain wraps a manifest write failure so that it matches
// ErrManifestUncertain without changing its message.
type manifestUncertain struct{ err error }

func (e manifestUncertain) Error() string        { return e.err.Error() }
func (e manifestUncertain) Unwrap() error        { return e.err }
func (e manifestUncertain) Is(target error) bool { return target == ErrManifestUncertain }

// ErrPointerNotSnapshotID marks a head pointer whose content is not a
// snapshot ID: a hand edit or a corrupt object, which can never name the
// head. Errors carrying it keep the message that names the content.
var ErrPointerNotSnapshotID = errors.New("latest pointer holds no snapshot ID")

// pointerNotSnapshotID is the error for a pointer that holds content, which
// matches ErrPointerNotSnapshotID.
type pointerNotSnapshotID struct{ content string }

func (e pointerNotSnapshotID) Error() string {
	return fmt.Sprintf("lode: latest pointer holds %q, which is not a snapshot ID", e.content)
}
func (e pointerNotSnapshotID) Is(target error) bool { return target == ErrPointerNotSnapshotID }

// Advance commits a snapshot: the staged copy when the kind stages, the
// pointer (CAS against expected), then every manifest path, then the removal
// of the staged copy. The pointer precedes the manifests so a crash between
// them leaves a pending commit that the next commit adopts as its parent
// (CONTRACT_CORE §Head Pointer), never a committed manifest the pointer
// skips; the staged copy precedes the pointer so that parent can be loaded
// (stagedParent). A failure after the pointer advanced matches
// ErrManifestUncertain. A commit confirmed beneath a descendant leaves the
// remembered head empty so the next writer resolves the current head.
func (h *History[ID, M]) Advance(ctx context.Context, expected string, id ID, manifest *M, paths []string) error {
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return fmt.Errorf("lode: failed to marshal %s: %w", h.noun, err)
	}
	staged, cleanup, err := h.stagedTarget(id, expected)
	if err != nil {
		return err
	}
	stagedWrote, err := h.stage(ctx, id, staged, data)
	if err != nil {
		return fmt.Errorf("failed to stage %s: %w", h.noun, err)
	}
	cleanupStaged := stagedWrote || h.stagedWrote
	if abortErr := h.checkNotAborted(ctx, id, cleanup, cleanupStaged); abortErr != nil {
		return abortErr
	}
	head, err := h.advancePointer(ctx, expected, id, cleanup, cleanupStaged)
	if err != nil {
		return err
	}
	h.stagedID = ""
	h.stagedCount = 0
	h.stagedWrote = false
	attempted, putErr := h.publishManifests(ctx, id, expected, data, paths)
	if fenceErr := h.reconcilePublication(ctx, "after writing "+h.noun, putErr, cleanup, cleanupStaged, paths[:attempted]); fenceErr != nil {
		if errors.Is(fenceErr, h.errs.Removed) {
			return fenceErr
		}
		h.Forget()
		if putErr != nil {
			return putErr
		}
		return manifestUncertain{fenceErr}
	}
	if putErr != nil {
		return putErr
	}
	if head == id {
		h.remember(id, string(id))
	}
	return nil
}

func (h *History[ID, M]) checkNotAborted(ctx context.Context, id ID, cleanup stagedCleanup[ID], cleanupStaged bool) error {
	if h.abortChecker == nil {
		return nil
	}
	if err := h.abortChecker.CheckNotAborted(ctx, id); err != nil {
		if cleanupStaged {
			h.unstagePublished(ctx, cleanup)
		}
		h.stagedID = ""
		h.stagedCount = 0
		h.stagedWrote = false
		return err
	}
	return nil
}

func (h *History[ID, M]) publishManifests(ctx context.Context, id ID, expected string, data []byte, paths []string) (int, error) {
	for i, p := range paths {
		if err := h.publishManifestObject(ctx, p, data); err != nil {
			// The pointer now names id, so the remembered head and pointer
			// are stale: the next Resolve consults storage and adopts id.
			h.Forget()
			// The failed Put may have reached storage before returning.
			return i + 1, manifestUncertain{fmt.Errorf("failed to write %s: %w", h.noun, err)}
		}
		if h.adopted != "" && p == h.kind.ManifestPath(id) {
			h.releaseAdopted(ctx, expected)
		}
	}
	return len(paths), nil
}

func (h *History[ID, M]) publishManifestObject(ctx context.Context, path string, data []byte) error {
	err := h.store.Put(ctx, path, bytes.NewReader(data))
	if err != nil && h.errs.PathExists != nil && errors.Is(err, h.errs.PathExists) {
		existing, readErr := h.readAll(ctx, path)
		if readErr != nil {
			return readErr
		}
		if bytes.Equal(existing, data) {
			return nil
		}
	}
	return err
}

// reconcilePublication checks the removal fence and removes staged copies
// after successful publication. Once observed, the permanent fence is enough
// to authorize deleting any manifests that the attempt may have persisted.
func (h *History[ID, M]) reconcilePublication(ctx context.Context, phase string, putErr error, staged stagedCleanup[ID], cleanupStaged bool, attempted []string) error {
	var fenceErr error
	if putErr == nil && (ctx.Err() == nil || h.errs.Removed == nil) {
		fenceErr = h.checkRemoval(ctx, phase)
		if fenceErr == nil {
			h.unstagePublished(ctx, staged)
			return nil
		}
		if !errors.Is(fenceErr, h.errs.Removed) && ctx.Err() == nil {
			return fenceErr
		}
	}
	if h.errs.Removed == nil {
		return nil
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), removalCleanupTimeout)
	defer cancel()
	if !errors.Is(fenceErr, h.errs.Removed) {
		fenceErr = h.checkRemoval(cleanupCtx, phase)
	}
	if errors.Is(fenceErr, h.errs.Removed) {
		return errors.Join(fenceErr, putErr, h.cleanupRemoved(cleanupCtx, staged, cleanupStaged, attempted))
	}
	if fenceErr == nil && putErr == nil {
		h.deleteCleanup(cleanupCtx, staged)
	}
	return fenceErr
}

func (h *History[ID, M]) cleanupRemoved(ctx context.Context, staged stagedCleanup[ID], stagedWrote bool, attempted []string) error {
	var errs []error
	for _, p := range attempted {
		if err := h.store.Delete(ctx, p); err != nil && !errors.Is(err, h.errs.NotFound) {
			errs = append(errs, fmt.Errorf("failed to delete %s %s after removal: %w", h.noun, p, err))
		}
	}
	if stagedWrote {
		for i := staged.attempts - 1; i >= 0; i-- {
			s := h.attemptStager.StagedAttemptPath(staged.id, i)
			if err := h.store.Delete(ctx, s); err != nil && !errors.Is(err, h.errs.NotFound) {
				errs = append(errs, fmt.Errorf("failed to delete staged %s %s after removal: %w", h.noun, s, err))
			}
		}
		if staged.single != "" {
			if err := h.store.Delete(ctx, staged.single); err != nil && !errors.Is(err, h.errs.NotFound) {
				errs = append(errs, fmt.Errorf("failed to delete staged %s %s after removal: %w", h.noun, staged.single, err))
			}
		}
	}
	return errors.Join(errs...)
}

// releaseAdopted removes the staged copy of the pending commit that this
// history adopted, once a commit of it has persisted its canonical
// manifest, which records what the copy recorded. The copy of the
// commit's parent (expected) is removed too: a retry may parent on a
// pending commit that this history never loaded. Best-effort: a copy that
// remains is never listed as a snapshot.
func (h *History[ID, M]) releaseAdopted(ctx context.Context, expected string) {
	h.deleteStagedOf(ctx, h.adopted)
	if parent := ID(expected); IsGeneratedID(parent) && parent != h.adopted {
		h.deleteStagedOf(ctx, parent)
	}
	h.adopted = ""
}

func (h *History[ID, M]) deleteStagedOf(ctx context.Context, id ID) {
	if h.attemptStager != nil {
		count := 0
		for i := range maxStagedAttempts {
			ok, err := h.store.Exists(ctx, h.attemptStager.StagedAttemptPath(id, i))
			if err != nil || !ok {
				break
			}
			count = i + 1
		}
		for i := count - 1; i >= 0; i-- {
			h.unstage(ctx, h.attemptStager.StagedAttemptPath(id, i))
		}
	}
	errs.IgnoreError(h.store.Delete(ctx, h.stager.StagedPath(id)))
}

// stagedTarget is the staged copy path of snapshot id's manifest and its
// cleanup descriptor, or empty when the kind does not stage a commit that
// expects the given pointer content and this history has adopted no pending
// commit (adopted).
func (h *History[ID, M]) stagedTarget(id ID, expected string) (string, stagedCleanup[ID], error) {
	if h.stager == nil || (h.adopted == "" && !h.stager.StagesCommit(expected)) {
		return "", stagedCleanup[ID]{}, nil
	}
	if h.attemptStager != nil {
		if h.attempt >= maxStagedAttempts {
			return "", stagedCleanup[ID]{}, fmt.Errorf("lode: %s %s exceeded maximum staged attempts (%d)", h.noun, id, maxStagedAttempts)
		}
		return h.attemptStager.StagedAttemptPath(id, h.attempt), stagedCleanup[ID]{id: id, attempts: h.attempt + 1}, nil
	}
	p := h.stager.StagedPath(id)
	return p, stagedCleanup[ID]{single: p}, nil
}

// PeekStaged loads snapshot id from its staged copy without recording it as
// adopted. errs.NotFound when the kind stages nothing or no staged copy exists.
func (h *History[ID, M]) PeekStaged(ctx context.Context, id ID) (*Snapshot[ID, M], error) {
	if h.stager == nil {
		return nil, h.errs.NotFound
	}
	if h.attemptStager != nil {
		s, err := h.loadAttemptStaged(ctx, id)
		if !errors.Is(err, h.errs.NotFound) {
			return s, err
		}
	}
	s, err := h.LoadAt(ctx, id, h.stager.StagedPath(id))
	if err == nil {
		s.Pending = true
	}
	return s, err
}

func (h *History[ID, M]) loadAttemptStaged(ctx context.Context, id ID) (*Snapshot[ID, M], error) {
	var latest *Snapshot[ID, M]
	for i := range maxStagedAttempts + 1 {
		s, loadErr := h.LoadAt(ctx, id, h.attemptStager.StagedAttemptPath(id, i))
		if errors.Is(loadErr, h.errs.NotFound) {
			break
		}
		if loadErr != nil {
			return nil, loadErr
		}
		if i == maxStagedAttempts {
			return nil, fmt.Errorf("lode: staged %s %s exceeds maximum attempt limit (%d)", h.noun, id, maxStagedAttempts)
		}
		s.Pending = true
		latest = s
	}
	if latest == nil {
		return nil, h.errs.NotFound
	}
	if err := h.checkRemoval(ctx, "while loading staged "+h.noun); err != nil {
		return nil, err
	}
	if committed, cErr := h.Snapshot(ctx, id); cErr == nil {
		return committed, nil
	} else if !errors.Is(cErr, h.errs.NotFound) {
		return nil, cErr
	}
	return latest, nil
}

// LoadStaged loads snapshot id from its staged copy. errs.NotFound when the
// kind stages nothing or no staged copy exists. A copy that loads belongs
// to a pending commit, which this history adopts: it stages its commits
// until one of them persists its canonical manifest, which then removes
// the copy (releaseAdopted).
func (h *History[ID, M]) LoadStaged(ctx context.Context, id ID) (*Snapshot[ID, M], error) {
	s, err := h.PeekStaged(ctx, id)
	if err == nil && s.Pending {
		h.adopted = id
	}
	return s, err
}

// Newest returns the snapshot with the largest ID that has an unexpired
// manifest, by scan, without reading or creating the pointer. errs.NoSnapshots
// when there is none.
func (h *History[ID, M]) Newest(ctx context.Context) (*Snapshot[ID, M], error) {
	return h.scan(ctx)
}

// stage persists the staged copy at staged, when the kind stages. A copy
// that exists already belongs to an earlier attempt at the same path and is
// kept without overwriting.
func (h *History[ID, M]) stage(ctx context.Context, id ID, staged string, data []byte) (bool, error) {
	if staged == "" {
		return false, nil
	}
	err := h.store.Put(ctx, staged, bytes.NewReader(data))
	if h.errs.PathExists != nil && errors.Is(err, h.errs.PathExists) {
		if h.inLoop && h.attemptStager != nil {
			h.stagedID = id
			h.stagedCount = max(h.stagedCount, h.attempt+1)
		}
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if h.inLoop && h.attemptStager != nil {
		h.stagedID = id
		h.stagedCount = max(h.stagedCount, h.attempt+1)
		h.stagedWrote = true
	}
	return true, nil
}

// unstagePublished allows staged cleanup to finish, within a limit, even if
// the caller cancels after a fence check.
func (h *History[ID, M]) unstagePublished(ctx context.Context, staged stagedCleanup[ID]) {
	if staged.empty() {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), removalCleanupTimeout)
	defer cancel()
	h.deleteCleanup(cleanupCtx, staged)
}

func (h *History[ID, M]) deleteCleanup(ctx context.Context, staged stagedCleanup[ID]) {
	for i := staged.attempts - 1; i >= 0; i-- {
		h.unstage(ctx, h.attemptStager.StagedAttemptPath(staged.id, i))
	}
	if staged.single != "" {
		h.unstage(ctx, staged.single)
	}
}

// unstage removes a staged copy whose contents are dispensable.
// Best-effort: a copy that remains is never listed.
func (h *History[ID, M]) unstage(ctx context.Context, staged string) {
	if staged != "" {
		errs.IgnoreError(h.store.Delete(ctx, staged))
	}
}

// advancePointer returns the observed head. A descendant proves that the CAS
// took effect even after another writer advanced the pointer again.
func (h *History[ID, M]) advancePointer(ctx context.Context, expected string, id ID, cleanup stagedCleanup[ID], stagedWrote bool) (ID, error) {
	writeErr := h.writePointer(ctx, expected, id)
	if writeErr == nil {
		return id, nil
	}
	h.Forget()
	head, err := h.ReadPointer(ctx)
	if h.errs.Removed != nil && errors.Is(err, h.errs.Removed) {
		if stagedWrote {
			h.unstagePublished(ctx, cleanup)
		}
		h.stagedCount = 0
		return "", err
	}
	if err == nil {
		var applied bool
		applied, err = h.containsAttempt(ctx, head, id, ID(expected))
		if applied {
			return head, nil
		}
		// The fence can have arrived while the walk waited for an ancestor.
		if errors.Is(err, h.errs.NotFound) {
			fenceErr := h.checkRemoval(ctx, "after a lost pointer update")
			if h.errs.Removed != nil && errors.Is(fenceErr, h.errs.Removed) {
				if stagedWrote {
					h.unstagePublished(ctx, cleanup)
				}
				h.stagedCount = 0
				return "", fenceErr
			}
			err = errors.Join(err, fenceErr)
		}
	} else if errors.Is(err, h.errs.NotFound) && expected == "" {
		// A missing pointer still matches the first commit's precondition.
		err = nil
	}
	if err != nil {
		return "", manifestUncertain{fmt.Errorf("failed to reconcile latest pointer: %w", errors.Join(writeErr, err))}
	}
	if !h.inLoop || h.attemptStager == nil {
		h.deleteCleanup(ctx, cleanup)
	}
	return "", fmt.Errorf("failed to update latest pointer: %w", writeErr)
}

// pendingWait is the deadline of one walk's waits for ancestors that have no
// manifest yet, and of the reads it repeats for them.
const pendingWait = 2 * time.Second

// pendingBackoff is the delay before read n of a missing ancestor.
func pendingBackoff(n int) time.Duration {
	return min(10*time.Millisecond<<min(n, 5), 250*time.Millisecond)
}

// awaitAncestor reads ancestor id again until deadline or the end of ctx. A
// writer that won the CAS persists its manifest only after the
// pointer, so the chain below a live winner is incomplete for a moment. An
// expired ancestor never returns, so it ends the wait at once. It
// returns the last gap with every other cause, and adds none for the deadline.
func (h *History[ID, M]) awaitAncestor(ctx context.Context, deadline time.Time, id ID, missing error) (*Snapshot[ID, M], error) {
	waitCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	live, err := h.kind.NotExpired(waitCtx, id)
	if err == nil && !live {
		return nil, missing
	}
	var s *Snapshot[ID, M]
	for n := 0; err == nil; n++ {
		select {
		case <-waitCtx.Done():
			return nil, errors.Join(missing, ctx.Err())
		case <-time.After(pendingBackoff(n)):
		}
		if s, err = h.ancestor(waitCtx, id); err == nil {
			return s, nil
		}
		if errors.Is(err, h.errs.NotFound) {
			missing, err = err, nil
		}
	}
	return nil, errors.Join(missing, err, ctx.Err())
}

// containsAttempt follows persisted parent links to the attempted ID,
// its expected predecessor, or the root. A gap or cycle leaves the outcome
// uncertain. Each kind identifies the copies that reliably record its parent.
func (h *History[ID, M]) containsAttempt(ctx context.Context, head, attempt, expected ID) (bool, error) {
	seen := make(map[ID]struct{})
	var deadline time.Time // of every wait for a missing ancestor
	for id := head; id != expected && id != ""; {
		if id == attempt {
			return true, nil
		}
		if !IsGeneratedID(id) {
			return false, pointerNotSnapshotID{content: string(id)}
		}
		if _, repeated := seen[id]; repeated {
			return false, fmt.Errorf("lode: snapshot ancestry repeats %s", id)
		}
		seen[id] = struct{}{}
		if err := ctx.Err(); err != nil {
			return false, err
		}
		snapshot, err := h.ancestor(ctx, id)
		if errors.Is(err, h.errs.NotFound) {
			if deadline.IsZero() {
				deadline = time.Now().Add(pendingWait)
			}
			snapshot, err = h.awaitAncestor(ctx, deadline, id, err)
		}
		if err != nil {
			return false, fmt.Errorf("failed to read ancestor %s: %w", id, err)
		}
		id = h.kind.ParentID(snapshot.Manifest)
	}
	return false, nil
}

func (h *History[ID, M]) ancestor(ctx context.Context, id ID) (*Snapshot[ID, M], error) {
	s, err := h.Snapshot(ctx, id)
	if errors.Is(err, h.errs.NotFound) {
		if path := h.kind.AlternateAncestorPath(id); path != "" {
			if alt, altErr := h.LoadAt(ctx, id, path); !errors.Is(altErr, h.errs.NotFound) {
				return alt, altErr
			}
		}
		if h.stager != nil {
			return h.PeekStaged(ctx, id)
		}
	}
	return s, err
}

// Refresh re-reads the head from storage between commit attempts so a retry
// parents on what a concurrent writer committed. An empty history is not an
// error here.
func (h *History[ID, M]) Refresh(ctx context.Context) error {
	if _, err := h.Latest(ctx); err != nil && !errors.Is(err, h.errs.NoSnapshots) {
		return err
	}
	return nil
}

// CommitLoop runs attempt until it succeeds or fails with anything other than
// errs.SnapshotConflict, backing off and refreshing the head between attempts.
// With maxAttempts 0 the attempt runs exactly once.
func (h *History[ID, M]) CommitLoop(ctx context.Context, cfg *retry.Config, attempt func() error) error {
	h.inLoop = true
	h.attempt = 0
	h.stagedID = ""
	h.stagedCount = 0
	h.stagedWrote = false
	var lastErr error
	for n := 0; ; n++ {
		h.attempt = n
		if n > 0 {
			if err := cfg.Backoff(ctx, n); err != nil { //nolint:errjoin // reason: a canceled backoff must stop the retry before the head is read again
				h.finishLoop(ctx, err)
				return err
			}
			if err := h.Refresh(ctx); err != nil { //nolint:errjoin // reason: the next attempt depends on the refreshed head
				h.finishLoop(ctx, err)
				return err
			}
		}
		err := attempt()
		if err == nil {
			h.finishLoop(ctx, nil)
			return nil
		}
		if errors.Is(err, ErrManifestUncertain) || !errors.Is(err, h.errs.SnapshotConflict) {
			h.finishLoop(ctx, err)
			return err
		}
		if err := h.checkRemoval(ctx, "after a conflict"); err != nil {
			h.finishLoop(ctx, err)
			return err
		}
		lastErr = err
		if n >= cfg.MaxAttempts() {
			h.finishLoop(ctx, lastErr)
			return lastErr
		}
	}
}

func (h *History[ID, M]) finishLoop(ctx context.Context, err error) {
	if err != nil && !errors.Is(err, ErrManifestUncertain) && h.stagedCount > 0 && h.attemptStager != nil {
		h.unstagePublished(ctx, stagedCleanup[ID]{id: h.stagedID, attempts: h.stagedCount})
	}
	h.inLoop = false
	h.attempt = 0
	h.stagedID = ""
	h.stagedCount = 0
	h.stagedWrote = false
}
