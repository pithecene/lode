package maintain_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/pithecene/lode/internal/datasetlayout"
	"github.com/pithecene/lode/internal/partref"
	"github.com/pithecene/lode/internal/testutil"
	"github.com/pithecene/lode/lode"
	"github.com/pithecene/lode/lode/inspect"
	"github.com/pithecene/lode/lode/maintain"
)

// restartSpec is a legacy Hive dataset with historical partition-only
// manifests (format 1.0.0, no canonical manifest), legacy multi-partition
// snapshots, retained partition copies, tombstones, an orphan, and a staged
// attempt. buildRestartFixture adds a current-format multi-partition snapshot
// with its references, so every publication boundary of a migration has work.
var restartSpec = budgetSpec{Snapshots: 12, Partitions: 2, PreCanonEach: 3, CopyEach: 4, ExpireEach: 5, Orphans: 1, Staged: 1}

func buildRestartFixture(t *testing.T) budgetFixture {
	t.Helper()
	fx := buildBudgetFixture(t, restartSpec)
	ds, err := lode.Open(lode.Use(fx.store)).Records(t.Context(), budgetDataset, lode.JSONL[lode.D](), lode.WithLayout(fx.layout))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ds.Write(t.Context(), lode.R(
		lode.D{"day": "2026-12-02", "run_id": "modern-a", "n": 1},
		lode.D{"day": "2026-12-02", "run_id": "modern-b", "n": 2},
	), nil); err != nil {
		t.Fatalf("current-format write onto the legacy fixture: %v", err)
	}
	return fx
}

// errInterrupted is the failure a boundary injects in place of the store's
// answer.
var errInterrupted = errors.New("injected interruption")

// boundaryFault interrupts one store call: the nth Put or CompareAndSwap whose
// key matches. When applied is set the call takes effect before its answer is
// lost; otherwise it fails before taking effect.
type boundaryFault struct {
	op      string
	match   func(key string) bool
	nth     int
	applied bool
}

// crashStore models a process that dies at one store call. At the fault it
// copies everything durable at that instant into crash, the state a restart
// would find, and then answers errInterrupted, so the interrupted call's own
// cleanup never reaches the captured state.
type crashStore struct {
	lode.Store
	fault boundaryFault
	crash lode.Store

	mu       sync.Mutex
	calls    int
	captured bool
	copyErr  error
}

func (s *crashStore) strikes(op, key string) bool {
	if op != s.fault.op || !s.fault.match(key) {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	return s.calls == s.fault.nth
}

func (s *crashStore) capture(ctx context.Context) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.copyErr = copyStore(ctx, s.Store, s.crash)
	s.captured = true
}

func (s *crashStore) Put(ctx context.Context, key string, r io.Reader) error {
	if !s.strikes("Put", key) {
		return s.Store.Put(ctx, key, r)
	}
	if s.fault.applied {
		if err := s.Store.Put(ctx, key, r); err != nil {
			return err
		}
	}
	s.capture(ctx)
	return errInterrupted
}

func (s *crashStore) CompareAndSwap(ctx context.Context, key, expected, replacement string) error {
	if !s.strikes("CAS", key) {
		return s.Store.CompareAndSwap(ctx, key, expected, replacement)
	}
	if s.fault.applied {
		if err := s.Store.CompareAndSwap(ctx, key, expected, replacement); err != nil {
			return err
		}
	}
	s.capture(ctx)
	return errInterrupted
}

// copyStore copies every object of src into dst. It returns errors instead
// of failing the test, because a migration worker goroutine calls it.
func copyStore(ctx context.Context, src, dst lode.Store) error {
	keys, err := src.List(ctx, "")
	if err != nil {
		return err
	}
	for _, k := range keys {
		rc, err := src.Get(ctx, k)
		if err != nil {
			return err
		}
		body, err := io.ReadAll(rc)
		if cErr := rc.Close(); err == nil {
			err = cErr
		}
		if err != nil {
			return err
		}
		if err := dst.Put(ctx, k, bytes.NewReader(body)); err != nil {
			return err
		}
	}
	return nil
}

func isCanonicalManifest(key string) bool {
	sp, ok := budgetGrammar.Parse(key)
	return ok && sp.Kind == datasetlayout.ManifestLeaf && sp.Partition == ""
}

func isReference(key string) bool { return strings.HasSuffix(key, "/reference") }

func isMarker(key string) bool { return key == budgetGrammar.IndexCompletePath(budgetDataset) }

func isLatest(key string) bool { return key == budgetGrammar.LatestPointerPath(budgetDataset) }

// restartBackends open the stores a migration runs and restarts on.
var restartBackends = []struct {
	name string
	open func(t *testing.T) lode.Store
}{
	{name: "memory", open: func(*testing.T) lode.Store { return lode.NewMemory() }},
	{name: "fs", open: func(t *testing.T) lode.Store {
		store, err := lode.NewFS(t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		return store
	}},
}

// datasetState is what a restarted migration must preserve: each committed
// snapshot's object inventory, the data objects with their digests, the
// rows, and the staged attempts the fixture left as recovery evidence.
type datasetState struct {
	objects map[lode.SnapshotID][]lode.ObjectRef
	data    map[string][sha256.Size]byte
	staged  map[string]string
	rows    []string
	report  *inspect.DatasetReport
}

// openRestartView opens a read-only view of the fixture dataset in store.
func openRestartView(t *testing.T, store lode.Store, layout lode.Layout) *lode.RecordView[lode.D] {
	t.Helper()
	view, err := lode.OpenReadOnly(lode.Use(store)).Records(t.Context(), budgetDataset, lode.JSONL[lode.D](), lode.WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}
	return view
}

func captureState(t *testing.T, store lode.Store, layout lode.Layout) datasetState {
	t.Helper()
	snaps, err := openRestartView(t, store, layout).Snapshots(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	st := datasetState{
		objects: make(map[lode.SnapshotID][]lode.ObjectRef),
		data:    make(map[string][sha256.Size]byte),
		staged:  make(map[string]string),
		rows:    readAllDatasetRows(t, store, layout),
	}
	for _, s := range snaps {
		st.objects[s.ID] = slices.Clone(s.Objects)
	}
	stagedPrefix := budgetGrammar.StagedPrefix(budgetDataset)
	for key, body := range storeContents(t, store) {
		if strings.HasPrefix(key, stagedPrefix) {
			st.staged[key] = body
		}
		if sp, ok := budgetGrammar.Parse(key); ok && sp.Kind == datasetlayout.DataLeaf {
			st.data[key] = sha256.Sum256([]byte(body))
		}
	}
	st.report, err = inspect.VerifyDataset(t.Context(), lode.Use[lode.ObjectStore](store), budgetDataset)
	if err != nil {
		t.Fatal(err)
	}
	return st
}

// readerIndexComplete is what a Hive reader reports before choosing
// RequireComplete. Unlike inspection, it requires the marker.
func readerIndexComplete(t *testing.T, store lode.Store, layout lode.Layout) bool {
	t.Helper()
	ok, err := openRestartView(t, store, layout).IndexComplete(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return ok
}

// restartBoundary is one interruption of a migration. firstSucceeds marks
// the one boundary whose interrupted call itself completes, because the
// history engine confirms an applied swap. activated marks the boundaries
// after the activation commits. crashed checks the durable state at the
// interruption against the state before the migration, and rerun checks the
// restarted call's report.
type restartBoundary struct {
	name          string
	fault         boundaryFault
	firstSucceeds bool
	activated     bool
	crashed       func(t *testing.T, before, crash datasetState, readerComplete bool)
	rerun         func(t *testing.T, store lode.Store, crash datasetState, rep *maintain.MigrationReport)
}

// publicationBoundaries are the interruptions of a migration, in the order it
// reaches them.
var publicationBoundaries = []restartBoundary{
	{
		name:  "promotion put fails",
		fault: boundaryFault{op: "Put", match: isCanonicalManifest, nth: 1},
		crashed: func(t *testing.T, before, crash datasetState, _ bool) {
			wantCounts(t, crash.report.CanonicalManifests, before.report.CanonicalManifests, "canonical manifests")
		},
	},
	{
		name:  "promotion put applied, answer lost",
		fault: boundaryFault{op: "Put", match: isCanonicalManifest, nth: 1, applied: true},
		crashed: func(t *testing.T, before, crash datasetState, _ bool) {
			wantCounts(t, crash.report.CanonicalManifests, before.report.CanonicalManifests+1, "canonical manifests")
		},
	},
	{
		name:  "reference backfill fails partway",
		fault: boundaryFault{op: "Put", match: isReference, nth: 3},
		crashed: func(t *testing.T, before, crash datasetState, _ bool) {
			wantCounts(t, len(crash.report.MissingReferences), len(before.report.MissingReferences)-2, "missing references")
		},
	},
	{
		name:  "reference put applied, answer lost",
		fault: boundaryFault{op: "Put", match: isReference, nth: 1, applied: true},
		crashed: func(t *testing.T, before, crash datasetState, _ bool) {
			wantCounts(t, len(crash.report.MissingReferences), len(before.report.MissingReferences)-1, "missing references")
		},
	},
	{
		name:  "activation staged, swap not applied",
		fault: boundaryFault{op: "CAS", match: isLatest, nth: 1},
		crashed: func(t *testing.T, before, crash datasetState, _ bool) {
			if crash.report.HeadID != before.report.HeadID {
				t.Fatalf("head moved to %s although the swap failed", crash.report.HeadID)
			}
			wantCounts(t, len(crash.report.PendingStaged), len(before.report.PendingStaged)+1, "pending staged attempts")
		},
	},
	{
		name:          "activation swap applied, answer lost",
		fault:         boundaryFault{op: "CAS", match: isLatest, nth: 1, applied: true},
		firstSucceeds: true,
		crashed: func(t *testing.T, before, crash datasetState, _ bool) {
			if crash.report.HeadID == before.report.HeadID || crash.report.HeadState != inspect.HeadPendingRecoverable {
				t.Fatalf("crash state head %s (%s), want a new pending head", crash.report.HeadID, crash.report.HeadState)
			}
			if crash.report.IndexMarkerPresent {
				t.Fatal("the marker exists before its activation was published")
			}
		},
		rerun: func(t *testing.T, store lode.Store, crash datasetState, rep *maintain.MigrationReport) {
			if rep.HeadID != crash.report.HeadID {
				t.Fatalf("restart head %s, want the pending activation %s completed under its own ID", rep.HeadID, crash.report.HeadID)
			}
			assertCompletedFromStaged(t, store, crash, crash.report.HeadID)
		},
	},
	{
		name:      "activation committed, marker put fails",
		fault:     boundaryFault{op: "Put", match: isMarker, nth: 1},
		activated: true,
		crashed: func(t *testing.T, _, crash datasetState, readerComplete bool) {
			if crash.report.IndexMarkerPresent || readerComplete || !crash.report.IndexComplete {
				t.Fatalf("committed-but-unmarked state: marker %t, reader complete %t, inspection complete %t; want false, false, true",
					crash.report.IndexMarkerPresent, readerComplete, crash.report.IndexComplete)
			}
		},
		rerun: func(t *testing.T, _ lode.Store, crash datasetState, rep *maintain.MigrationReport) {
			if rep.AlreadyMigrated || rep.ActivationSnapshotID != "" || rep.HeadID != crash.report.HeadID {
				t.Fatalf("marker-only retry = %+v, want no new activation and the committed head %s", rep, crash.report.HeadID)
			}
		},
	},
	{
		name:      "marker put applied, answer lost",
		fault:     boundaryFault{op: "Put", match: isMarker, nth: 1, applied: true},
		activated: true,
		crashed: func(t *testing.T, _, crash datasetState, readerComplete bool) {
			if !crash.report.IndexMarkerPresent || !readerComplete {
				t.Fatal("the applied marker is missing from the crash state")
			}
		},
		rerun: func(t *testing.T, _ lode.Store, _ datasetState, rep *maintain.MigrationReport) {
			if !rep.AlreadyMigrated || rep.ActivationSnapshotID != "" {
				t.Fatalf("retry after an applied marker = %+v, want already migrated", rep)
			}
		},
	},
}

func wantCounts(t *testing.T, got, want int, what string) {
	t.Helper()
	if got != want {
		t.Fatalf("crash state holds %d %s, want %d", got, what, want)
	}
}

// Each publication boundary of a migration can be interrupted, and a restart
// from the durable state at the interruption completes the migration. The
// restart keeps every original snapshot's object inventory, adding exactly
// one activation; keeps every data object byte for byte, every row, and the
// staged attempts the fixture held; and leaves a valid index-first marker
// through the activation. No state before the activation commits reports a
// complete index, to a reader or to inspection.
func TestMigrateIndexFirst_RestartsAtEachPublicationBoundary(t *testing.T) {
	t.Parallel()
	for _, backend := range restartBackends {
		for _, b := range publicationBoundaries {
			t.Run(backend.name+"/"+b.name, func(t *testing.T) {
				fx := buildRestartFixture(t)
				store := backend.open(t)
				for key, body := range storeContents(t, fx.store) {
					mustPut(t, store, key, body)
				}
				before := captureState(t, store, fx.layout)

				crashing := &crashStore{Store: store, fault: b.fault, crash: backend.open(t)}
				_, firstErr := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](crashing), budgetDataset, maintain.WithMaxConcurrency(1))
				if !crashing.captured || crashing.copyErr != nil {
					t.Fatalf("no crash state at the boundary (captured %t, copy error %v)", crashing.captured, crashing.copyErr)
				}
				if b.firstSucceeds != (firstErr == nil) || (firstErr != nil && !errors.Is(firstErr, errInterrupted)) {
					t.Fatalf("interrupted call = %v, want success %t", firstErr, b.firstSucceeds)
				}
				crash := captureState(t, crashing.crash, fx.layout)
				readerComplete := readerIndexComplete(t, crashing.crash, fx.layout)
				if !b.activated && (crash.report.IndexComplete || readerComplete || crash.report.IndexMarkerPresent) {
					t.Fatalf("state before the activation commits reports a complete index or holds a marker: %+v", crash.report)
				}
				b.crashed(t, before, crash, readerComplete)

				rep, err := maintain.MigrateIndexFirst(t.Context(), lode.Use(crashing.crash), budgetDataset)
				if err != nil {
					t.Fatalf("restart after %s = %v", b.name, err)
				}
				// The row's own checks run on the first restart's result, before
				// assertRestartedState migrates once more to check idempotence.
				if b.rerun != nil {
					b.rerun(t, crashing.crash, crash, rep)
				}
				activation := assertRestartedState(t, crashing.crash, fx.layout, before)
				if b.rerun == nil && (rep.ActivationSnapshotID != activation || rep.HeadID != activation) {
					t.Fatalf("restart report = %+v, want the committed activation %s", rep, activation)
				}
			})
		}
	}
}

// assertRestartedState checks the restarted store against the state before
// the migration, and returns the one activation the restart left committed.
func assertRestartedState(t *testing.T, store lode.Store, layout lode.Layout, before datasetState) lode.SnapshotID {
	t.Helper()
	after := captureState(t, store, layout)
	for id, objects := range before.objects {
		got, ok := after.objects[id]
		if !ok || !slices.Equal(got, objects) {
			t.Fatalf("snapshot %s changed its object inventory across the restart:\nbefore %+v\nafter  %+v", id, objects, got)
		}
	}
	added := slices.DeleteFunc(slices.Sorted(maps.Keys(after.objects)), func(id lode.SnapshotID) bool {
		_, ok := before.objects[id]
		return ok
	})
	if len(added) != 1 {
		t.Fatalf("restart added committed snapshots %v, want exactly one activation", added)
	}
	if !maps.Equal(before.data, after.data) {
		t.Fatal("restart changed the data objects or their bytes")
	}
	for key, body := range before.staged {
		if after.staged[key] != body {
			t.Fatalf("restart removed or changed the staged attempt %s", key)
		}
	}
	if !slices.Equal(before.rows, after.rows) {
		t.Fatalf("rows drifted across the restart:\nbefore %v\nafter  %v", before.rows, after.rows)
	}
	rep := after.report
	if !rep.Healthy() || !rep.IndexComplete || rep.HeadID != added[0] || !readerIndexComplete(t, store, layout) {
		t.Fatalf("restarted dataset = %+v, want healthy and complete with its head at the activation %s", rep, added[0])
	}
	assertMarkerThrough(t, store, added[0])
	again, err := maintain.MigrateIndexFirst(t.Context(), lode.Use(store), budgetDataset)
	if err != nil || !again.AlreadyMigrated || again.ActivationSnapshotID != "" {
		t.Fatalf("migration after the restart = %+v, %v; want already migrated", again, err)
	}
	return added[0]
}

// assertCompletedFromStaged requires that the restart published the pending
// activation by persisting its staged manifest byte for byte as the
// canonical manifest and deleting its staged copy (CONTRACT_CORE.md §Head
// Pointer).
func assertCompletedFromStaged(t *testing.T, store lode.Store, crash datasetState, id lode.SnapshotID) {
	t.Helper()
	// The first swap of this fixture meets no conflict, so the activation's
	// only staged attempt is attempt 0 at the per-attempt path.
	stagedKey := budgetGrammar.StagedAttemptPath(budgetDataset, string(id), 0)
	stagedBody, ok := crash.staged[stagedKey]
	if !ok {
		t.Fatalf("crash state holds no staged attempt of the pending activation %s", id)
	}
	if got := string(readRaw(t, store, budgetGrammar.ManifestPath(budgetDataset, string(id)))); got != stagedBody {
		t.Fatalf("canonical manifest of %s differs from its staged attempt:\nstaged    %s\ncanonical %s", id, stagedBody, got)
	}
	if ok, err := store.Exists(t.Context(), stagedKey); err != nil || ok {
		t.Fatalf("staged copy %s of the completed activation remains (%v)", stagedKey, err)
	}
}

// assertMarkerThrough decodes the stored marker and requires the index-first
// protocol through the activation, rather than inferring either from the head.
func assertMarkerThrough(t *testing.T, store lode.Store, activation lode.SnapshotID) {
	t.Helper()
	marker, err := partref.DecodeIndexComplete(readRaw(t, store, budgetGrammar.IndexCompletePath(budgetDataset)), budgetDataset)
	if err != nil {
		t.Fatal(err)
	}
	if marker.PublicationProtocol != lode.PublicationProtocolIndexFirst || marker.ThroughSnapshotID != string(activation) {
		t.Fatalf("marker = %+v, want %s through %s", marker, lode.PublicationProtocolIndexFirst, activation)
	}
}

// A snapshot that expires between an interrupted migration and its restart
// stays expired: the restart writes no manifest or reference of it, its
// tombstone stays byte for byte, and the restart still completes the index
// for readers.
func TestMigrateIndexFirst_RestartRespectsAnExpiryAfterTheInterruption(t *testing.T) {
	t.Parallel()
	fx := buildRestartFixture(t)
	crashCopy := lode.NewMemory()
	crashing := &crashStore{Store: fx.store, fault: boundaryFault{op: "Put", match: isReference, nth: 1}, crash: crashCopy}
	if _, err := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](crashing), budgetDataset, maintain.WithMaxConcurrency(1)); !errors.Is(err, errInterrupted) || crashing.copyErr != nil {
		t.Fatalf("interrupted migration = %v (copy error %v)", err, crashing.copyErr)
	}
	crash := captureState(t, crashing.crash, fx.layout)
	expired := firstRepairable(t, crash)
	ds, err := lode.Open(lode.Use(crashing.crash)).Records(t.Context(), budgetDataset, lode.JSONL[lode.D](), lode.WithLayout(fx.layout))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ds.Expire(t.Context(), lode.ExpireRequest{IDs: []lode.SnapshotID{expired}}); err != nil {
		t.Fatalf("expire %s between interruption and restart: %v", expired, err)
	}
	tombKey := budgetGrammar.TombstonePath(budgetDataset, string(expired))
	tomb := readRaw(t, crashing.crash, tombKey)

	recorder := testutil.NewFaultStore(crashCopy)
	rep, err := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](recorder), budgetDataset)
	if err != nil {
		t.Fatalf("restart after the expiry = %v", err)
	}
	for _, key := range recorder.PutCalls() {
		if isArtifactOf(key, expired) {
			t.Fatalf("restart wrote %s of the expired snapshot", key)
		}
	}
	for key := range storeContents(t, crashing.crash) {
		if isArtifactOf(key, expired) {
			t.Fatalf("restart left %s of the expired snapshot", key)
		}
	}
	if got := readRaw(t, crashing.crash, tombKey); !bytes.Equal(got, tomb) {
		t.Fatalf("restart changed the tombstone of %s", expired)
	}
	report, err := inspect.VerifyDataset(t.Context(), lode.Use[lode.ObjectStore](crashing.crash), budgetDataset)
	if err != nil || !report.Healthy() || !report.IndexComplete || !readerIndexComplete(t, crashing.crash, fx.layout) {
		t.Fatalf("dataset after the restart = %+v, %v; want healthy and complete to inspection and readers", report, err)
	}
	assertMarkerThrough(t, crashing.crash, rep.HeadID)
}

// isArtifactOf reports whether key is a manifest or a reference of snapshot id.
func isArtifactOf(key string, id lode.SnapshotID) bool {
	sp, ok := budgetGrammar.Parse(key)
	return ok && sp.Snapshot == string(id) && (sp.Kind == datasetlayout.ManifestLeaf || sp.Kind == datasetlayout.ReferenceLeaf)
}

// firstRepairable returns a non-head snapshot that still lacks a reference
// at the crash, so the restart would repair it unless the expiry stops it.
func firstRepairable(t *testing.T, crash datasetState) lode.SnapshotID {
	t.Helper()
	for _, mr := range crash.report.MissingReferences {
		if mr.SnapshotID != crash.report.HeadID {
			return mr.SnapshotID
		}
	}
	t.Fatal("crash state has no non-head snapshot left to repair")
	return ""
}

// A restart repeats the whole scan and repairs what the fresh scan finds
// unrepaired, which is never more than an uninterrupted migration writes.
// One worker keeps the interruption point, and with it each count,
// reproducible. The test logs both budgets for docs/BENCHMARKS.md
// § Migration restart.
func TestMigrateIndexFirst_RestartCost(t *testing.T) {
	t.Parallel()
	for _, b := range publicationBoundaries {
		t.Run(b.name, func(t *testing.T) {
			fx := buildRestartFixture(t)
			full := newBudgetStore(cloneStore(t, fx.store), 0)
			fullBudget := full.measure(func() {
				if _, err := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](full), budgetDataset, maintain.WithMaxConcurrency(1)); err != nil {
					t.Fatal(err)
				}
			})
			crash := lode.NewMemory()
			crashing := &crashStore{Store: cloneStore(t, fx.store), fault: b.fault, crash: crash}
			_, firstErr := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](crashing), budgetDataset, maintain.WithMaxConcurrency(1))
			if crashing.copyErr != nil {
				t.Fatal(crashing.copyErr)
			}
			rerun := newBudgetStore(crash, 0)
			rerunBudget := rerun.measure(func() {
				if _, err := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](rerun), budgetDataset, maintain.WithMaxConcurrency(1)); err != nil {
					t.Fatal(err)
				}
			})
			t.Logf("uninterrupted: %s", fullBudget)
			t.Logf("restart (interrupted call err=%v): %s", firstErr, rerunBudget)
			if rerunBudget.Stats.Lists < fullBudget.Stats.Lists {
				t.Errorf("restart listed %d times, uninterrupted %d: a restart repeats the scan", rerunBudget.Stats.Lists, fullBudget.Stats.Lists)
			}
			if rerunBudget.Stats.Puts > fullBudget.Stats.Puts || rerunBudget.Stats.CAS > fullBudget.Stats.CAS {
				t.Errorf("restart wrote more than an uninterrupted migration: puts %d > %d or swaps %d > %d",
					rerunBudget.Stats.Puts, fullBudget.Stats.Puts, rerunBudget.Stats.CAS, fullBudget.Stats.CAS)
			}
		})
	}
}
