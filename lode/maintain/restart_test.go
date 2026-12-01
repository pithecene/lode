package maintain_test

import (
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
	"github.com/pithecene/lode/lode"
	"github.com/pithecene/lode/lode/inspect"
	"github.com/pithecene/lode/lode/maintain"
)

// restartSpec is a legacy Hive dataset with historical partition-only
// manifests (format 1.0.0, no canonical manifest), modern multi-partition
// snapshots, retained partition copies, tombstones, an orphan, and a staged
// attempt, so every publication boundary of a migration has work.
var restartSpec = budgetSpec{Snapshots: 12, Partitions: 2, PreCanonEach: 3, CopyEach: 4, ExpireEach: 5, Orphans: 1, Staged: 1}

// errInterrupted is the failure a boundary injects in place of the store's
// answer.
var errInterrupted = errors.New("injected interruption")

// boundaryFault interrupts one store call: the nth Put or CompareAndSwap whose
// key matches. When applied is set the call takes effect and its answer is
// lost; otherwise it fails before taking effect.
type boundaryFault struct {
	op      string
	match   func(key string) bool
	nth     int
	applied bool
}

// boundaryStore injects one boundaryFault into an otherwise healthy store.
type boundaryStore struct {
	lode.Store
	fault boundaryFault

	mu    sync.Mutex
	calls int
	hit   bool
}

func (s *boundaryStore) strikes(op, key string) bool {
	if op != s.fault.op || !s.fault.match(key) {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.calls != s.fault.nth {
		return false
	}
	s.hit = true
	return true
}

func (s *boundaryStore) Put(ctx context.Context, key string, r io.Reader) error {
	if !s.strikes("Put", key) {
		return s.Store.Put(ctx, key, r)
	}
	if s.fault.applied {
		if err := s.Store.Put(ctx, key, r); err != nil {
			return err
		}
	}
	return errInterrupted
}

func (s *boundaryStore) CompareAndSwap(ctx context.Context, key, expected, replacement string) error {
	if !s.strikes("CAS", key) {
		return s.Store.CompareAndSwap(ctx, key, expected, replacement)
	}
	if s.fault.applied {
		if err := s.Store.CompareAndSwap(ctx, key, expected, replacement); err != nil {
			return err
		}
	}
	return errInterrupted
}

func isCanonicalManifest(key string) bool {
	sp, ok := budgetGrammar.Parse(key)
	return ok && sp.Kind == datasetlayout.ManifestLeaf && sp.Partition == ""
}

func isReference(key string) bool { return strings.HasSuffix(key, "/reference") }

func isMarker(key string) bool { return key == budgetGrammar.IndexCompletePath(budgetDataset) }

func isLatest(key string) bool { return key == budgetGrammar.LatestPointerPath(budgetDataset) }

// publicationBoundaries are the interruptions L-O04 qualifies, in the order a
// migration reaches them. completeAllowed marks the boundaries after the
// activation commits: its head records partition_index "complete", which
// Lode accepts as index completeness with or without the marker, so the
// interrupted state may truthfully be complete.
var publicationBoundaries = []struct {
	name            string
	fault           boundaryFault
	completeAllowed bool
}{
	{name: "promotion put fails", fault: boundaryFault{op: "Put", match: isCanonicalManifest, nth: 1}},
	{name: "promotion put applied, answer lost", fault: boundaryFault{op: "Put", match: isCanonicalManifest, nth: 1, applied: true}},
	{name: "reference backfill fails partway", fault: boundaryFault{op: "Put", match: isReference, nth: 3}},
	{name: "reference put applied, answer lost", fault: boundaryFault{op: "Put", match: isReference, nth: 1, applied: true}},
	{name: "activation staged, compare-and-swap fails", fault: boundaryFault{op: "CAS", match: isLatest, nth: 1}},
	{name: "activation compare-and-swap applied, answer lost", fault: boundaryFault{op: "CAS", match: isLatest, nth: 1, applied: true}},
	{name: "activation committed, marker put fails", fault: boundaryFault{op: "Put", match: isMarker, nth: 1}, completeAllowed: true},
	{name: "marker put applied, answer lost", fault: boundaryFault{op: "Put", match: isMarker, nth: 1, applied: true}, completeAllowed: true},
}

// restartBackends copy the fixture into each store a migration runs on.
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

// datasetState is what a restarted migration must preserve: the committed
// snapshot IDs, the data objects with their digests, and the rows.
type datasetState struct {
	snapshots []lode.SnapshotID
	data      map[string][sha256.Size]byte
	rows      []string
}

func captureState(t *testing.T, store lode.Store, layout lode.Layout) datasetState {
	t.Helper()
	view, err := lode.OpenReadOnly(lode.Use(store)).Records(t.Context(), budgetDataset, lode.JSONL[lode.D](), lode.WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}
	snaps, err := view.Snapshots(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	st := datasetState{data: make(map[string][sha256.Size]byte), rows: readAllDatasetRows(t, store, layout)}
	for _, s := range snaps {
		st.snapshots = append(st.snapshots, s.ID)
	}
	slices.Sort(st.snapshots)
	for key, body := range storeContents(t, store) {
		if sp, ok := budgetGrammar.Parse(key); ok && sp.Kind == datasetlayout.DataLeaf {
			st.data[key] = sha256.Sum256([]byte(body))
		}
	}
	return st
}

// Each publication boundary of a migration can be interrupted, and a rerun
// on the same store completes it. The rerun keeps the original committed
// snapshots, adding only one activation; keeps every data object byte for
// byte; leaves a valid marker and a complete index; never activates twice;
// and no interrupted state claims a complete index before the activation
// commits.
func TestMigrateIndexFirst_RestartsAtEachPublicationBoundary(t *testing.T) {
	t.Parallel()
	for _, backend := range restartBackends {
		for _, b := range publicationBoundaries {
			t.Run(backend.name+"/"+b.name, func(t *testing.T) {
				fx := buildBudgetFixture(t, restartSpec)
				store := backend.open(t)
				for key, body := range storeContents(t, fx.store) {
					mustPut(t, store, key, body)
				}
				before := captureState(t, store, fx.layout)

				faulty := &boundaryStore{Store: store, fault: b.fault}
				first, firstErr := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](faulty), budgetDataset)
				if !faulty.hit {
					t.Fatalf("the migration never reached the boundary (%+v, %v)", first, firstErr)
				}
				assertInterruptedState(t, store, b.completeAllowed, firstErr)

				second, err := maintain.MigrateIndexFirst(t.Context(), lode.Use(store), budgetDataset)
				if err != nil {
					t.Fatalf("rerun after %s = %v", b.name, err)
				}
				activations := activationIDs(first, firstErr, second)
				assertRestartedState(t, store, fx.layout, before, activations)
			})
		}
	}
}

// assertInterruptedState checks the store after the interrupted call: an
// interruption fails the call, unless the activation's swap applied and the
// history engine confirmed it, and no state before the marker write reports
// a complete index before the activation commits.
func assertInterruptedState(t *testing.T, store lode.Store, completeAllowed bool, firstErr error) {
	t.Helper()
	if firstErr != nil && !errors.Is(firstErr, errInterrupted) {
		t.Fatalf("interrupted migration failed with %v, want the injected interruption", firstErr)
	}
	rep, err := inspect.VerifyDataset(t.Context(), lode.Use[lode.ObjectStore](store), budgetDataset)
	if err != nil {
		t.Fatalf("VerifyDataset after the interruption = %v", err)
	}
	if firstErr != nil && !completeAllowed && (rep.IndexComplete || rep.IndexMarkerPresent) {
		t.Fatalf("interrupted state reports a complete index before the activation commits: %+v", rep)
	}
}

// activationIDs returns the distinct activation snapshots the two calls
// report.
func activationIDs(first *maintain.MigrationReport, firstErr error, second *maintain.MigrationReport) []lode.SnapshotID {
	var ids []lode.SnapshotID
	if firstErr == nil && first != nil && first.ActivationSnapshotID != "" {
		ids = append(ids, first.ActivationSnapshotID)
	}
	if second.ActivationSnapshotID != "" && !slices.Contains(ids, second.ActivationSnapshotID) {
		ids = append(ids, second.ActivationSnapshotID)
	}
	return ids
}

// assertRestartedState checks the store after the rerun against the state
// before the migration.
func assertRestartedState(t *testing.T, store lode.Store, layout lode.Layout, before datasetState, reported []lode.SnapshotID) {
	t.Helper()
	after := captureState(t, store, layout)
	added := slices.DeleteFunc(slices.Clone(after.snapshots), func(id lode.SnapshotID) bool { return slices.Contains(before.snapshots, id) })
	if missing := slices.DeleteFunc(slices.Clone(before.snapshots), func(id lode.SnapshotID) bool { return slices.Contains(after.snapshots, id) }); len(missing) > 0 {
		t.Fatalf("rerun lost committed snapshots %v", missing)
	}
	if len(added) != 1 {
		t.Fatalf("rerun added committed snapshots %v, want exactly one activation", added)
	}
	if len(reported) > 1 || (len(reported) == 1 && reported[0] != added[0]) {
		t.Fatalf("reported activations %v, committed activation %s: an activation ran twice", reported, added[0])
	}
	if !maps.Equal(before.data, after.data) {
		t.Fatal("rerun changed the data objects or their bytes")
	}
	if !slices.Equal(before.rows, after.rows) {
		t.Fatalf("rows drifted across the restart:\nbefore %v\nafter  %v", before.rows, after.rows)
	}
	rep, err := inspect.VerifyDataset(t.Context(), lode.Use[lode.ObjectStore](store), budgetDataset)
	if err != nil || !rep.Healthy() || !rep.IndexComplete || !rep.IndexMarkerPresent || rep.HeadID != added[0] {
		t.Fatalf("restarted dataset = %+v, %v; want healthy, index-complete, marked, head at the activation %s", rep, err, added[0])
	}
	again, err := maintain.MigrateIndexFirst(t.Context(), lode.Use(store), budgetDataset)
	if err != nil || !again.AlreadyMigrated || again.ActivationSnapshotID != "" {
		t.Fatalf("migration after the restart = %+v, %v; want already migrated", again, err)
	}
}

// A restart repeats the whole scan and retries every write the interrupted
// call had not confirmed, but no more writes than an uninterrupted
// migration makes: objects already written are found present (a Put that
// reports ErrPathExists, then a Get that compares bytes), and the activation
// commits once. The test logs both budgets for docs/BENCHMARKS.md
// § Migration restart.
func TestMigrateIndexFirst_RestartCost(t *testing.T) {
	t.Parallel()
	for _, b := range publicationBoundaries {
		t.Run(b.name, func(t *testing.T) {
			fx := buildBudgetFixture(t, restartSpec)
			full := newBudgetStore(cloneStore(t, fx.store), 0)
			fullBudget := full.measure(func() {
				if _, err := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](full), budgetDataset); err != nil {
					t.Fatal(err)
				}
			})
			store := cloneStore(t, fx.store)
			faulty := &boundaryStore{Store: store, fault: b.fault}
			_, firstErr := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](faulty), budgetDataset)
			rerun := newBudgetStore(store, 0)
			rerunBudget := rerun.measure(func() {
				if _, err := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](rerun), budgetDataset); err != nil {
					t.Fatal(err)
				}
			})
			t.Logf("uninterrupted: %s", fullBudget)
			t.Logf("rerun (first call err=%v): %s", firstErr, rerunBudget)
			if rerunBudget.Stats.Lists < fullBudget.Stats.Lists {
				t.Errorf("rerun listed %d times, uninterrupted %d: a restart repeats the scan", rerunBudget.Stats.Lists, fullBudget.Stats.Lists)
			}
			if rerunBudget.Stats.Puts > fullBudget.Stats.Puts || rerunBudget.Stats.CAS > fullBudget.Stats.CAS {
				t.Errorf("rerun wrote more than an uninterrupted migration: puts %d > %d or swaps %d > %d",
					rerunBudget.Stats.Puts, fullBudget.Stats.Puts, rerunBudget.Stats.CAS, fullBudget.Stats.CAS)
			}
		})
	}
}
