package maintain_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"slices"
	"sync"
	"testing"

	"github.com/pithecene/lode/internal/testutil"
	"github.com/pithecene/lode/lode"
	"github.com/pithecene/lode/lode/inspect"
	"github.com/pithecene/lode/lode/maintain"
)

// progressLog records migration progress. MigrateIndexFirst serializes its
// calls; the mutex lets the race detector check that claim.
type progressLog struct {
	mu     sync.Mutex
	events []maintain.ProgressEvent
}

func (l *progressLog) record(e maintain.ProgressEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, e)
}

func (l *progressLog) all() []maintain.ProgressEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.events)
}

// progressSpec is a small legacy Hive dataset with pre-canonical snapshots,
// retained partition copies, tombstones, orphans, and a staged attempt, so
// every migration phase has work.
var progressSpec = budgetSpec{Snapshots: 24, Partitions: 2, PreCanonEach: 4, CopyEach: 3, ExpireEach: 5, Orphans: 2, Staged: 1}

// boundaries lists the events' phase starts and finishes and the call finish,
// leaving out progress counts, which vary with stride and concurrency.
func boundaries(events []maintain.ProgressEvent) []string {
	var out []string
	for _, e := range events {
		switch e.Kind {
		case maintain.EventPhaseStarted:
			out = append(out, "start "+string(e.Phase))
		case maintain.EventPhaseFinished:
			out = append(out, "finish "+string(e.Phase))
		case maintain.EventFinished:
			out = append(out, "finished "+string(e.Status))
		case maintain.EventProgress:
		}
	}
	return out
}

func completed(phases ...maintain.Phase) []string {
	var out []string
	for _, p := range phases {
		out = append(out, "start "+string(p), "finish "+string(p))
	}
	return out
}

var scanPhases = []maintain.Phase{maintain.PhaseDiscovery, maintain.PhaseMetadata, maintain.PhaseReconciliation}

// lastCounts returns each step's last progress event, and checks that no
// count falls within a step or exceeds a known total.
func lastCounts(t *testing.T, events []maintain.ProgressEvent) map[maintain.Step]maintain.ProgressEvent {
	t.Helper()
	last := make(map[maintain.Step]maintain.ProgressEvent)
	for i, e := range events {
		if e.Kind != maintain.EventProgress {
			continue
		}
		if prev, ok := last[e.Step]; ok && e.Phase == prev.Phase && e.Done < prev.Done {
			t.Fatalf("event %d: step %s count fell from %d to %d", i, e.Step, prev.Done, e.Done)
		}
		if e.Total != maintain.UnknownTotal && e.Done > e.Total {
			t.Fatalf("event %d: step %s count %d above its total %d", i, e.Step, e.Done, e.Total)
		}
		last[e.Step] = e
	}
	return last
}

// withoutActivationIDs clears the fields that differ between two equivalent
// migrations: the activation snapshot ID that each run generates.
func withoutActivationIDs(rep *maintain.MigrationReport) maintain.MigrationReport {
	out := *rep
	out.ActivationSnapshotID, out.HeadID = "", ""
	return out
}

// With and without an observer, a migration of the same dataset makes the
// same store calls, returns the same report, and leaves the same inspected
// state; the events count exactly what the report counts.
func TestMigrateIndexFirst_ProgressLeavesTheMigrationUnchanged(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		dryRun bool
		phases []maintain.Phase
	}{
		{"dry run", true, []maintain.Phase{maintain.PhaseSettleExpiries, maintain.PhasePromoteManifests, maintain.PhaseBackfillReferences}},
		{"live", false, []maintain.Phase{maintain.PhaseSettleExpiries, maintain.PhasePromoteManifests, maintain.PhaseBackfillReferences, maintain.PhaseActivation, maintain.PhaseIndexMarker}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := buildProgressFixture(t)
			plainStore, observedStore := cloneStore(t, fx.store), cloneStore(t, fx.store)
			opts := []maintain.Option{maintain.WithMaxConcurrency(4)}
			if tc.dryRun {
				opts = append(opts, maintain.WithDryRun())
			}
			plain, plainCalls := migrateMetered(t, plainStore, opts...)
			var log progressLog
			observed, observedCalls := migrateMetered(t, observedStore, append(opts, maintain.WithProgress(log.record))...)
			if !reflect.DeepEqual(withoutActivationIDs(plain), withoutActivationIDs(observed)) {
				t.Fatalf("report with progress differs:\nwithout %+v\nwith    %+v", plain, observed)
			}
			if !maps.Equal(plainCalls, observedCalls) {
				t.Fatalf("store calls differ:\nwithout %v\nwith    %v", plainCalls, observedCalls)
			}
			assertSameInspection(t, plainStore, observedStore)
			if tc.dryRun && !maps.Equal(storeContents(t, fx.store), storeContents(t, observedStore)) {
				t.Fatal("a dry run with progress changed storage")
			}

			events := log.all()
			want := append(completed(scanPhases...), completed(tc.phases...)...)
			if got := boundaries(events); !slices.Equal(got, append(want, "finished completed")) {
				t.Fatalf("phase boundaries %v, want %v", got, append(want, "finished completed"))
			}
			assertCountsMatchReport(t, lastCounts(t, events), observed, tc.dryRun)
			for _, e := range events {
				if e.DryRun != tc.dryRun {
					t.Fatalf("event %+v reports DryRun %t, want %t", e, e.DryRun, tc.dryRun)
				}
			}
		})
	}
}

func assertCountsMatchReport(t *testing.T, last map[maintain.Step]maintain.ProgressEvent, rep *maintain.MigrationReport, dryRun bool) {
	t.Helper()
	want := map[maintain.Step]int{
		maintain.StepSettledSnapshots:     len(rep.SettledSnapshots),
		maintain.StepPromotedManifests:    rep.PromotedManifests,
		maintain.StepBackfilledReferences: rep.BackfilledReferences,
	}
	if !dryRun {
		want[maintain.StepActivationCommit], want[maintain.StepIndexMarkerWrite] = 1, 1
	}
	for step, n := range want {
		got, ok := last[step]
		if !ok || got.Done != n || got.Total != n || n == 0 {
			t.Errorf("step %s ended at %+v, want %d of %d (nonzero)", step, got, n, n)
		}
	}
}

// migrateMetered migrates the budget dataset in store through a request meter
// and returns the report and the store calls by operation and key class.
func migrateMetered(t *testing.T, store lode.RangeStore, opts ...maintain.Option) (*maintain.MigrationReport, map[string]int64) {
	t.Helper()
	meter := newBudgetStore(store, 0)
	rep, err := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](meter), budgetDataset, opts...)
	if err != nil {
		t.Fatalf("MigrateIndexFirst = %v", err)
	}
	meter.mu.Lock()
	defer meter.mu.Unlock()
	return rep, maps.Clone(meter.calls)
}

func assertSameInspection(t *testing.T, a, b lode.Store) {
	t.Helper()
	inspectOf := func(s lode.Store) inspect.DatasetReport {
		rep, err := inspect.VerifyDataset(t.Context(), lode.Use[lode.ObjectStore](s), budgetDataset)
		if err != nil {
			t.Fatal(err)
		}
		out := *rep
		out.HeadID = ""
		return out
	}
	if ra, rb := inspectOf(a), inspectOf(b); !reflect.DeepEqual(ra, rb) {
		t.Fatalf("inspection after migration differs:\nwithout %+v\nwith    %+v", ra, rb)
	}
}

// An already-migrated dataset reports the scan and empty repair phases, and
// a dataset that lost only its marker reports only the marker write.
func TestMigrateIndexFirst_ProgressOfNoOpAndMarkerOnlyRuns(t *testing.T) {
	t.Parallel()
	fx := buildProgressFixture(t)
	factory := lode.Use[lode.Store](fx.store)
	if _, err := maintain.MigrateIndexFirst(t.Context(), factory, budgetDataset); err != nil {
		t.Fatal(err)
	}
	repair := []maintain.Phase{maintain.PhaseSettleExpiries, maintain.PhasePromoteManifests, maintain.PhaseBackfillReferences}
	cases := []struct {
		name    string
		prepare func(t *testing.T)
		phases  []maintain.Phase
		already bool
	}{
		{"already migrated", func(*testing.T) {}, repair, true},
		{"marker lost", func(t *testing.T) { mustDeleteAll(t, fx.store, budgetGrammar.IndexCompletePath(budgetDataset)) }, append(slices.Clone(repair), maintain.PhaseIndexMarker), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.prepare(t)
			var log progressLog
			rep, err := maintain.MigrateIndexFirst(t.Context(), factory, budgetDataset, maintain.WithProgress(log.record))
			if err != nil || rep.AlreadyMigrated != tc.already {
				t.Fatalf("MigrateIndexFirst = %+v, %v; want AlreadyMigrated %t", rep, err, tc.already)
			}
			want := append(append(completed(scanPhases...), completed(tc.phases...)...), "finished completed")
			if got := boundaries(log.all()); !slices.Equal(got, want) {
				t.Fatalf("phase boundaries %v, want %v", got, want)
			}
		})
	}
}

// A failure in a writing phase finishes the phases before it, starts the
// failing one, and never reports it finished or the call completed.
func TestMigrateIndexFirst_ProgressOfAFailureInEachWritingPhase(t *testing.T) {
	t.Parallel()
	broken := errors.New("injected store failure")
	cases := []struct {
		name   string
		inject func(*testutil.FaultStore)
		failed maintain.Phase
		before []maintain.Phase
	}{
		{
			name:   "promotion",
			inject: func(f *testutil.FaultStore) { f.SetPutError(broken, "/segments/") },
			failed: maintain.PhasePromoteManifests,
			before: []maintain.Phase{maintain.PhaseSettleExpiries},
		},
		{
			name:   "backfill",
			inject: func(f *testutil.FaultStore) { f.SetPutError(broken, "/reference") },
			failed: maintain.PhaseBackfillReferences,
			before: []maintain.Phase{maintain.PhaseSettleExpiries, maintain.PhasePromoteManifests},
		},
		{
			name:   "activation",
			inject: func(f *testutil.FaultStore) { f.SetCASError(broken) },
			failed: maintain.PhaseActivation,
			before: []maintain.Phase{maintain.PhaseSettleExpiries, maintain.PhasePromoteManifests, maintain.PhaseBackfillReferences},
		},
		{
			name:   "marker",
			inject: func(f *testutil.FaultStore) { f.SetPutError(broken, "index-complete.json") },
			failed: maintain.PhaseIndexMarker,
			before: []maintain.Phase{maintain.PhaseSettleExpiries, maintain.PhasePromoteManifests, maintain.PhaseBackfillReferences, maintain.PhaseActivation},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := buildProgressFixture(t)
			faults := testutil.NewFaultStore(fx.store)
			tc.inject(faults)
			var log progressLog
			_, err := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](faults), budgetDataset, maintain.WithProgress(log.record))
			if !errors.Is(err, broken) {
				t.Fatalf("MigrateIndexFirst = %v, want the injected failure", err)
			}
			want := append(append(completed(scanPhases...), completed(tc.before...)...), "start "+string(tc.failed), "finished failed")
			if got := boundaries(log.all()); !slices.Equal(got, want) {
				t.Fatalf("phase boundaries %v, want %v", got, want)
			}
		})
	}
}

// A cancellation during backfill ends the call canceled, with the confirmed
// writes counted and neither the backfill nor the call reported complete.
func TestMigrateIndexFirst_ProgressOfACancellation(t *testing.T) {
	t.Parallel()
	fx := buildProgressFixture(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var log progressLog
	observe := func(e maintain.ProgressEvent) {
		log.record(e)
		if e.Kind == maintain.EventPhaseStarted && e.Phase == maintain.PhaseBackfillReferences {
			cancel()
		}
	}
	rep, err := maintain.MigrateIndexFirst(ctx, lode.Use[lode.Store](fx.store), budgetDataset, maintain.WithMaxConcurrency(2), maintain.WithProgress(observe))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("MigrateIndexFirst after cancel = %v, want context.Canceled", err)
	}
	events := log.all()
	want := append(append(completed(scanPhases...), completed(maintain.PhaseSettleExpiries, maintain.PhasePromoteManifests)...),
		"start "+string(maintain.PhaseBackfillReferences), "finished canceled")
	if got := boundaries(events); !slices.Equal(got, want) {
		t.Fatalf("phase boundaries %v, want %v", got, want)
	}
	if got := lastCounts(t, events)[maintain.StepBackfilledReferences]; got.Done != rep.BackfilledReferences {
		t.Fatalf("backfill count %d, report %d: progress must count confirmed writes only", got.Done, rep.BackfilledReferences)
	}
}

func TestWithProgress_RejectsNilAndRecoverHead(t *testing.T) {
	t.Parallel()
	fx := buildBudgetFixture(t, budgetSpec{Snapshots: 2, Partitions: 1})
	factory := lode.Use[lode.Store](fx.store)
	if _, err := maintain.MigrateIndexFirst(t.Context(), factory, budgetDataset, maintain.WithProgress(nil)); !errors.Is(err, lode.ErrInvalidArgument) {
		t.Fatalf("MigrateIndexFirst(WithProgress(nil)) = %v, want ErrInvalidArgument", err)
	}
	var log progressLog
	if _, err := maintain.RecoverHead(t.Context(), factory, budgetDataset, maintain.WithProgress(log.record)); !errors.Is(err, lode.ErrInvalidArgument) {
		t.Fatalf("RecoverHead(WithProgress) = %v, want ErrInvalidArgument", err)
	}
	if len(log.all()) != 0 {
		t.Fatal("a refused option reported progress")
	}
}

// buildProgressFixture is the progress budget fixture with one expiry
// interrupted: the tombstone's first data object is written back, so the
// migration has an expiry to settle.
func buildProgressFixture(t *testing.T) budgetFixture {
	t.Helper()
	fx := buildBudgetFixture(t, progressSpec)
	keys, err := fx.store.List(t.Context(), budgetGrammar.TombstonesPrefix(budgetDataset))
	if err != nil || len(keys) == 0 {
		t.Fatalf("fixture tombstones: %v, %v", keys, err)
	}
	var tomb struct {
		Objects []lode.ObjectRef `json:"objects"`
	}
	if err := json.Unmarshal(readRaw(t, fx.store, keys[0]), &tomb); err != nil || len(tomb.Objects) == 0 {
		t.Fatalf("decode tombstone %s: %v", keys[0], err)
	}
	mustPut(t, fx.store, tomb.Objects[0].Path, "{}\n")
	return fx
}
