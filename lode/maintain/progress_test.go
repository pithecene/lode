package maintain_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pithecene/lode/internal/history"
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

// withoutActivationIDs clears, for a live run, the activation snapshot ID that
// each run generates, and the head that names it. A dry run generates none,
// so its report compares whole.
func withoutActivationIDs(rep *maintain.MigrationReport, dryRun bool) maintain.MigrationReport {
	out := *rep
	if !dryRun {
		out.ActivationSnapshotID, out.HeadID = "", ""
	}
	return out
}

// assertReportIDs checks the IDs that withoutActivationIDs clears: a live run
// reports an activation that is its new head, and a dry run reports none.
func assertReportIDs(t *testing.T, rep *maintain.MigrationReport, dryRun bool) {
	t.Helper()
	if dryRun != (rep.ActivationSnapshotID == "") || (!dryRun && rep.HeadID != rep.ActivationSnapshotID) {
		t.Fatalf("report IDs: activation %q, head %q, dry run %t", rep.ActivationSnapshotID, rep.HeadID, dryRun)
	}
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
		{"dry run", true, []maintain.Phase{maintain.PhaseSettleExpiries, maintain.PhasePromoteManifests, maintain.PhaseBackfillReferences, maintain.PhaseActivation, maintain.PhaseIndexMarker}},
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
			assertReportIDs(t, plain, tc.dryRun)
			assertReportIDs(t, observed, tc.dryRun)
			if !reflect.DeepEqual(withoutActivationIDs(plain, tc.dryRun), withoutActivationIDs(observed, tc.dryRun)) {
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
			assertCountsMatchReport(t, lastCounts(t, events), observed)
			for _, e := range events {
				if e.DryRun != tc.dryRun {
					t.Fatalf("event %+v reports DryRun %t, want %t", e, e.DryRun, tc.dryRun)
				}
			}
		})
	}
}

func assertCountsMatchReport(t *testing.T, last map[maintain.Step]maintain.ProgressEvent, rep *maintain.MigrationReport) {
	t.Helper()
	want := map[maintain.Step]int{
		maintain.StepSettledSnapshots:     len(rep.SettledSnapshots),
		maintain.StepPromotedManifests:    rep.PromotedManifests,
		maintain.StepBackfilledReferences: rep.BackfilledReferences,
	}
	// A dry run reports the activation and marker a live run would write.
	want[maintain.StepActivationCommit], want[maintain.StepIndexMarkerWrite] = 1, 1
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
			name:   "settlement",
			inject: func(f *testutil.FaultStore) { f.SetDeleteError(broken) },
			failed: maintain.PhaseSettleExpiries,
		},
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
			assertLastEventCarries(t, log.all(), maintain.StatusFailed, err)
		})
	}
}

// A cancellation at the start of backfill ends the call canceled, in a live
// run and in a dry run whose planning makes no store call: the backfill and
// the call never report completion, and the count holds only confirmed work.
func TestMigrateIndexFirst_ProgressOfACancellation(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		dryRun bool
		at     maintain.Phase
		before []maintain.Phase
	}{
		{"live at backfill", false, maintain.PhaseBackfillReferences, []maintain.Phase{maintain.PhaseSettleExpiries, maintain.PhasePromoteManifests}},
		{"dry run at backfill", true, maintain.PhaseBackfillReferences, []maintain.Phase{maintain.PhaseSettleExpiries, maintain.PhasePromoteManifests}},
		{"dry run at activation", true, maintain.PhaseActivation, []maintain.Phase{maintain.PhaseSettleExpiries, maintain.PhasePromoteManifests, maintain.PhaseBackfillReferences}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := buildProgressFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var log progressLog
			observe := func(e maintain.ProgressEvent) {
				log.record(e)
				if e.Kind == maintain.EventPhaseStarted && e.Phase == tc.at {
					cancel()
				}
			}
			opts := []maintain.Option{maintain.WithMaxConcurrency(2), maintain.WithProgress(observe)}
			if tc.dryRun {
				opts = append(opts, maintain.WithDryRun())
			}
			rep, err := maintain.MigrateIndexFirst(ctx, lode.Use[lode.Store](fx.store), budgetDataset, opts...)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("MigrateIndexFirst after cancel = %v, want context.Canceled", err)
			}
			events := log.all()
			want := append(append(completed(scanPhases...), completed(tc.before...)...), "start "+string(tc.at), "finished canceled")
			if got := boundaries(events); !slices.Equal(got, want) {
				t.Fatalf("phase boundaries %v, want %v", got, want)
			}
			assertLastEventCarries(t, events, maintain.StatusCanceled, err)
			if got := lastCounts(t, events)[maintain.StepBackfilledReferences]; got.Done != rep.BackfilledReferences {
				t.Fatalf("backfill count %d, report %d: progress must count confirmed work only", got.Done, rep.BackfilledReferences)
			}
		})
	}
}

// Completing a pending staged head makes the migration scan again: the scan's
// phases appear twice, counts restart at zero, and one finish ends the call.
func TestMigrateIndexFirst_ProgressReportsTheRescanAfterAStagedHead(t *testing.T) {
	t.Parallel()
	store := lode.NewMemory()
	faulty := testutil.NewFaultStore(store)
	faulty.SetPutError(errors.New("manifest lost"), "/manifest.json")
	ds, err := lode.Open(lode.Use(faulty)).Records(t.Context(), "events", lode.JSONL[lode.D]())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := ds.Write(t.Context(), lode.R(lode.D{"a": 1}), nil); err == nil {
		t.Fatal("expected the write to leave a pending staged head")
	}
	var log progressLog
	if _, err := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](store), "events", maintain.WithProgress(log.record)); err != nil {
		t.Fatalf("MigrateIndexFirst = %v", err)
	}
	events := log.all()
	want := append(append(completed(scanPhases...), completed(scanPhases...)...), completed(maintain.PhaseSettleExpiries)...)
	if got := boundaries(events); !slices.Equal(got, append(want, "finished completed")) {
		t.Fatalf("phase boundaries %v, want %v", got, append(want, "finished completed"))
	}
	var discoveryStarts []int
	for i, e := range events {
		if e.Kind == maintain.EventPhaseStarted && e.Phase == maintain.PhaseDiscovery {
			discoveryStarts = append(discoveryStarts, i)
		}
	}
	if len(discoveryStarts) != 2 || !restartsAtZero(events[discoveryStarts[1]+1]) {
		t.Fatalf("second scan at %v did not restart its counts: %+v", discoveryStarts, events)
	}
}

// Concurrent batches never run the callback twice at once. The guard sits in
// the callback itself, outside any lock of its own, so an overlap fails.
func TestMigrateIndexFirst_ProgressCallbacksNeverOverlap(t *testing.T) {
	t.Parallel()
	fx := buildProgressFixture(t)
	var inFlight, overlaps, calls atomic.Int64
	observe := func(maintain.ProgressEvent) {
		if inFlight.Add(1) > 1 {
			overlaps.Add(1)
		}
		calls.Add(1)
		time.Sleep(50 * time.Microsecond) // widen the window an overlap needs
		inFlight.Add(-1)
	}
	if _, err := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](fx.store), budgetDataset, maintain.WithMaxConcurrency(16), maintain.WithProgress(observe)); err != nil {
		t.Fatal(err)
	}
	if overlaps.Load() != 0 {
		t.Fatalf("%d callbacks overlapped another of %d", overlaps.Load(), calls.Load())
	}
}

func TestWithProgress_RejectsNilAndRecoverHeadBeforeOpeningTheStore(t *testing.T) {
	t.Parallel()
	opened := false
	factory := lode.Factory[lode.Store](func() (lode.Store, error) {
		opened = true
		return lode.NewMemory(), nil
	})
	if _, err := maintain.MigrateIndexFirst(t.Context(), factory, budgetDataset, maintain.WithProgress(nil)); !errors.Is(err, lode.ErrInvalidArgument) {
		t.Fatalf("MigrateIndexFirst(WithProgress(nil)) = %v, want ErrInvalidArgument", err)
	}
	var log progressLog
	if _, err := maintain.RecoverHead(t.Context(), factory, budgetDataset, maintain.WithProgress(log.record)); !errors.Is(err, lode.ErrInvalidArgument) {
		t.Fatalf("RecoverHead(WithProgress) = %v, want ErrInvalidArgument", err)
	}
	if opened || len(log.all()) != 0 {
		t.Fatalf("a refused option opened the store (%t) or reported progress (%d events)", opened, len(log.all()))
	}
}

// buildProgressFixture is the progress budget fixture with two expiries
// interrupted: each tombstone's first data object is written back, so the
// migration has two expiries to settle.
func buildProgressFixture(t *testing.T) budgetFixture {
	t.Helper()
	fx := buildBudgetFixture(t, progressSpec)
	keys, err := fx.store.List(t.Context(), budgetGrammar.TombstonesPrefix(budgetDataset))
	if err != nil || len(keys) < 2 {
		t.Fatalf("fixture tombstones: %v, %v", keys, err)
	}
	for _, key := range keys[:2] {
		var tomb struct {
			Objects []lode.ObjectRef `json:"objects"`
		}
		if err := json.Unmarshal(readRaw(t, fx.store, key), &tomb); err != nil || len(tomb.Objects) == 0 {
			t.Fatalf("decode tombstone %s: %v", key, err)
		}
		mustPut(t, fx.store, tomb.Objects[0].Path, "{}\n")
	}
	return fx
}

// assertLastEventCarries checks that the unfiltered last event is the call's
// finish, with the status and the error the call returned.
func assertLastEventCarries(t *testing.T, events []maintain.ProgressEvent, status maintain.Status, err error) {
	t.Helper()
	if len(events) == 0 {
		t.Fatal("no events")
	}
	end := events[len(events)-1]
	if end.Kind != maintain.EventFinished || end.Status != status || !errors.Is(end.Err, err) {
		t.Fatalf("last event = %+v, want a %s finish carrying %v", end, status, err)
	}
}

// restartsAtZero reports whether e is the head pointer's opening count.
func restartsAtZero(e maintain.ProgressEvent) bool {
	return e.Kind == maintain.EventProgress && e.Step == maintain.StepHeadPointer && e.Done == 0
}

// concurrentWriterStore answers every reference Put after the first as if
// another writer had just created the same object, so the migration finds
// those references present and creates only the first itself.
type concurrentWriterStore struct {
	lode.Store
	first atomic.Bool
}

func (s *concurrentWriterStore) Put(ctx context.Context, key string, r io.Reader) error {
	if err := s.Store.Put(ctx, key, r); err != nil {
		return err
	}
	if strings.HasSuffix(key, "/reference") && !s.first.CompareAndSwap(false, true) {
		return lode.ErrPathExists
	}
	return nil
}

// A writing step that ends between reporting strides still reports its last
// confirmed count: of 120 planned references, other writers supply all but
// one, so the backfill reports 1 of 120 created although the report counts
// 120 references in place.
func TestMigrateIndexFirst_ProgressFlushesTheLastCreationBelowTheStride(t *testing.T) {
	t.Parallel()
	fx := buildBudgetFixture(t, budgetSpec{Snapshots: 60, Partitions: 2})
	store := &concurrentWriterStore{Store: fx.store}
	var log progressLog
	rep, err := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](store), budgetDataset, maintain.WithMaxConcurrency(1), maintain.WithProgress(log.record))
	if err != nil {
		t.Fatal(err)
	}
	last := lastCounts(t, log.all())[maintain.StepBackfilledReferences]
	const want = 60 * 2 // snapshots times partitions, none with a reference
	if rep.BackfilledReferences != want || last.Total != want || last.Done != 1 {
		t.Fatalf("backfill reported %d of %d, report %d; want 1 of %d, report %d", last.Done, last.Total, rep.BackfilledReferences, want, want)
	}
}

// A dry run canceled by the callback of a count, with no store call left to
// surface it, ends canceled: at the first settled snapshot it settles no
// other, and at the planned marker the marker phase never completes.
func TestMigrateIndexFirst_DryRunCanceledOnACount(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name  string
		step  maintain.Step
		phase maintain.Phase
	}{
		{"first settled snapshot", maintain.StepSettledSnapshots, maintain.PhaseSettleExpiries},
		{"planned marker", maintain.StepIndexMarkerWrite, maintain.PhaseIndexMarker},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := buildProgressFixture(t)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var log progressLog
			observe := func(e maintain.ProgressEvent) {
				log.record(e)
				if e.Kind == maintain.EventProgress && e.Step == tc.step && e.Done == 1 {
					cancel()
				}
			}
			rep, err := maintain.MigrateIndexFirst(ctx, lode.Use[lode.Store](fx.store), budgetDataset, maintain.WithDryRun(), maintain.WithProgress(observe))
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("MigrateIndexFirst = %v, want context.Canceled", err)
			}
			events := log.all()
			assertLastEventCarries(t, events, maintain.StatusCanceled, err)
			if slices.Contains(boundaries(events), "finish "+string(tc.phase)) {
				t.Fatalf("the canceled %s phase reported completion", tc.phase)
			}
			if tc.step == maintain.StepSettledSnapshots && (len(rep.SettledSnapshots) != 1 || lastCounts(t, events)[tc.step].Done != 1) {
				t.Fatalf("settled %v after canceling at the first, want one", rep.SettledSnapshots)
			}
		})
	}
}

// A dry-run repair of a migrated dataset that kept its marker plans the marker
// phase, as the live run executes it, but counts no marker to create.
func TestMigrateIndexFirst_DryRunCountsNoMarkerAlreadyPresent(t *testing.T) {
	t.Parallel()
	fx := buildBudgetFixture(t, budgetSpec{Snapshots: 4, Partitions: 2})
	factory := lode.Use[lode.Store](fx.store)
	if _, err := maintain.MigrateIndexFirst(t.Context(), factory, budgetDataset); err != nil {
		t.Fatal(err)
	}
	refs, err := fx.store.List(t.Context(), budgetGrammar.DatasetPrefix(budgetDataset))
	if err != nil {
		t.Fatal(err)
	}
	idx := slices.IndexFunc(refs, func(k string) bool { return strings.HasSuffix(k, "/reference") })
	if idx < 0 {
		t.Fatal("migrated fixture holds no reference")
	}
	mustDeleteAll(t, fx.store, refs[idx])
	var log progressLog
	if _, err := maintain.MigrateIndexFirst(t.Context(), factory, budgetDataset, maintain.WithDryRun(), maintain.WithProgress(log.record)); err != nil {
		t.Fatal(err)
	}
	events := log.all()
	marker := lastCounts(t, events)[maintain.StepIndexMarkerWrite]
	if !slices.Contains(boundaries(events), "finish "+string(maintain.PhaseIndexMarker)) || marker.Done != 0 || marker.Total != 1 {
		t.Fatalf("marker phase ended at %+v, want finished with 0 of 1", marker)
	}
}

// failingBackfillStore fails the n-th reference Put, or the n-th liveness
// check of a canonical manifest, as a fault after earlier writes.
type failingBackfillStore struct {
	lode.Store
	failPut, failExists int64
	puts, exists        atomic.Int64
	err                 error
}

func (s *failingBackfillStore) Put(ctx context.Context, key string, r io.Reader) error {
	if strings.HasSuffix(key, "/reference") && s.puts.Add(1) == s.failPut {
		return s.err
	}
	return s.Store.Put(ctx, key, r)
}

func (s *failingBackfillStore) Exists(ctx context.Context, key string) (bool, error) {
	if strings.HasSuffix(key, "/manifest.json") && s.exists.Add(1) == s.failExists {
		return false, s.err
	}
	return s.Store.Exists(ctx, key)
}

// A batch of two references that fails keeps counting what it created: one
// when the second Put fails, two when the liveness check after both fails.
func TestMigrateIndexFirst_ProgressKeepsCreationsOfAFailedBatch(t *testing.T) {
	t.Parallel()
	broken := errors.New("injected backfill failure")
	cases := []struct {
		name    string
		store   func(lode.Store) *failingBackfillStore
		created int
	}{
		{"second put fails", func(s lode.Store) *failingBackfillStore {
			return &failingBackfillStore{Store: s, failPut: 2, err: broken}
		}, 1},
		{"liveness check after both fails", func(s lode.Store) *failingBackfillStore {
			return &failingBackfillStore{Store: s, failExists: 2, err: broken}
		}, 2},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := buildBudgetFixture(t, budgetSpec{Snapshots: 1, Partitions: 2})
			var log progressLog
			rep, err := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](tc.store(fx.store)), budgetDataset,
				maintain.WithMaxConcurrency(1), maintain.WithProgress(log.record))
			if !errors.Is(err, broken) {
				t.Fatalf("MigrateIndexFirst = %v, want the injected failure", err)
			}
			if rep.BackfilledReferences != 0 {
				t.Fatalf("report counts %d references from a batch that never completed, want 0", rep.BackfilledReferences)
			}
			if got := lastCounts(t, log.all())[maintain.StepBackfilledReferences]; got.Done != tc.created || got.Total != 2 {
				t.Fatalf("backfill reported %d of %d, want %d of 2", got.Done, got.Total, tc.created)
			}
		})
	}
}

// markerFenceStore answers the latest-pointer read that follows the index
// marker's Put with err, or, when removed is set, with the pointer of a
// removed dataset.
type markerFenceStore struct {
	lode.Store
	armed   atomic.Bool
	err     error
	removed bool
}

func (s *markerFenceStore) Put(ctx context.Context, key string, r io.Reader) error {
	if err := s.Store.Put(ctx, key, r); err != nil {
		return err
	}
	if strings.HasSuffix(key, "index-complete.json") {
		s.armed.Store(true)
	}
	return nil
}

func (s *markerFenceStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	if s.armed.Load() && key == budgetGrammar.LatestPointerPath(budgetDataset) {
		if s.removed {
			return io.NopCloser(strings.NewReader(history.RemovedPointer)), nil
		}
		return nil, s.err
	}
	return s.Store.Get(ctx, key)
}

// A marker written before its fence read failed stays in storage, so it
// counts; a marker the fence finds removed is deleted, so it does not. Either
// way the marker phase reports no completion and the finish fails.
func TestMigrateIndexFirst_ProgressOfAMarkerWhoseFenceFails(t *testing.T) {
	t.Parallel()
	broken := errors.New("injected pointer read failure")
	cases := []struct {
		name    string
		removed bool
		want    error
		created int
	}{
		{"fence read fails", false, broken, 1},
		{"fence finds the dataset removed", true, lode.ErrRemoved, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fx := buildBudgetFixture(t, budgetSpec{Snapshots: 2, Partitions: 1})
			store := &markerFenceStore{Store: fx.store, err: broken, removed: tc.removed}
			var log progressLog
			_, err := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](store), budgetDataset, maintain.WithProgress(log.record))
			if !errors.Is(err, tc.want) {
				t.Fatalf("MigrateIndexFirst = %v, want %v", err, tc.want)
			}
			events := log.all()
			if got := lastCounts(t, events)[maintain.StepIndexMarkerWrite]; got.Done != tc.created || got.Total != 1 {
				t.Fatalf("marker count %d of %d, want %d of 1", got.Done, got.Total, tc.created)
			}
			if slices.Contains(boundaries(events), "finish "+string(maintain.PhaseIndexMarker)) {
				t.Fatal("the marker phase reported completion after its fence failed")
			}
			assertLastEventCarries(t, events, maintain.StatusFailed, err)
			present, eErr := fx.store.Exists(t.Context(), budgetGrammar.IndexCompletePath(budgetDataset))
			if eErr != nil || present != (tc.created == 1) {
				t.Fatalf("marker present = %t (%v), want %t", present, eErr, tc.created == 1)
			}
		})
	}
}

