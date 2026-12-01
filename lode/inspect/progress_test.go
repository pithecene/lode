package inspect_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pithecene/lode/internal/testutil"
	"github.com/pithecene/lode/lode"
	"github.com/pithecene/lode/lode/inspect"
)

// eventLog records progress events. VerifyDataset serializes its calls, and
// the mutex lets the race detector check that claim.
type eventLog struct {
	mu     sync.Mutex
	events []inspect.ProgressEvent
}

func (l *eventLog) record(e inspect.ProgressEvent) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.events = append(l.events, e)
}

func (l *eventLog) all() []inspect.ProgressEvent {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]inspect.ProgressEvent(nil), l.events...)
}

// seedProgressFixture writes a Hive dataset of n snapshots, then turns the
// first into a pre-canonical 1.2.0 snapshot and leaves an incomplete expiry
// of the second, so every step of the scan has work.
func seedProgressFixture(t *testing.T, n int) lode.Store {
	t.Helper()
	days := make([]string, n)
	for i := range days {
		days[i] = fmt.Sprintf("d%d", i%5)
	}
	store, snaps := seedHiveDayEvents(t, days...)
	downgradeToPreCanonical12(t, store, "events", snaps[0].ID, "day=d0")
	exp := snaps[1]
	tomb := fmt.Sprintf(`{"snapshot_id":%q,"requested_at":"2026-11-28T00:00:00Z","manifest_created_at":"2026-11-28T00:00:00Z","objects":[{"path":%q,"size_bytes":%d}]}`,
		exp.ID, exp.Objects[0].Path, exp.Objects[0].SizeBytes)
	if err := store.Put(t.Context(), "datasets/events/expired/"+string(exp.ID), strings.NewReader(tomb)); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(t.Context(), "datasets/events/segments/"+string(exp.ID)+"/manifest.json"); err != nil {
		t.Fatal(err)
	}
	return store
}

func TestWithProgress_RejectsNilCallbackBeforeOpeningTheStore(t *testing.T) {
	t.Parallel()
	opened := false
	factory := lode.Factory[lode.ObjectStore](func() (lode.ObjectStore, error) {
		opened = true
		return lode.NewMemory(), nil
	})
	_, err := inspect.VerifyDataset(t.Context(), factory, "events", inspect.WithProgress(nil))
	if !errors.Is(err, lode.ErrInvalidArgument) {
		t.Fatalf("VerifyDataset(WithProgress(nil)) = %v, want ErrInvalidArgument", err)
	}
	if opened {
		t.Fatal("VerifyDataset opened the store before rejecting the option")
	}
}

func TestWithProgress_ReportsEveryPhaseWithoutChangingTheReportOrRequests(t *testing.T) {
	t.Parallel()
	store := seedProgressFixture(t, 240)
	meter := testutil.NewRequestMeter(rangeStore(t, store))
	factory := lode.Use[lode.ObjectStore](meter)

	var plain, observed *inspect.DatasetReport
	var plainErr, observedErr error
	plainStats := meter.Measure(func() {
		plain, plainErr = inspect.VerifyDataset(t.Context(), factory, "events", inspect.WithMaxConcurrency(8))
	})
	var log eventLog
	observedStats := meter.Measure(func() {
		observed, observedErr = inspect.VerifyDataset(t.Context(), factory, "events", inspect.WithMaxConcurrency(8), inspect.WithProgress(log.record))
	})
	if plainErr != nil || observedErr != nil {
		t.Fatalf("VerifyDataset errors: without progress %v, with progress %v", plainErr, observedErr)
	}
	if !reflect.DeepEqual(plain, observed) {
		t.Fatalf("report with progress differs:\nwithout %+v\nwith    %+v", plain, observed)
	}
	if plain.Tombstones != 1 || len(plain.PreCanonical) != 1 || len(plain.IncompleteExpiries) != 1 {
		t.Fatalf("fixture lost its pre-canonical snapshot or expiry: %+v", plain)
	}
	assertSameRequests(t, plainStats, observedStats)

	events := log.all()
	steps := checkEventSequence(t, events)
	assertFinished(t, events, inspect.StatusCompleted, nil)
	for _, p := range []inspect.Phase{inspect.PhaseDiscovery, inspect.PhaseMetadata, inspect.PhaseReconciliation} {
		if !hasPhaseEvent(events, inspect.EventPhaseFinished, p) {
			t.Errorf("phase %s reported no EventPhaseFinished", p)
		}
	}
	wantTotals := map[inspect.Step]int{
		inspect.StepHeadPointer:           1,
		inspect.StepListedKeys:            int(observedStats.ListedKeys),
		inspect.StepPreCanonicalManifests: 1,
		inspect.StepIndexMarker:           1,
		inspect.StepHeadResolution:        1,
		inspect.StepTombstoneCopies:       observed.Tombstones,
	}
	for step, want := range wantTotals {
		if got := steps[step]; got.Done != want || got.Total != want {
			t.Errorf("step %s ended at %d of %d, want %d of %d", step, got.Done, got.Total, want, want)
		}
	}
	if got := steps[inspect.StepMetadataObjects]; got.Done != got.Total || got.Total <= observed.CommittedSnapshots {
		t.Errorf("metadata objects ended at %d of %d, want a whole count above the %d committed snapshots", got.Done, got.Total, observed.CommittedSnapshots)
	}
}

func TestWithProgress_ReportsTheListingBeforeTheStoreReturnsIt(t *testing.T) {
	t.Parallel()
	store, _ := seedHiveDayEvents(t, "d1", "d2")
	meter := testutil.NewRequestMeter(rangeStore(t, store))
	announced := make(chan struct{})
	var once sync.Once
	var listedBeforeAnnounce bool
	meter.SetOnCall(func(op, _ string) {
		if op != "List" {
			return
		}
		select {
		case <-announced:
		case <-time.After(5 * time.Second):
			listedBeforeAnnounce = true
		}
	})
	var log eventLog
	observe := func(e inspect.ProgressEvent) {
		log.record(e)
		if e.Step == inspect.StepListedKeys && e.Total == inspect.UnknownTotal {
			once.Do(func() { close(announced) })
		}
	}
	if _, err := inspect.VerifyDataset(t.Context(), lode.Use[lode.ObjectStore](meter), "events", inspect.WithProgress(observe)); err != nil {
		t.Fatal(err)
	}
	if listedBeforeAnnounce {
		t.Fatal("the listing step reported nothing before Store.List returned")
	}
	checkEventSequence(t, log.all())
}

func TestWithProgress_CancellationReportsNoCompletion(t *testing.T) {
	t.Parallel()
	store := seedProgressFixture(t, 120)
	meter := testutil.NewRequestMeter(rangeStore(t, store))
	meter.SetOnCall(func(op, _ string) {
		if op == "Get" {
			time.Sleep(time.Millisecond)
		}
	})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var log eventLog
	observe := func(e inspect.ProgressEvent) {
		log.record(e)
		if e.Step == inspect.StepMetadataObjects && e.Done > 0 {
			cancel()
		}
	}
	rep, err := inspect.VerifyDataset(ctx, lode.Use[lode.ObjectStore](meter), "events", inspect.WithMaxConcurrency(4), inspect.WithProgress(observe))
	if !errors.Is(err, context.Canceled) || rep != nil {
		t.Fatalf("VerifyDataset after cancel = %v, %v; want nil, context.Canceled", rep, err)
	}
	events := log.all()
	checkEventSequence(t, events)
	assertFinished(t, events, inspect.StatusCanceled, context.Canceled)
	if hasPhaseEvent(events, inspect.EventPhaseFinished, inspect.PhaseMetadata) || hasPhaseEvent(events, inspect.EventPhaseStarted, inspect.PhaseReconciliation) {
		t.Fatal("a canceled metadata phase reported completion or a later phase")
	}
	time.Sleep(20 * time.Millisecond) // a delivery outliving the call would land here
	if got := len(log.all()); got != len(events) {
		t.Fatalf("progress delivered %d events after VerifyDataset returned", got-len(events))
	}
}

func TestWithProgress_StoreFailureReportsFailed(t *testing.T) {
	t.Parallel()
	store, snaps := seedHiveDayEvents(t, "d1", "d2", "d3")
	faults := testutil.NewFaultStore(rangeStore(t, store))
	broken := errors.New("injected read failure")
	faults.SetGetError(broken, "segments/"+string(snaps[1].ID)+"/manifest.json")
	var log eventLog
	_, err := inspect.VerifyDataset(t.Context(), lode.Use[lode.ObjectStore](faults), "events", inspect.WithProgress(log.record))
	if !errors.Is(err, broken) {
		t.Fatalf("VerifyDataset = %v, want the injected failure", err)
	}
	events := log.all()
	checkEventSequence(t, events)
	assertFinished(t, events, inspect.StatusFailed, broken)
	if hasPhaseEvent(events, inspect.EventPhaseFinished, inspect.PhaseMetadata) {
		t.Fatal("a failed metadata phase reported completion")
	}
}

func TestWithProgress_EmptyDatasetFailsAfterDiscovery(t *testing.T) {
	t.Parallel()
	var log eventLog
	_, err := inspect.VerifyDataset(t.Context(), lode.Use[lode.ObjectStore](lode.NewMemory()), "events", inspect.WithProgress(log.record))
	if !errors.Is(err, lode.ErrNotFound) {
		t.Fatalf("VerifyDataset of an absent dataset = %v, want ErrNotFound", err)
	}
	events := log.all()
	steps := checkEventSequence(t, events)
	assertFinished(t, events, inspect.StatusFailed, lode.ErrNotFound)
	if got := steps[inspect.StepListedKeys]; got.Done != 0 || got.Total != 0 {
		t.Fatalf("listed keys ended at %d of %d, want 0 of 0", got.Done, got.Total)
	}
	if hasPhaseEvent(events, inspect.EventPhaseFinished, inspect.PhaseDiscovery) {
		t.Fatal("discovery of an absent dataset reported completion")
	}
}

func TestWithProgress_MalformedMetadataStillCompletes(t *testing.T) {
	t.Parallel()
	store, snaps := seedHiveDayEvents(t, "d1", "d2")
	key := "datasets/events/segments/" + string(snaps[0].ID) + "/manifest.json"
	if err := store.Delete(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), key, strings.NewReader("{not json")); err != nil {
		t.Fatal(err)
	}
	factory := lode.Use[lode.ObjectStore](store)
	plain, err := inspect.VerifyDataset(t.Context(), factory, "events")
	if err != nil {
		t.Fatal(err)
	}
	var log eventLog
	observed, err := inspect.VerifyDataset(t.Context(), factory, "events", inspect.WithProgress(log.record))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(plain, observed) || len(observed.Issues) == 0 {
		t.Fatalf("malformed manifest: reports differ or record no issue:\nwithout %+v\nwith    %+v", plain, observed)
	}
	checkEventSequence(t, log.all())
	assertFinished(t, log.all(), inspect.StatusCompleted, nil)
}

func assertSameRequests(t *testing.T, plain, observed testutil.RequestStats) {
	t.Helper()
	if observed.Puts != 0 || observed.Deletes != 0 || observed.CAS != 0 {
		t.Fatalf("VerifyDataset with progress mutated storage: %+v", observed)
	}
	counts := func(s testutil.RequestStats) [5]int64 {
		return [5]int64{s.Gets, s.Exists, s.Lists, s.ListedKeys, s.TotalRequests()}
	}
	if counts(plain) != counts(observed) {
		t.Fatalf("requests [Get Exists List ListedKeys Total]: without progress %v, with progress %v", counts(plain), counts(observed))
	}
}

// checkEventSequence checks the invariants every call's events hold and
// returns each step's last count.
func checkEventSequence(t *testing.T, events []inspect.ProgressEvent) map[inspect.Step]inspect.ProgressEvent {
	t.Helper()
	order := map[inspect.Phase]int{inspect.PhaseDiscovery: 0, inspect.PhaseMetadata: 1, inspect.PhaseReconciliation: 2}
	last := make(map[inspect.Step]inspect.ProgressEvent)
	perStep := make(map[inspect.Step]int)
	phase, elapsed := -1, time.Duration(0)
	for i, e := range events {
		if e.Elapsed < elapsed {
			t.Fatalf("event %d: elapsed went back from %v to %v", i, elapsed, e.Elapsed)
		}
		elapsed = e.Elapsed
		if e.Kind == inspect.EventFinished {
			if i != len(events)-1 {
				t.Fatalf("event %d: EventFinished is not the last event", i)
			}
			continue
		}
		if order[e.Phase] < phase {
			t.Fatalf("event %d: phase %s after a later phase", i, e.Phase)
		}
		phase = order[e.Phase]
		if e.Kind != inspect.EventProgress {
			continue
		}
		checkStepCount(t, i, e, last)
		last[e.Step] = e
		perStep[e.Step]++
	}
	for step, n := range perStep {
		if n > 102 {
			t.Errorf("step %s reported %d progress events, more than its bound", step, n)
		}
	}
	return last
}

func checkStepCount(t *testing.T, i int, e inspect.ProgressEvent, last map[inspect.Step]inspect.ProgressEvent) {
	t.Helper()
	if prev, ok := last[e.Step]; ok && e.Done < prev.Done {
		t.Fatalf("event %d: step %s count went back from %d to %d", i, e.Step, prev.Done, e.Done)
	}
	if e.Total != inspect.UnknownTotal && (e.Done < 0 || e.Done > e.Total) {
		t.Fatalf("event %d: step %s count %d outside its total %d", i, e.Step, e.Done, e.Total)
	}
}

func assertFinished(t *testing.T, events []inspect.ProgressEvent, want inspect.Status, wantErr error) {
	t.Helper()
	finished := 0
	for _, e := range events {
		if e.Kind == inspect.EventFinished {
			finished++
		}
	}
	if finished != 1 || len(events) == 0 {
		t.Fatalf("got %d EventFinished events, want exactly 1", finished)
	}
	end := events[len(events)-1]
	if end.Status != want || (wantErr == nil) != (end.Err == nil) || (wantErr != nil && !errors.Is(end.Err, wantErr)) {
		t.Fatalf("finished with %s (%v), want %s (%v)", end.Status, end.Err, want, wantErr)
	}
}

func hasPhaseEvent(events []inspect.ProgressEvent, kind inspect.EventKind, phase inspect.Phase) bool {
	for _, e := range events {
		if e.Kind == kind && e.Phase == phase {
			return true
		}
	}
	return false
}

// rangeStore returns store as the test helpers' store, which also reads ranges.
func rangeStore(t *testing.T, store lode.Store) testutil.Store {
	t.Helper()
	rs, ok := store.(testutil.Store)
	if !ok {
		t.Fatalf("store %T does not read ranges", store)
	}
	return rs
}
