package datasetscan

import (
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/testify/v2/assert"
)

func TestReporter_NilReportsNothing(t *testing.T) {
	t.Parallel()
	if NewReporter(nil, time.Now()) != nil {
		t.Fatal("NewReporter(nil) returned a reporter")
	}
	var r *Reporter
	r.BeginPhase(PhaseDiscovery)
	r.BeginStep(StepListedKeys, UnknownTotal)
	r.Advance(1)
	r.Settle(3)
	r.EndPhase()
	r.Finish(errors.New("unused"))
}

func TestReporter_CoalescesAStepToItsBound(t *testing.T) {
	t.Parallel()
	var events []Event
	r := NewReporter(func(e Event) { events = append(events, e) }, time.Now())
	r.BeginPhase(PhaseMetadata)
	r.BeginStep(StepMetadataObjects, 1000)
	for range 1000 {
		r.Advance(1)
	}
	r.EndPhase()
	r.Finish(nil)

	progress := 0
	for _, e := range events {
		if e.Kind == EventProgress {
			progress++
		}
	}
	if progress != 1+progressEventsPerStep {
		t.Fatalf("1000 units reported %d progress events, want %d", progress, 1+progressEventsPerStep)
	}
	last := events[len(events)-3]
	if last.Kind != EventProgress || last.Done != 1000 || last.Total != 1000 || last.Step != StepMetadataObjects || last.Phase != PhaseMetadata {
		t.Fatalf("last progress event = %+v, want 1000 of 1000 metadata objects", last)
	}
	if events[len(events)-2].Kind != EventPhaseFinished || events[len(events)-1].Kind != EventFinished {
		t.Fatalf("events end with %v, %v; want phase finished, then finished", events[len(events)-2].Kind, events[len(events)-1].Kind)
	}
}

func TestReporter_SettleReportsABlockingStepOnce(t *testing.T) {
	t.Parallel()
	var events []Event
	r := NewReporter(func(e Event) { events = append(events, e) }, time.Now())
	r.BeginPhase(PhaseDiscovery)
	r.BeginStep(StepListedKeys, UnknownTotal)
	r.Settle(42)
	want := []Event{
		{Kind: EventPhaseStarted, Phase: PhaseDiscovery},
		{Kind: EventProgress, Phase: PhaseDiscovery, Step: StepListedKeys, Done: 0, Total: UnknownTotal},
		{Kind: EventProgress, Phase: PhaseDiscovery, Step: StepListedKeys, Done: 42, Total: 42},
	}
	if len(events) != len(want) {
		t.Fatalf("got %d events, want %d", len(events), len(want))
	}
	for i := range want {
		got := events[i]
		got.Elapsed = 0
		if got != want[i] {
			t.Fatalf("event %d = %+v, want %+v", i, got, want[i])
		}
	}
}

// A total that the bound does not divide still reports at most the bound,
// because the stride rounds up.
func TestReporter_BoundHoldsForAnyTotal(t *testing.T) {
	t.Parallel()
	for _, total := range []int{1, 99, 101, 199, 479, 100_001, math.MaxInt} {
		progress := 0
		r := NewReporter(func(e Event) {
			if e.Kind == EventProgress {
				progress++
			}
		}, time.Now())
		r.BeginStep(StepMetadataObjects, total)
		// A total too large to reach still holds the bound over the units done.
		for range min(total, 200_000) {
			r.Advance(1)
		}
		if progress > 1+progressEventsPerStep {
			t.Errorf("total %d reported %d progress events, more than %d", total, progress, 1+progressEventsPerStep)
		}
	}
}

// Concurrent Advance calls never run the callback twice at once. The guard
// sits outside any lock of the callback's own, so an overlap fails the test.
func TestReporter_SerializesCallbacksAcrossWorkers(t *testing.T) {
	t.Parallel()
	var inFlight, overlaps, calls atomic.Int64
	r := NewReporter(func(Event) {
		if inFlight.Add(1) > 1 {
			overlaps.Add(1)
		}
		calls.Add(1)
		time.Sleep(50 * time.Microsecond) // widen the window an overlap needs
		inFlight.Add(-1)
	}, time.Now())
	const workers, perWorker = 16, 200
	r.BeginStep(StepMetadataObjects, workers*perWorker)
	assert.NoGoRoutineLeak(t, func() {
		var wg sync.WaitGroup
		for range workers {
			wg.Go(func() {
				for range perWorker {
					r.Advance(1)
				}
			})
		}
		wg.Wait()
	})
	if overlaps.Load() != 0 {
		t.Fatalf("%d callbacks overlapped another of %d", overlaps.Load(), calls.Load())
	}
}
