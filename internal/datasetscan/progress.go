package datasetscan

import (
	"context"
	"errors"
	"sync"
	"time"
)

// Phase names a stage of a dataset scan.
type Phase string

// Scan phases, in the order a scan runs them.
const (
	PhaseDiscovery      Phase = "discovery"
	PhaseMetadata       Phase = "metadata"
	PhaseReconciliation Phase = "reconciliation"
)

// Step names the unit of work that a progress count measures within a phase.
type Step string

// Scan steps. Each count is of the step's own unit: listed keys are store
// keys, not snapshots, and metadata objects are the tombstones, canonical
// manifests, and partition references that the listing names.
const (
	StepHeadPointer           Step = "head-pointer"
	StepListedKeys            Step = "listed-keys"
	StepMetadataObjects       Step = "metadata-objects"
	StepPreCanonicalManifests Step = "pre-canonical-manifests"
	StepIndexMarker           Step = "index-marker"
	StepHeadResolution        Step = "head-resolution"
	StepTombstonesChecked     Step = "tombstones-checked"
)

// EventKind classifies a progress event.
type EventKind uint8

// Event kinds.
const (
	EventPhaseStarted EventKind = iota
	EventProgress
	EventPhaseFinished
	EventFinished
)

// UnknownTotal is the Total of a step whose amount of work is not yet known.
const UnknownTotal = -1

// progressEventsPerStep bounds the progress events of one step: a step emits
// when it begins, each time its count advances by about 1/progressEventsPerStep
// of its total, and when the count reaches the total.
const progressEventsPerStep = 100

// Event is one report of scan progress.
type Event struct {
	Kind    EventKind
	Phase   Phase
	Step    Step
	Done    int
	Total   int
	Elapsed time.Duration
	Err     error
}

// Reporter delivers scan progress to one callback. It calls the callback
// synchronously while holding its lock, so deliveries are serialized, never
// queued, and none outlives the scan. A nil *Reporter reports nothing.
type Reporter struct {
	fn    func(Event)
	start time.Time

	mu       sync.Mutex
	phase    Phase
	step     Step
	done     int
	total    int
	stride   int
	reported int
}

// NewReporter returns a Reporter for fn that measures elapsed time from start,
// or nil when fn is nil.
func NewReporter(fn func(Event), start time.Time) *Reporter {
	if fn == nil {
		return nil
	}
	return &Reporter{fn: fn, start: start}
}

// BeginPhase reports the start of phase p.
func (r *Reporter) BeginPhase(p Phase) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.phase, r.step = p, ""
	r.emit(Event{Kind: EventPhaseStarted})
}

// EndPhase reports that the current phase completed.
func (r *Reporter) EndPhase() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.emit(Event{Kind: EventPhaseFinished})
}

// BeginStep starts counting step s toward total, which may be UnknownTotal,
// and reports a count of zero.
func (r *Reporter) BeginStep(s Step, total int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.step, r.done, r.total, r.reported = s, 0, total, 0
	// The stride rounds up, so a step reports at most progressEventsPerStep
	// counts after its first.
	r.stride = 1
	if total > 0 {
		r.stride = 1 + (total-1)/progressEventsPerStep // ceiling without overflow
	}
	r.emitProgress()
}

// Advance adds n completed units to the current step and reports the count
// when it reaches the total or has advanced by a stride since the last report.
func (r *Reporter) Advance(n int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.done += n
	if r.done == r.total || r.done-r.reported >= r.stride {
		r.emitProgress()
	}
}

// Settle sets the current step's total and count to n and reports them, for a
// step whose work arrives in one blocking call.
func (r *Reporter) Settle(n int) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.done, r.total = n, n
	r.emitProgress()
}

// Finish reports the end of the scan's caller with its error, nil on success.
func (r *Reporter) Finish(err error) {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.emit(Event{Kind: EventFinished, Err: err})
}

func (r *Reporter) emitProgress() {
	r.reported = r.done
	r.emit(Event{Kind: EventProgress, Done: r.done, Total: r.total})
}

func (r *Reporter) emit(e Event) {
	e.Phase = r.phase
	if e.Kind == EventProgress {
		e.Step = r.step
	}
	e.Elapsed = time.Since(r.start)
	r.fn(e)
}

// kindNames spells each event kind as the public progress packages do.
var kindNames = map[EventKind]string{
	EventPhaseStarted:  "phase-started",
	EventProgress:      "progress",
	EventPhaseFinished: "phase-finished",
	EventFinished:      "finished",
}

// Name is the event kind's public name.
func (k EventKind) Name() string { return kindNames[k] }

// Outcome names how a call that reported progress ended: "completed" for no
// error, "canceled" for a context cancellation or deadline, and "failed"
// otherwise.
func Outcome(err error) string {
	switch {
	case err == nil:
		return "completed"
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return "canceled"
	default:
		return "failed"
	}
}

// Flush reports the current step's count if it has advanced since the last
// report, so a step that ends early or below its total still shows its
// confirmed work.
func (r *Reporter) Flush() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done != r.reported {
		r.emitProgress()
	}
}
