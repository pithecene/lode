package inspect

import (
	"context"
	"errors"
	"time"

	"github.com/pithecene/lode/internal/datasetscan"
	"github.com/pithecene/lode/internal/validate"
)

// Phase names a stage of VerifyDataset.
type Phase string

// Phases of VerifyDataset, in the order it runs them.
const (
	// PhaseDiscovery reads the latest pointer and lists the dataset's keys.
	PhaseDiscovery Phase = Phase(datasetscan.PhaseDiscovery)
	// PhaseMetadata reads and validates tombstones, canonical manifests,
	// partition references, pre-canonical manifests, and the index marker.
	PhaseMetadata Phase = Phase(datasetscan.PhaseMetadata)
	// PhaseReconciliation resolves the head, checks tombstones against the
	// manifest copies they expire, and reconciles the inventory.
	PhaseReconciliation Phase = Phase(datasetscan.PhaseReconciliation)
)

// Step names the unit that a progress count measures within a phase.
type Step string

// Steps of VerifyDataset. Each count is of the step's own unit, never of
// committed snapshots.
const (
	// StepHeadPointer counts the latest pointer read (total 1).
	StepHeadPointer Step = Step(datasetscan.StepHeadPointer)
	// StepListedKeys counts the store keys under the dataset. Its total is
	// unknown until the store's listing returns.
	StepListedKeys Step = Step(datasetscan.StepListedKeys)
	// StepMetadataObjects counts the tombstones, canonical manifests, and
	// partition references that the listing names.
	StepMetadataObjects Step = Step(datasetscan.StepMetadataObjects)
	// StepPreCanonicalManifests counts the partition manifest copies read for
	// snapshots without a canonical manifest.
	StepPreCanonicalManifests Step = Step(datasetscan.StepPreCanonicalManifests)
	// StepIndexMarker counts the index marker read of a Hive dataset (total 1).
	StepIndexMarker Step = Step(datasetscan.StepIndexMarker)
	// StepHeadResolution counts the resolution of the head pointer's state
	// (total 1).
	StepHeadResolution Step = Step(datasetscan.StepHeadResolution)
	// StepTombstonesChecked counts tombstones checked against the manifests
	// they expire. One tombstone may need several manifest reads, or none.
	StepTombstonesChecked Step = Step(datasetscan.StepTombstonesChecked)
)

// EventKind classifies a ProgressEvent.
type EventKind string

// Event kinds.
const (
	// EventPhaseStarted reports that a phase began.
	EventPhaseStarted EventKind = "phase-started"
	// EventProgress reports the count of a step.
	EventProgress EventKind = "progress"
	// EventPhaseFinished reports that a phase completed. A failed or canceled
	// phase reports none.
	EventPhaseFinished EventKind = "phase-finished"
	// EventFinished is the last event of a call and carries its Status.
	EventFinished EventKind = "finished"
)

// Status is the outcome that an EventFinished reports.
type Status string

// Statuses of a finished VerifyDataset.
const (
	// StatusCompleted reports that VerifyDataset returned a report.
	StatusCompleted Status = "completed"
	// StatusFailed reports that VerifyDataset returned an error other than
	// a context cancellation or deadline.
	StatusFailed Status = "failed"
	// StatusCanceled reports that VerifyDataset returned context.Canceled or
	// context.DeadlineExceeded.
	StatusCanceled Status = "canceled"
)

// UnknownTotal is the Total of a step whose amount of work is not yet known.
const UnknownTotal = datasetscan.UnknownTotal

// ProgressEvent reports the progress of one VerifyDataset call.
type ProgressEvent struct {
	Kind  EventKind
	Phase Phase
	// Step and Done are set on EventProgress. Total is the step's total, or
	// UnknownTotal.
	Step  Step
	Done  int
	Total int
	// Elapsed is the time since VerifyDataset began reading storage.
	Elapsed time.Duration
	// Status and Err are set on EventFinished. Err is the error that
	// VerifyDataset returns, nil when Status is StatusCompleted.
	Status Status
	Err    error
}

// WithProgress reports the progress of VerifyDataset to fn.
//
// VerifyDataset calls fn synchronously from its own goroutines, one call at a
// time, and returns only after the last call. A call blocks the inspection
// while it runs, so fn must return promptly, must not panic, and must not call
// VerifyDataset. Reporting reads no storage and does not change the report.
// To stop the inspection, cancel its context; fn's return has no effect.
// A step's count advances in bounded increments (about 100 per step), and the
// listing step reports only before and after the store's listing returns.
// Once VerifyDataset begins reading storage, its last event is one
// EventFinished; an argument error returned earlier reports no event.
func WithProgress(fn func(ProgressEvent)) Option {
	return optionFunc(func(cfg *config) error {
		if fn == nil {
			return validate.Argument("WithProgress: callback must not be nil")
		}
		cfg.progress = fn
		return nil
	})
}

func newReporter(fn func(ProgressEvent)) *datasetscan.Reporter {
	if fn == nil {
		return nil
	}
	return datasetscan.NewReporter(func(e datasetscan.Event) { fn(publicEvent(e)) }, time.Now())
}

func publicEvent(e datasetscan.Event) ProgressEvent {
	out := ProgressEvent{
		Kind:    eventKinds[e.Kind],
		Phase:   Phase(e.Phase),
		Step:    Step(e.Step),
		Done:    e.Done,
		Total:   e.Total,
		Elapsed: e.Elapsed,
	}
	if e.Kind == datasetscan.EventFinished {
		out.Status, out.Err = finishedStatus(e.Err), e.Err
	}
	return out
}

var eventKinds = map[datasetscan.EventKind]EventKind{
	datasetscan.EventPhaseStarted:  EventPhaseStarted,
	datasetscan.EventProgress:      EventProgress,
	datasetscan.EventPhaseFinished: EventPhaseFinished,
	datasetscan.EventFinished:      EventFinished,
}

func finishedStatus(err error) Status {
	switch {
	case err == nil:
		return StatusCompleted
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return StatusCanceled
	default:
		return StatusFailed
	}
}
