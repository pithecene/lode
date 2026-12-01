package maintain

import (
	"errors"
	"time"

	"github.com/pithecene/lode/internal/datasetscan"
	"github.com/pithecene/lode/internal/history"
	"github.com/pithecene/lode/internal/validate"
)

// Phase names a stage of MigrateIndexFirst.
type Phase string

// Phases of MigrateIndexFirst, in the order it runs them. The scan's phases
// come first; a migration that completes a pending staged head first scans
// again and reports the scan's phases a second time.
const (
	// PhaseDiscovery reads the latest pointer and lists the dataset's keys.
	PhaseDiscovery Phase = Phase(datasetscan.PhaseDiscovery)
	// PhaseMetadata reads and validates the dataset's metadata objects.
	PhaseMetadata Phase = Phase(datasetscan.PhaseMetadata)
	// PhaseReconciliation resolves the head and reconciles the inventory.
	PhaseReconciliation Phase = Phase(datasetscan.PhaseReconciliation)
	// PhaseSettleExpiries deletes what interrupted expiries left behind.
	PhaseSettleExpiries Phase = "settle-expiries"
	// PhasePromoteManifests writes the canonical manifest of each
	// pre-canonical Hive snapshot.
	PhasePromoteManifests Phase = "promote-manifests"
	// PhaseBackfillReferences writes the missing partition references.
	PhaseBackfillReferences Phase = "backfill-references"
	// PhaseActivation commits the activation snapshot.
	PhaseActivation Phase = "activation"
	// PhaseIndexMarker writes index-complete.json on a Hive dataset.
	PhaseIndexMarker Phase = "index-marker"
)

// Step names the unit that a progress count measures within a phase.
type Step string

// Steps of MigrateIndexFirst. StepListedKeys counts store keys, the scan's
// other steps count completed scan operations, StepSettledSnapshots counts
// snapshots, and the writing steps count objects this call created, or in a
// dry run would create, against a planned total.
const (
	StepHeadPointer           Step = Step(datasetscan.StepHeadPointer)
	StepListedKeys            Step = Step(datasetscan.StepListedKeys)
	StepMetadataObjects       Step = Step(datasetscan.StepMetadataObjects)
	StepPreCanonicalManifests Step = Step(datasetscan.StepPreCanonicalManifests)
	StepIndexMarkerRead       Step = Step(datasetscan.StepIndexMarker)
	StepHeadResolution        Step = Step(datasetscan.StepHeadResolution)
	StepTombstonesChecked     Step = Step(datasetscan.StepTombstonesChecked)
	// StepSettledSnapshots counts snapshots whose expiry was settled.
	StepSettledSnapshots Step = "settled-snapshots"
	// StepPromotedManifests counts canonical manifests written.
	StepPromotedManifests Step = "promoted-manifests"
	// StepBackfilledReferences counts partition references written.
	StepBackfilledReferences Step = "backfilled-references"
	// StepActivationCommit counts the activation commit (total 1).
	StepActivationCommit Step = "activation-commit"
	// StepIndexMarkerWrite counts the index marker write (total 1).
	StepIndexMarkerWrite Step = "index-marker-write"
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

// Statuses of a finished MigrateIndexFirst.
const (
	// StatusCompleted reports that MigrateIndexFirst returned no error.
	StatusCompleted Status = "completed"
	// StatusFailed reports any other error, including an activation commit
	// whose outcome is uncertain. The report is partial.
	StatusFailed Status = "failed"
	// StatusCanceled reports that MigrateIndexFirst returned
	// context.Canceled or context.DeadlineExceeded. The report is partial.
	StatusCanceled Status = "canceled"
)

// UnknownTotal is the Total of a step whose amount of work is not yet known.
const UnknownTotal = datasetscan.UnknownTotal

// ProgressEvent reports the progress of one MigrateIndexFirst call.
type ProgressEvent struct {
	Kind  EventKind
	Phase Phase
	// Step and Done are set on EventProgress. Done counts the unit that Step
	// names: store keys for StepListedKeys, the scan operations completed for
	// the scan's other steps (a lookup that finds no object, or a head already
	// in the inventory, still counts),
	// snapshots for StepSettledSnapshots, and objects this call created for
	// the writing steps. An object already present with the same bytes, or a batch that a
	// concurrent expiry or removal makes moot, creates nothing, so a writing
	// step can end below its Total. Total is the step's planned total, or
	// UnknownTotal.
	Step  Step
	Done  int
	Total int
	// DryRun is WithDryRun: the writing steps then count the objects a live
	// run would create, including the activation commit and marker write, and
	// the call writes nothing.
	DryRun bool
	// Elapsed is the time since MigrateIndexFirst began reading storage.
	Elapsed time.Duration
	// Status and Err are set on EventFinished. Err is the error that
	// MigrateIndexFirst returns, nil when Status is StatusCompleted.
	Status Status
	Err    error
}

// WithProgress reports the progress of MigrateIndexFirst to fn.
//
// MigrateIndexFirst calls fn synchronously from its own goroutines, one call
// at a time, and returns only after the last call. A call blocks the
// migration while it runs, so fn must return promptly, must not panic, and
// must not call into this package. Reporting makes no store call and does
// not change the migration. To stop the migration, cancel its context; fn's
// return has no effect. A step's count advances in bounded increments (about
// 100 per step). The counts observe one migration; a concurrent writer or
// expiry can change the dataset between events. Once MigrateIndexFirst
// begins reading storage, its last event is one EventFinished; an argument
// error returned earlier reports no event. RecoverHead rejects this option.
func WithProgress(fn func(ProgressEvent)) Option {
	return optionFunc(func(cfg *config) error {
		if fn == nil {
			return validate.Argument("WithProgress: callback must not be nil")
		}
		cfg.progress = fn
		return nil
	})
}

func newReporter(fn func(ProgressEvent), dryRun bool) *datasetscan.Reporter {
	if fn == nil {
		return nil
	}
	return datasetscan.NewReporter(func(e datasetscan.Event) { fn(publicEvent(e, dryRun)) }, time.Now())
}

func publicEvent(e datasetscan.Event, dryRun bool) ProgressEvent {
	out := ProgressEvent{
		Kind:    EventKind(e.Kind.Name()),
		Phase:   Phase(e.Phase),
		Step:    Step(e.Step),
		Done:    e.Done,
		Total:   e.Total,
		DryRun:  dryRun,
		Elapsed: e.Elapsed,
	}
	if e.Kind == datasetscan.EventFinished {
		out.Status, out.Err = migrationStatus(e.Err), e.Err
	}
	return out
}

// migrationStatus is the outcome of a migration's error. An activation commit
// of uncertain outcome is a failure even when a cancellation caused it: the
// snapshot may or may not have committed, so neither "completed" nor a plain
// "canceled" describes it.
func migrationStatus(err error) Status {
	if errors.Is(err, history.ErrManifestUncertain) {
		return StatusFailed
	}
	return Status(datasetscan.Outcome(err))
}
