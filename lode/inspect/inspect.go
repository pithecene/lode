// Package inspect provides read-only verification, structural integrity checks,
// and metadata reporting for Lode datasets.
//
// Experimental: this package is outside Lode's v1.0 compatibility promise
// (docs/plans/V1_API_DECISIONS.md D13). Its API may change in any release until
// it passes its stability gate.
package inspect

import (
	"context"
	"io"

	"github.com/pithecene/lode/internal/datasetscan"
	"github.com/pithecene/lode/internal/validate"
	"github.com/pithecene/lode/lode"
)

// HeadState classifies the state of a dataset's latest head pointer.
type HeadState string

const (
	// HeadCommitted indicates latest names a live committed snapshot.
	HeadCommitted HeadState = HeadState(datasetscan.HeadCommitted)
	// HeadPendingRecoverable indicates latest names a pending commit with a valid staged manifest.
	HeadPendingRecoverable HeadState = HeadState(datasetscan.HeadPendingRecoverable)
	// HeadPendingUnrecoverable indicates latest names a snapshot lacking both committed and staged manifests.
	HeadPendingUnrecoverable HeadState = HeadState(datasetscan.HeadPendingUnrecoverable)
	// HeadPointerless indicates the dataset has objects without a latest pointer.
	HeadPointerless HeadState = HeadState(datasetscan.HeadPointerless)
)

// Option configures an inspection call.
type Option interface {
	apply(*config) error
}

type config struct {
	flat        bool
	concurrency int
	progress    func(ProgressEvent)
}

type optionFunc func(*config) error

func (f optionFunc) apply(cfg *config) error { return f(cfg) }

// WithFlatPaths inspects a dataset stored under lode.WithFlatPaths().
func WithFlatPaths() Option {
	return optionFunc(func(cfg *config) error {
		cfg.flat = true
		return nil
	})
}

// WithMaxConcurrency bounds the number of concurrent store reads performed
// during dataset inspection (default 64).
func WithMaxConcurrency(n int) Option {
	return optionFunc(func(cfg *config) error {
		if n <= 0 {
			return validate.Argument("WithMaxConcurrency: limit must be positive, got %d", n)
		}
		cfg.concurrency = n
		return nil
	})
}

// MissingReference identifies a live Hive snapshot lacking a partition reference
// in an owned partition.
type MissingReference struct {
	SnapshotID lode.SnapshotID
	Partition  lode.PartitionPath
}

// Issue describes an integrity or format violation found during inspection.
type Issue struct {
	Kind       string
	Path       string
	SnapshotID lode.SnapshotID
	Detail     string
}

// DatasetReport summarizes the structural state and index completeness of a dataset.
type DatasetReport struct {
	DatasetID            lode.DatasetID
	Partitioned          bool
	Flat                 bool
	HeadID               lode.SnapshotID
	HeadState            HeadState
	IndexComplete        bool
	IndexMarkerPresent   bool
	FormatVersions       []string
	PublicationProtocols []string
	CommittedSnapshots   int
	CanonicalManifests   int
	PreCanonical         []lode.SnapshotID
	MissingReferences    []MissingReference
	PendingStaged        []lode.SnapshotID
	Tombstones           int
	IncompleteExpiries   []lode.SnapshotID
	OrphanObjects        []string
	Issues               []Issue
}

// Healthy reports whether the dataset has a committed head, zero structural
// issues, zero incomplete expiries, and complete canonical/partition indexing.
func (r *DatasetReport) Healthy() bool {
	return r != nil &&
		r.HeadState == HeadCommitted &&
		len(r.Issues) == 0 &&
		len(r.PreCanonical) == 0 &&
		len(r.MissingReferences) == 0 &&
		len(r.IncompleteExpiries) == 0
}

// VerifyDataset inspects dataset id in the store opened by factory without
// mutating storage.
func VerifyDataset[S lode.ObjectStore](
	ctx context.Context,
	factory lode.Factory[S],
	id lode.DatasetID,
	opts ...Option,
) (*DatasetReport, error) {
	cfg, store, err := prepareVerify(factory, id, opts)
	if err != nil {
		return nil, err
	}
	progress := newReporter(cfg.progress)
	rep, err := verify(ctx, store, id, cfg, progress)
	progress.Finish(err)
	return rep, err
}

func verify(ctx context.Context, store lode.ObjectStore, id lode.DatasetID, cfg config, progress *datasetscan.Reporter) (*DatasetReport, error) {
	inv, err := datasetscan.ScanWithProgress(ctx, readOnlyStore{ObjectStore: store}, id, cfg.flat, cfg.concurrency, progress)
	if err != nil {
		return nil, err
	}
	// A cancellation from the last phase's finish callback still stops the
	// call: the caller cancels the context to stop it, and no store call
	// remains to surface that.
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return buildReport(inv)
}

func prepareVerify[S lode.ObjectStore](
	factory lode.Factory[S],
	id lode.DatasetID,
	opts []Option,
) (config, lode.ObjectStore, error) {
	cfg := config{concurrency: datasetscan.DefaultConcurrency}
	store, err := datasetscan.ResolveStore("inspect", factory, id, func() error {
		for _, opt := range opts {
			if validate.Nil(opt) {
				return validate.Argument("inspect: option must not be nil")
			}
			if err := opt.apply(&cfg); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return cfg, nil, err
	}
	return cfg, store, nil
}

func buildReport(inv *datasetscan.Inventory) (*DatasetReport, error) {
	rep := &DatasetReport{
		DatasetID:            inv.DatasetID,
		Partitioned:          inv.Partitioned,
		Flat:                 inv.Flat,
		HeadID:               inv.HeadID,
		HeadState:            HeadState(inv.HeadState),
		IndexMarkerPresent:   inv.IndexMarkerPresent,
		FormatVersions:       inv.FormatVersions,
		PublicationProtocols: inv.Protocols,
		CommittedSnapshots:   len(inv.Live),
		CanonicalManifests:   len(inv.Canonical),
		PendingStaged:        inv.PendingStaged,
		Tombstones:           len(inv.Tombstones),
		IncompleteExpiries:   inv.IncompleteExpiries,
		OrphanObjects:        inv.OrphanObjects,
	}
	for _, pc := range inv.PreCanonical {
		rep.PreCanonical = append(rep.PreCanonical, pc.ID)
	}
	for _, mr := range inv.MissingRefs {
		pp, err := lode.ParsePartitionPath(mr.Partition)
		if err != nil {
			return nil, err
		}
		rep.MissingReferences = append(rep.MissingReferences, MissingReference{
			SnapshotID: mr.SnapshotID,
			Partition:  pp,
		})
	}
	for _, iss := range inv.Issues {
		rep.Issues = append(rep.Issues, Issue{
			Kind:       iss.Kind,
			Path:       iss.Path,
			SnapshotID: iss.SnapshotID,
			Detail:     iss.Detail,
		})
	}
	rep.IndexComplete = computeIndexComplete(inv, rep)
	return rep, nil
}

func computeIndexComplete(inv *datasetscan.Inventory, rep *DatasetReport) bool {
	if !inv.Partitioned {
		return len(rep.Issues) == 0
	}
	markerOrHead := inv.IndexMarkerValid || (inv.HeadManifest != nil && inv.HeadManifest.PartitionIndex == lode.PartitionIndexComplete)
	return markerOrHead && len(rep.PreCanonical) == 0 && len(rep.MissingReferences) == 0 && len(rep.Issues) == 0
}

type readOnlyStore struct {
	lode.ObjectStore
}

func (readOnlyStore) Put(context.Context, string, io.Reader) error { return lode.ErrReadOnly }
func (readOnlyStore) Delete(context.Context, string) error         { return lode.ErrReadOnly }
