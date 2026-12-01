// Package maintain provides administrative format migration, index repair, and
// head recovery operations for Lode datasets.
//
// Pre-1.3.0 writer and retention binaries cache dataset settings after opening
// and cannot be fenced retroactively by manifest changes alone. A format 1.3.0
// writer commits format 1.3.0 on its first write to an existing dataset, so
// callers MUST stop and exclude every pre-1.3.0 process that can mutate the
// dataset, such as writers, retention, and dataset removal, before the earlier
// of that first commit and an in-place migration, or commit into a new
// dataset namespace when operational exclusion cannot be guaranteed.
//
// Experimental: this package is outside Lode's v1.0 compatibility promise
// (docs/plans/V1_API_DECISIONS.md D13). Its API may change in any release until
// it passes its stability gate.
package maintain

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/pithecene/lode/internal/datasetlayout"
	"github.com/pithecene/lode/internal/datasetscan"
	"github.com/pithecene/lode/internal/errs"
	"github.com/pithecene/lode/internal/partref"
	"github.com/pithecene/lode/internal/retry"
	"github.com/pithecene/lode/internal/storepath"
	"github.com/pithecene/lode/internal/validate"
	"github.com/pithecene/lode/lode"
)

// RecoveryAction describes the action taken by RecoverHead.
type RecoveryAction string

const (
	// RecoveryNone indicates the dataset head was already committed.
	RecoveryNone RecoveryAction = "none"
	// RecoveryCompletedStaged indicates a pending staged head commit was published.
	RecoveryCompletedStaged RecoveryAction = "completed-staged"
	// RecoveryCreatedPointer indicates a missing latest pointer was initialized from committed history.
	RecoveryCreatedPointer RecoveryAction = "created-pointer"
	// RecoveryRewoundAbandoned indicates an unrecoverable pending head was fenced and rewound to the newest committed snapshot.
	RecoveryRewoundAbandoned RecoveryAction = "rewound-abandoned"
)

// Option configures a maintenance operation.
type Option interface {
	apply(*config) error
}

type config struct {
	flat        bool
	dryRun      bool
	codecDesc   *string
	targetHead  lode.SnapshotID
	concurrency int
	retry       retry.Config
	progress    func(ProgressEvent)
	// reporter delivers progress during one MigrateIndexFirst call; nil when
	// the caller set no WithProgress.
	reporter *datasetscan.Reporter
}

type optionFunc func(*config) error

func (f optionFunc) apply(cfg *config) error { return f(cfg) }

// WithFlatPaths operates on a dataset stored under lode.WithFlatPaths().
func WithFlatPaths() Option {
	return optionFunc(func(cfg *config) error {
		cfg.flat = true
		return nil
	})
}

// WithDryRun previews a migration or recovery operation without mutating storage.
func WithDryRun() Option {
	return optionFunc(func(cfg *config) error {
		cfg.dryRun = true
		return nil
	})
}

// WithCodecDescription supplies the explicit codec_description to record when
// migrating a legacy format 1.0.0 dataset whose manifests omitted codec
// descriptions (for example, a Parquet schema).
func WithCodecDescription(desc string) Option {
	return optionFunc(func(cfg *config) error {
		cfg.codecDesc = &desc
		return nil
	})
}

// WithTargetHead selects the explicit terminal committed snapshot ID for
// RecoverHead when multiple disconnected or forked lineage tips exist.
func WithTargetHead(id lode.SnapshotID) Option {
	return optionFunc(func(cfg *config) error {
		if !storepath.Segment(string(id)) {
			return validate.Argument("WithTargetHead: snapshot ID %q is not %s", id, storepath.SegmentRule)
		}
		cfg.targetHead = id
		return nil
	})
}

// WithMaxConcurrency bounds the number of concurrent store calls performed
// during dataset scanning, promotion, and reference backfill (default 64).
func WithMaxConcurrency(n int) Option {
	return optionFunc(func(cfg *config) error {
		if n <= 0 {
			return validate.Argument("WithMaxConcurrency: limit must be positive, got %d", n)
		}
		cfg.concurrency = n
		return nil
	})
}

// WithRetry sets maximum CAS retries for activation commits or pointer updates.
func WithRetry(maxRetries int) Option {
	return optionFunc(func(cfg *config) error {
		if err := cfg.retry.SetMaxAttempts(maxRetries); err != nil {
			return validate.Argument("WithRetry: %v", err)
		}
		return nil
	})
}

// WithRetryBaseDelay sets the base backoff delay between CAS retries.
func WithRetryBaseDelay(d time.Duration) Option {
	return optionFunc(func(cfg *config) error {
		if err := cfg.retry.SetBaseDelay(d); err != nil {
			return validate.Argument("WithRetryBaseDelay: %v", err)
		}
		return nil
	})
}

// WithRetryMaxDelay sets the maximum backoff delay between CAS retries.
func WithRetryMaxDelay(d time.Duration) Option {
	return optionFunc(func(cfg *config) error {
		if err := cfg.retry.SetMaxDelay(d); err != nil {
			return validate.Argument("WithRetryMaxDelay: %v", err)
		}
		return nil
	})
}

// WithRetryJitter sets the jitter factor in [0.0, 1.0] for CAS retry backoff.
func WithRetryJitter(j float64) Option {
	return optionFunc(func(cfg *config) error {
		if err := cfg.retry.SetJitter(j); err != nil {
			return validate.Argument("WithRetryJitter: %v", err)
		}
		return nil
	})
}

// MigrationReport summarizes an index-first format migration run.
type MigrationReport struct {
	DatasetID            lode.DatasetID
	AlreadyMigrated      bool
	ActivationSnapshotID lode.SnapshotID
	HeadID               lode.SnapshotID
	PromotedManifests    int
	BackfilledReferences int
	SettledSnapshots     []lode.SnapshotID
	DryRun               bool
}

// RecoveryReport summarizes a RecoverHead operation.
type RecoveryReport struct {
	DatasetID      lode.DatasetID
	Action         RecoveryAction
	PreviousHeadID lode.SnapshotID
	HeadID         lode.SnapshotID
	DryRun         bool
}

// prepareStore applies opts, checks them with accept when it is not nil, and
// only then opens the store, so an option the operation refuses never runs
// the factory.
func prepareStore[S lode.Store](
	factory lode.Factory[S],
	id lode.DatasetID,
	opts []Option,
	accept func(config) error,
) (config, lode.Store, error) {
	cfg := config{concurrency: datasetscan.DefaultConcurrency, retry: retry.Default()}
	store, err := datasetscan.ResolveStore("maintain", factory, id, func() error {
		for _, opt := range opts {
			if validate.Nil(opt) {
				return validate.Argument("maintain: option must not be nil")
			}
			if err := opt.apply(&cfg); err != nil {
				return err
			}
		}
		if accept == nil {
			return nil
		}
		return accept(cfg)
	})
	if err != nil {
		return cfg, nil, err
	}
	return cfg, store, nil
}

// putIdempotent writes data at key, accepting an object already there with the
// same bytes. wrote reports whether this call created the object.
func putIdempotent(ctx context.Context, store lode.Store, key string, data []byte) (wrote bool, err error) {
	err = store.Put(ctx, key, bytes.NewReader(data))
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, lode.ErrPathExists) {
		return false, err
	}
	existing, rErr := datasetscan.ReadBytes(ctx, store, key)
	if rErr != nil {
		return false, rErr
	}
	if !bytes.Equal(existing, data) {
		return false, fmt.Errorf("lode: object %s already exists with divergent bytes: %w", key, lode.ErrPathExists)
	}
	return false, nil
}

const maintainFenceTimeout = 10 * time.Second

func reconcileMaintainRemoval(
	ctx context.Context,
	store lode.Store,
	pointerKey string,
	writtenKeys []string,
	writeErr error,
) error {
	checkCtx := ctx
	var cancel context.CancelFunc
	if writeErr != nil || ctx.Err() != nil {
		checkCtx, cancel = context.WithTimeout(context.WithoutCancel(ctx), maintainFenceTimeout)
		defer cancel()
	}
	_, _, fenceErr := datasetscan.ReadLatest(checkCtx, store, pointerKey)
	if errors.Is(fenceErr, lode.ErrRemoved) {
		cleanCtx, cCancel := context.WithTimeout(context.WithoutCancel(ctx), maintainFenceTimeout)
		defer cCancel()
		for _, k := range writtenKeys {
			errs.IgnoreError(deleteIgnoreAbsent(cleanCtx, store, k))
		}
		return errors.Join(fenceErr, writeErr)
	}
	if writeErr != nil {
		return writeErr
	}
	return fenceErr
}

func completeStagedCommit(
	ctx context.Context,
	store lode.Store,
	g datasetlayout.Grammar,
	ds lode.DatasetID,
	staged *datasetscan.StagedPending,
) error {
	pointerKey := g.LatestPointerPath(string(ds))
	var written []string
	var writeErr error
	if staged.Manifest.FormatVersion == "1.3.0" && staged.Manifest.Partitioner == "hive" {
		for _, part := range datasetscan.OwnedPartitions(g, ds, staged.ID, staged.Manifest.Objects) {
			refBytes, err := partref.EncodeReference(string(ds), string(staged.ID), part)
			if err != nil {
				writeErr = err
				break
			}
			refKey := g.ReferencePathInPartition(string(ds), string(staged.ID), part)
			written = append(written, refKey)
			if _, err := putIdempotent(ctx, store, refKey, refBytes); err != nil {
				writeErr = err
				break
			}
		}
	}
	if writeErr == nil {
		canonKey := g.ManifestPath(string(ds), string(staged.ID))
		written = append(written, canonKey)
		_, writeErr = putIdempotent(ctx, store, canonKey, staged.RawBytes)
	}
	if rErr := reconcileMaintainRemoval(ctx, store, pointerKey, written, writeErr); rErr != nil {
		if errors.Is(rErr, lode.ErrRemoved) {
			cleanCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), maintainFenceTimeout)
			defer cancel()
			errs.IgnoreError(deleteStagedDescending(cleanCtx, store, g, ds, staged))
		}
		return rErr
	}
	return deleteStagedDescending(ctx, store, g, ds, staged)
}

func deleteStagedDescending(
	ctx context.Context,
	store lode.Store,
	g datasetlayout.Grammar,
	ds lode.DatasetID,
	staged *datasetscan.StagedPending,
) error {
	for slot := staged.HighestSlot; slot >= 0; slot-- {
		p := g.StagedAttemptPath(string(ds), string(staged.ID), slot)
		if err := deleteIgnoreAbsent(ctx, store, p); err != nil {
			return err
		}
	}
	return deleteIgnoreAbsent(ctx, store, g.StagedManifestPath(string(ds), string(staged.ID)))
}

func deleteIgnoreAbsent(ctx context.Context, store lode.Store, key string) error {
	err := store.Delete(ctx, key)
	if errors.Is(err, lode.ErrNotFound) {
		return nil
	}
	return err
}
