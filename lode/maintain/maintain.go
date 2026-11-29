// Package maintain provides administrative format migration, index repair, and
// head recovery operations for Lode datasets.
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
	"github.com/pithecene/lode/internal/partref"
	"github.com/pithecene/lode/internal/retry"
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
	flat      bool
	dryRun    bool
	codecDesc *string
	retry     retry.Config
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

func prepareStore[S lode.Store](
	factory lode.Factory[S],
	id lode.DatasetID,
	opts []Option,
) (config, lode.Store, error) {
	cfg := config{retry: retry.Default()}
	store, err := datasetscan.ResolveStore("maintain", factory, id, func() error {
		for _, opt := range opts {
			if validate.Nil(opt) {
				return validate.Argument("maintain: option must not be nil")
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

func putIdempotent(ctx context.Context, store lode.Store, key string, data []byte) error {
	err := store.Put(ctx, key, bytes.NewReader(data))
	if err == nil {
		return nil
	}
	if !errors.Is(err, lode.ErrPathExists) {
		return err
	}
	existing, rErr := datasetscan.ReadBytes(ctx, store, key)
	if rErr != nil {
		return rErr
	}
	if !bytes.Equal(existing, data) {
		return fmt.Errorf("lode: object %s already exists with divergent bytes: %w", key, lode.ErrPathExists)
	}
	return nil
}

func completeStagedCommit(
	ctx context.Context,
	store lode.Store,
	g datasetlayout.Grammar,
	ds lode.DatasetID,
	staged *datasetscan.StagedPending,
) error {
	if staged.Manifest.FormatVersion == "1.3.0" && staged.Manifest.Partitioner == "hive" {
		for _, part := range datasetscan.OwnedPartitions(g, ds, staged.ID, staged.Manifest.Objects) {
			refBytes, err := partref.EncodeReference(string(ds), string(staged.ID), part)
			if err != nil {
				return err
			}
			refKey := g.ReferencePathInPartition(string(ds), string(staged.ID), part)
			if err := putIdempotent(ctx, store, refKey, refBytes); err != nil {
				return err
			}
		}
	}
	canonKey := g.ManifestPath(string(ds), string(staged.ID))
	if err := putIdempotent(ctx, store, canonKey, staged.RawBytes); err != nil {
		return err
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
