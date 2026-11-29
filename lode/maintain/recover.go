package maintain

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/pithecene/lode/internal/datasetscan"
	"github.com/pithecene/lode/internal/history"
	"github.com/pithecene/lode/internal/partref"
	"github.com/pithecene/lode/internal/storepath"
	"github.com/pithecene/lode/lode"
)

// RecoverHead repairs a pending, pointerless, or abandoned dataset head:
//   - If latest names a committed snapshot, RecoverHead returns RecoveryNone.
//   - If latest names a pending commit with a valid staged manifest, RecoverHead
//     publishes its canonical manifest (and any missing 1.3.0 partition references)
//     and removes the staged copies (RecoveryCompletedStaged).
//   - If latest is missing alongside committed snapshots, RecoverHead creates
//     latest pointing to the newest non-expired committed snapshot (RecoveryCreatedPointer).
//   - If latest names an unrecoverable snapshot without a committed or staged
//     manifest, RecoverHead writes an aborted/<id>.json fence and atomically
//     rewinds latest to the newest committed snapshot (RecoveryRewoundAbandoned).
func RecoverHead[S lode.Store](
	ctx context.Context,
	factory lode.Factory[S],
	id lode.DatasetID,
	opts ...Option,
) (*RecoveryReport, error) {
	cfg, store, err := prepareStore(factory, id, opts)
	if err != nil {
		return nil, err
	}
	inv, err := datasetscan.Scan(ctx, store, id, cfg.flat)
	if err != nil {
		return nil, err
	}
	switch inv.HeadState {
	case datasetscan.HeadCommitted:
		return &RecoveryReport{
			DatasetID: id,
			Action:    RecoveryNone,
			HeadID:    inv.HeadID,
			DryRun:    cfg.dryRun,
		}, nil
	case datasetscan.HeadPendingRecoverable:
		return recoverStaged(ctx, store, inv, cfg)
	case datasetscan.HeadPointerless:
		return recoverPointerless(ctx, store, inv, cfg)
	default:
		return recoverAbandoned(ctx, store, inv, cfg)
	}
}

func recoverStaged(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	cfg config,
) (*RecoveryReport, error) {
	if !cfg.dryRun {
		if err := completeStagedCommit(ctx, store, inv.Grammar, inv.DatasetID, inv.StagedHead); err != nil {
			return nil, err
		}
	}
	return &RecoveryReport{
		DatasetID:      inv.DatasetID,
		Action:         RecoveryCompletedStaged,
		PreviousHeadID: inv.HeadID,
		HeadID:         inv.HeadID,
		DryRun:         cfg.dryRun,
	}, nil
}

func recoverPointerless(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	cfg config,
) (*RecoveryReport, error) {
	target, ok := newestLiveSnapshot(inv)
	if !ok {
		return nil, fmt.Errorf("lode: dataset %s has no committed snapshots to recover: %w", inv.DatasetID, lode.ErrNoSnapshots)
	}
	if !cfg.dryRun {
		pointer := inv.Grammar.LatestPointerPath(string(inv.DatasetID))
		if err := store.CompareAndSwap(ctx, pointer, "", string(target)); err != nil {
			return nil, err
		}
	}
	return &RecoveryReport{
		DatasetID: inv.DatasetID,
		Action:    RecoveryCreatedPointer,
		HeadID:    target,
		DryRun:    cfg.dryRun,
	}, nil
}

func recoverAbandoned(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	cfg config,
) (*RecoveryReport, error) {
	abandoned := inv.HeadID
	if !storepath.Segment(string(abandoned)) || !history.IsGeneratedID(abandoned) {
		return nil, fmt.Errorf("lode: dataset %s latest pointer %q is not a valid snapshot ID: %w", inv.DatasetID, abandoned, lode.ErrManifestInvalid)
	}
	if !cfg.dryRun {
		abortKey := inv.Grammar.AbortedPath(string(inv.DatasetID), string(abandoned))
		if err := putAbortFence(ctx, store, abortKey, inv.DatasetID, abandoned); err != nil {
			return nil, err
		}
		canonPresent, err := store.Exists(ctx, inv.Grammar.ManifestPath(string(inv.DatasetID), string(abandoned)))
		if err != nil {
			return nil, err
		}
		if canonPresent {
			return &RecoveryReport{DatasetID: inv.DatasetID, Action: RecoveryNone, HeadID: abandoned}, nil
		}
	}
	target, ok := newestLiveSnapshot(inv)
	if !ok {
		return nil, fmt.Errorf("lode: dataset %s has no committed parent behind abandoned head %s: %w", inv.DatasetID, abandoned, lode.ErrNoSnapshots)
	}
	if !cfg.dryRun {
		pointer := inv.Grammar.LatestPointerPath(string(inv.DatasetID))
		if err := store.CompareAndSwap(ctx, pointer, string(abandoned), string(target)); err != nil {
			return nil, err
		}
	}
	return &RecoveryReport{
		DatasetID:      inv.DatasetID,
		Action:         RecoveryRewoundAbandoned,
		PreviousHeadID: abandoned,
		HeadID:         target,
		DryRun:         cfg.dryRun,
	}, nil
}

func putAbortFence(ctx context.Context, store lode.Store, abortKey string, ds lode.DatasetID, id lode.SnapshotID) error {
	abortBytes, err := partref.EncodeAbortedCommit(string(ds), string(id), time.Now().UTC())
	if err != nil {
		return err
	}
	putErr := store.Put(ctx, abortKey, bytes.NewReader(abortBytes))
	if putErr == nil {
		return nil
	}
	if !errors.Is(putErr, lode.ErrPathExists) {
		return putErr
	}
	existing, rErr := datasetscan.ReadBytes(ctx, store, abortKey)
	if rErr != nil {
		return rErr
	}
	if _, vErr := partref.DecodeAbortedCommit(existing, string(ds), string(id)); vErr != nil {
		return fmt.Errorf("lode: abort fence %s already exists with invalid content: %w", abortKey, errors.Join(vErr, lode.ErrPathExists))
	}
	return nil
}

func newestLiveSnapshot(inv *datasetscan.Inventory) (lode.SnapshotID, bool) {
	if len(inv.Live) == 0 {
		return "", false
	}
	ids := make([]lode.SnapshotID, 0, len(inv.Live))
	for id := range inv.Live {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	return ids[len(ids)-1], true
}
