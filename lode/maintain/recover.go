package maintain

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/pithecene/lode/internal/datasetscan"
	"github.com/pithecene/lode/internal/errs"
	"github.com/pithecene/lode/internal/history"
	"github.com/pithecene/lode/internal/partref"
	"github.com/pithecene/lode/internal/storepath"
	"github.com/pithecene/lode/internal/validate"
	"github.com/pithecene/lode/lode"
)

// RecoverHead repairs a pending, pointerless, or abandoned dataset head:
//   - If latest names a committed snapshot, RecoverHead returns RecoveryNone.
//   - If latest names a pending commit with a valid staged manifest, RecoverHead
//     publishes its canonical manifest (and any missing 1.3.0 partition references)
//     and removes the staged copies (RecoveryCompletedStaged).
//   - If latest is missing alongside committed snapshots, RecoverHead creates
//     latest pointing to the terminal committed snapshot in parent-lineage
//     order (RecoveryCreatedPointer).
//   - If latest names an unrecoverable snapshot without a committed or staged
//     manifest, RecoverHead writes an aborted/<id>.json fence and atomically
//     rewinds latest to the terminal committed snapshot in parent-lineage
//     order (RecoveryRewoundAbandoned).
//
// When interior tombstone settlements or forked manifests leave multiple
// ambiguous terminal lineage tips, RecoverHead fails closed with
// lode.ErrHeadUncommitted unless disambiguated via WithTargetHead.
func RecoverHead[S lode.Store](
	ctx context.Context,
	factory lode.Factory[S],
	id lode.DatasetID,
	opts ...Option,
) (*RecoveryReport, error) {
	cfg, store, err := prepareStore(factory, id, opts, rejectProgress)
	if err != nil {
		return nil, err
	}
	inv, err := datasetscan.ScanWithConcurrency(ctx, store, id, cfg.flat, cfg.concurrency)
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
	target, err := resolveRecoveryTarget(inv, cfg.targetHead, "has no committed snapshots to recover")
	if err != nil {
		return nil, err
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
	target, err := resolveRecoveryTarget(inv, cfg.targetHead, fmt.Sprintf("has no committed parent behind abandoned head %s", abandoned))
	if err != nil {
		return nil, err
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
			errs.IgnoreError(deleteIgnoreAbsent(ctx, store, abortKey))
			return &RecoveryReport{DatasetID: inv.DatasetID, Action: RecoveryNone, HeadID: abandoned}, nil
		}
		staged, sErr := datasetscan.ProbeStaged(ctx, store, inv.DatasetID, abandoned, inv.Flat)
		if sErr != nil && !errors.Is(sErr, lode.ErrNotFound) {
			return nil, sErr
		}
		if sErr == nil {
			errs.IgnoreError(deleteIgnoreAbsent(ctx, store, abortKey))
			if err := completeStagedCommit(ctx, store, inv.Grammar, inv.DatasetID, staged); err != nil {
				return nil, err
			}
			return &RecoveryReport{
				DatasetID:      inv.DatasetID,
				Action:         RecoveryCompletedStaged,
				PreviousHeadID: abandoned,
				HeadID:         abandoned,
			}, nil
		}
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
		return fmt.Errorf("abort fence %s already exists with invalid content: %w", abortKey, errors.Join(vErr, lode.ErrPathExists))
	}
	return nil
}

func resolveRecoveryTarget(
	inv *datasetscan.Inventory,
	explicit lode.SnapshotID,
	emptyDetail string,
) (lode.SnapshotID, error) {
	if len(inv.Live) == 0 {
		return "", fmt.Errorf("lode: dataset %s %s: %w", inv.DatasetID, emptyDetail, lode.ErrNoSnapshots)
	}
	tips, segRoot, hasChild, err := analyzeLiveLineage(inv)
	if err != nil {
		return "", err
	}
	if explicit != "" {
		if _, ok := inv.Live[explicit]; !ok {
			return "", fmt.Errorf("lode: target head %s of dataset %s: %w", explicit, inv.DatasetID, lode.ErrNotFound)
		}
		if _, hasDescendant := hasChild[explicit]; hasDescendant {
			return "", validate.Argument("WithTargetHead: snapshot %s has live descendant commits", explicit)
		}
		return explicit, nil
	}
	return selectUniqueLineageTip(inv, tips, segRoot)
}

func analyzeLiveLineage(
	inv *datasetscan.Inventory,
) (tips []lode.SnapshotID, segRoot map[lode.SnapshotID]lode.SnapshotID, hasChild map[lode.SnapshotID]struct{}, err error) {
	hasChild = make(map[lode.SnapshotID]struct{}, len(inv.Live))
	for _, m := range inv.Live {
		if m.ParentSnapshotID != "" {
			if _, liveParent := inv.Live[m.ParentSnapshotID]; liveParent {
				hasChild[m.ParentSnapshotID] = struct{}{}
			}
		}
	}
	segRoot = make(map[lode.SnapshotID]lode.SnapshotID, len(inv.Live))
	for id := range inv.Live {
		root, cErr := findSegmentRoot(inv, id)
		if cErr != nil {
			return nil, nil, nil, cErr
		}
		segRoot[id] = root
		if _, nonTerminal := hasChild[id]; !nonTerminal {
			tips = append(tips, id)
		}
	}
	slices.Sort(tips)
	return tips, segRoot, hasChild, nil
}

func findSegmentRoot(inv *datasetscan.Inventory, start lode.SnapshotID) (lode.SnapshotID, error) {
	seen := make(map[lode.SnapshotID]struct{})
	cur := start
	for {
		if _, dup := seen[cur]; dup {
			return "", fmt.Errorf("lode: dataset %s has parent cycle at %s: %w", inv.DatasetID, cur, lode.ErrManifestInvalid)
		}
		seen[cur] = struct{}{}
		parent := inv.Live[cur].ParentSnapshotID
		if parent == "" {
			return cur, nil
		}
		if _, ok := inv.Live[parent]; !ok {
			return cur, nil
		}
		cur = parent
	}
}

func selectUniqueLineageTip(
	inv *datasetscan.Inventory,
	tips []lode.SnapshotID,
	segRoot map[lode.SnapshotID]lode.SnapshotID,
) (lode.SnapshotID, error) {
	if len(tips) == 1 {
		return tips[0], nil
	}
	genesisTips := 0
	postTombstone := 0
	for _, t := range tips {
		rootParent := inv.Live[segRoot[t]].ParentSnapshotID
		if rootParent == "" {
			genesisTips++
		} else if _, tomb := inv.Tombstones[rootParent]; tomb {
			postTombstone++
		}
	}
	candidates := tips
	if postTombstone > 0 && genesisTips == 1 {
		candidates = make([]lode.SnapshotID, 0, len(tips)-1)
		for _, t := range tips {
			if inv.Live[segRoot[t]].ParentSnapshotID != "" {
				candidates = append(candidates, t)
			}
		}
	}
	if len(candidates) == 1 {
		return candidates[0], nil
	}
	return "", fmt.Errorf("lode: dataset %s has ambiguous candidate heads %v; pass maintain.WithTargetHead: %w", inv.DatasetID, candidates, lode.ErrHeadUncommitted)
}

// rejectProgress refuses WithProgress, which reports MigrateIndexFirst only.
func rejectProgress(cfg config) error {
	if cfg.progress != nil {
		return validate.Argument("maintain: WithProgress applies to MigrateIndexFirst, not RecoverHead")
	}
	return nil
}
