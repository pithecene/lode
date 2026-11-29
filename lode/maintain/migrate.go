package maintain

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/pithecene/lode/internal/datasetlayout"
	"github.com/pithecene/lode/internal/datasetscan"
	"github.com/pithecene/lode/internal/errs"
	"github.com/pithecene/lode/internal/history"
	"github.com/pithecene/lode/internal/partref"
	"github.com/pithecene/lode/lode"
)

// MigrateIndexFirst upgrades a pre-1.3.0 dataset (formats 1.0.0, 1.1.0, or
// 1.2.0) to format 1.3.0 publication semantics ("index-first-v1" on Hive
// layouts, "canonical-v1" on unpartitioned layouts).
//
// On Hive datasets, MigrateIndexFirst settles interrupted expiries, promotes
// pre-canonical partition manifests to canonical segments/<id>/manifest.json
// paths, backfills missing lode-partition-ref@1.0.0 reference objects, verifies
// no incompatible pre-1.3.0 commit occurred concurrently, commits an activation
// snapshot setting partition_index="complete", and persists index-complete.json.
func MigrateIndexFirst[S lode.Store](
	ctx context.Context,
	factory lode.Factory[S],
	id lode.DatasetID,
	opts ...Option,
) (*MigrationReport, error) {
	cfg, store, err := prepareStore(factory, id, opts)
	if err != nil {
		return nil, err
	}
	inv, err := scanForMigration(ctx, store, id, cfg)
	if err != nil {
		return nil, err
	}
	rep := &MigrationReport{DatasetID: id, HeadID: inv.HeadID, DryRun: cfg.dryRun}
	if err := settleTombstonedSnapshots(ctx, store, inv, cfg.dryRun, rep); err != nil {
		return rep, err
	}
	if !inv.Partitioned {
		return migrateUnpartitioned(ctx, store, inv, cfg, rep)
	}
	return migrateHive(ctx, store, inv, cfg, rep)
}

func scanForMigration(
	ctx context.Context,
	store lode.Store,
	id lode.DatasetID,
	cfg config,
) (*datasetscan.Inventory, error) {
	inv, err := datasetscan.Scan(ctx, store, id, cfg.flat)
	if err != nil {
		return nil, err
	}
	if len(inv.Issues) > 0 {
		return nil, fmt.Errorf("lode: dataset %s has integrity issue at %s (%s): %w", id, inv.Issues[0].Path, inv.Issues[0].Detail, lode.ErrManifestInvalid)
	}
	if inv.HeadState == datasetscan.HeadPendingRecoverable && !cfg.dryRun {
		if err := completeStagedCommit(ctx, store, inv.Grammar, id, inv.StagedHead); err != nil {
			return nil, err
		}
		inv, err = datasetscan.Scan(ctx, store, id, cfg.flat)
		if err != nil {
			return nil, err
		}
	}
	if inv.HeadState == datasetscan.HeadPendingRecoverable && cfg.dryRun {
		inv.HeadManifest = inv.StagedHead.Manifest
		inv.Live[inv.HeadID] = inv.StagedHead.Manifest
		inv.HeadState = datasetscan.HeadCommitted
	}
	if inv.HeadState != datasetscan.HeadCommitted || inv.HeadManifest == nil {
		return nil, fmt.Errorf("lode: dataset %s head %q is not committed (run RecoverHead first): %w", id, inv.HeadID, lode.ErrHeadUncommitted)
	}
	return inv, nil
}

func settleTombstonedSnapshots(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	dryRun bool,
	rep *MigrationReport,
) error {
	for _, id := range inv.IncompleteExpiries {
		if id == inv.HeadID {
			continue
		}
		if !dryRun {
			if err := deleteTombstonedArtifacts(ctx, store, inv, id); err != nil {
				return err
			}
		}
		rep.SettledSnapshots = append(rep.SettledSnapshots, id)
	}
	return nil
}

func deleteTombstonedArtifacts(ctx context.Context, store lode.Store, inv *datasetscan.Inventory, id lode.SnapshotID) error {
	ds := string(inv.DatasetID)
	paths := []string{inv.Grammar.ManifestPath(ds, string(id))}
	paths = append(paths, inv.LegacyPartManifest[id]...)
	for part := range inv.RefsBySnap[id] {
		paths = append(paths, inv.Grammar.ReferencePathInPartition(ds, string(id), part))
	}
	for _, obj := range inv.Tombstones[id].Objects {
		if inv.Grammar.IsObjectOf(ds, string(id), datasetlayout.DataLeaf, obj.Path) {
			paths = append(paths, obj.Path)
		}
	}
	paths = append(paths, inv.DataBySnap[id]...)
	for _, p := range paths {
		if err := deleteIgnoreAbsent(ctx, store, p); err != nil {
			return err
		}
	}
	return nil
}

func migrateUnpartitioned(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	cfg config,
	rep *MigrationReport,
) (*MigrationReport, error) {
	head := inv.HeadManifest
	codecDesc, err := resolveCodecDescription(head, cfg)
	if err != nil {
		return rep, err
	}
	if head.FormatVersion == "1.3.0" && head.PublicationProtocol == lode.PublicationProtocolCanonical && len(rep.SettledSnapshots) == 0 {
		rep.AlreadyMigrated = true
		return rep, nil
	}
	if cfg.dryRun {
		return rep, nil
	}
	actID, err := commitActivation(ctx, store, inv, cfg, nil, codecDesc)
	if err != nil {
		return rep, err
	}
	rep.ActivationSnapshotID = actID
	rep.HeadID = actID
	return rep, nil
}

func migrateHive(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	cfg config,
	rep *MigrationReport,
) (*MigrationReport, error) {
	codecDesc, err := resolveCodecDescription(inv.HeadManifest, cfg)
	if err != nil {
		return rep, err
	}
	if err := repairHiveHistory(ctx, store, inv, cfg.dryRun, rep); err != nil {
		return rep, err
	}
	head := inv.HeadManifest
	if isHiveAlreadyComplete(inv, head, rep) {
		rep.AlreadyMigrated = true
		return rep, nil
	}
	keys, err := resolveHiveKeys(inv)
	if err != nil {
		return rep, err
	}
	if cfg.dryRun {
		return rep, nil
	}
	return activateHiveIndex(ctx, store, inv, cfg, keys, codecDesc, rep)
}

func resolveCodecDescription(head *lode.Manifest, cfg config) (string, error) {
	if head.Codec == "" {
		if cfg.codecDesc != nil && *cfg.codecDesc != "" {
			return "", fmt.Errorf("lode: blob dataset %s cannot record codec_description %q: %w", head.DatasetID, *cfg.codecDesc, lode.ErrSettingsMismatch)
		}
		return "", nil
	}
	if head.FormatVersion == "1.0.0" {
		if cfg.codecDesc != nil {
			return *cfg.codecDesc, nil
		}
		if head.Codec == "jsonl" {
			return "", nil
		}
		return "", fmt.Errorf("lode: format 1.0.0 dataset %s uses codec %q without codec_description; pass maintain.WithCodecDescription: %w", head.DatasetID, head.Codec, lode.ErrSettingsMismatch)
	}
	if cfg.codecDesc != nil && *cfg.codecDesc != head.CodecDescription {
		return "", fmt.Errorf("lode: dataset %s records codec_description %q, got %q: %w", head.DatasetID, head.CodecDescription, *cfg.codecDesc, lode.ErrSettingsMismatch)
	}
	return head.CodecDescription, nil
}

func repairHiveHistory(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	dryRun bool,
	rep *MigrationReport,
) error {
	if err := promotePreCanonical(ctx, store, inv, dryRun, rep); err != nil {
		return err
	}
	return backfillReferences(ctx, store, inv, dryRun, rep)
}

func activateHiveIndex(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	cfg config,
	keys []string,
	codecDesc string,
	rep *MigrationReport,
) (*MigrationReport, error) {
	actID, err := commitActivation(ctx, store, inv, cfg, keys, codecDesc)
	if err != nil {
		return rep, err
	}
	if err := writeIndexCompleteMarker(ctx, store, inv.Grammar, inv.DatasetID, actID); err != nil {
		return rep, err
	}
	rep.ActivationSnapshotID = actID
	rep.HeadID = actID
	return rep, nil
}

func isHiveAlreadyComplete(inv *datasetscan.Inventory, head *lode.Manifest, rep *MigrationReport) bool {
	return head.FormatVersion == "1.3.0" &&
		head.PublicationProtocol == lode.PublicationProtocolIndexFirst &&
		head.PartitionIndex == lode.PartitionIndexComplete &&
		inv.IndexMarkerValid &&
		rep.PromotedManifests == 0 &&
		rep.BackfilledReferences == 0 &&
		len(rep.SettledSnapshots) == 0
}

type fencedRepair struct {
	targetKey string
	payload   []byte
	live      func(context.Context) (bool, error)
}

func applyFencedRepairs[T any](
	ctx context.Context,
	store lode.Store,
	items []T,
	dryRun bool,
	prepare func(T) (fencedRepair, error),
) (int, error) {
	if dryRun {
		return len(items), nil
	}
	written := 0
	for _, item := range items {
		r, err := prepare(item)
		if err != nil {
			return written, err
		}
		ok, err := r.live(ctx)
		if err != nil {
			return written, err
		}
		if !ok {
			continue
		}
		if err := putIdempotent(ctx, store, r.targetKey, r.payload); err != nil {
			return written, err
		}
		stillOk, err := r.live(ctx)
		if err != nil {
			return written, err
		}
		if !stillOk {
			if err := deleteIgnoreAbsent(ctx, store, r.targetKey); err != nil {
				return written, err
			}
			continue
		}
		written++
	}
	return written, nil
}

func promotePreCanonical(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	dryRun bool,
	rep *MigrationReport,
) error {
	ds := string(inv.DatasetID)
	n, err := applyFencedRepairs(ctx, store, inv.PreCanonical, dryRun, func(pc datasetscan.PreCanonical) (fencedRepair, error) {
		tombKey := inv.Grammar.TombstonePath(ds, string(pc.ID))
		return fencedRepair{
			targetKey: inv.Grammar.ManifestPath(ds, string(pc.ID)),
			payload:   pc.RawBytes,
			live: func(ctx context.Context) (bool, error) {
				expired, err := store.Exists(ctx, tombKey)
				return !expired, err
			},
		}, nil
	})
	rep.PromotedManifests += n
	return err
}

func backfillReferences(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	dryRun bool,
	rep *MigrationReport,
) error {
	ds := string(inv.DatasetID)
	n, err := applyFencedRepairs(ctx, store, inv.MissingRefs, dryRun, func(mr datasetscan.MissingRef) (fencedRepair, error) {
		refBytes, err := partref.EncodeReference(ds, string(mr.SnapshotID), mr.Partition)
		if err != nil {
			return fencedRepair{}, err
		}
		canonKey := inv.Grammar.ManifestPath(ds, string(mr.SnapshotID))
		return fencedRepair{
			targetKey: inv.Grammar.ReferencePathInPartition(ds, string(mr.SnapshotID), mr.Partition),
			payload:   refBytes,
			live:      func(ctx context.Context) (bool, error) { return store.Exists(ctx, canonKey) },
		}, nil
	})
	rep.BackfilledReferences += n
	return err
}

func resolveHiveKeys(inv *datasetscan.Inventory) ([]string, error) {
	if len(inv.HeadManifest.PartitionKeys) > 0 {
		return slices.Clone(inv.HeadManifest.PartitionKeys), nil
	}
	for _, m := range inv.Live {
		if len(m.PartitionKeys) > 0 {
			return slices.Clone(m.PartitionKeys), nil
		}
		parts := datasetscan.OwnedPartitions(inv.Grammar, inv.DatasetID, m.SnapshotID, m.Objects)
		if len(parts) > 0 {
			return extractKeysFromPartition(parts[0])
		}
	}
	return nil, fmt.Errorf("lode: cannot infer Hive partition_keys from empty format 1.0.0 dataset %s: %w", inv.DatasetID, lode.ErrSettingsMismatch)
}

func extractKeysFromPartition(part string) ([]string, error) {
	var keys []string
	for seg := range strings.SplitSeq(part, "/") {
		k, _, ok := strings.Cut(seg, "=")
		if !ok || k == "" {
			return nil, fmt.Errorf("lode: legacy partition segment %q lacks key=value form: %w", seg, lode.ErrManifestInvalid)
		}
		keys = append(keys, k)
	}
	return keys, nil
}

func commitActivation(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	cfg config,
	hiveKeys []string,
	codecDesc string,
) (lode.SnapshotID, error) {
	actID := lode.SnapshotID(history.NewID())
	meta, err := lode.NewMetadata(lode.D{"lode.migration": activationProtocol(inv.Partitioned)})
	if err != nil {
		return "", err
	}
	var lastBlobParent lode.SnapshotID
	var blobObjs []lode.ObjectRef
	var blobKey string
	for attempt := 0; ; attempt++ {
		curHead, headManifest, vErr := verifyLineageSince(ctx, store, inv)
		if vErr != nil {
			cleanupFailedActivation(ctx, store, inv, actID, attempt-1, blobKey)
			return "", vErr
		}
		if headManifest.Codec == "" && curHead != lastBlobParent {
			if blobKey != "" {
				cleanupFailedActivation(ctx, store, inv, actID, attempt-1, blobKey)
				actID = lode.SnapshotID(history.NewID())
			}
			var bErr error
			blobObjs, blobKey, bErr = stageActivationBlob(ctx, store, inv, headManifest, actID)
			if bErr != nil {
				return "", bErr
			}
			lastBlobParent = curHead
		}
		raw, mErr := buildActivationBytes(inv, headManifest, actID, curHead, hiveKeys, codecDesc, blobObjs, meta)
		if mErr != nil {
			cleanupFailedActivation(ctx, store, inv, actID, attempt-1, blobKey)
			return "", mErr
		}
		stagedKey := inv.Grammar.StagedAttemptPath(string(inv.DatasetID), string(actID), attempt)
		if err := putIdempotent(ctx, store, stagedKey, raw); err != nil {
			cleanupFailedActivation(ctx, store, inv, actID, attempt-1, blobKey)
			return "", err
		}
		casErr := store.CompareAndSwap(ctx, inv.Grammar.LatestPointerPath(string(inv.DatasetID)), string(curHead), string(actID))
		if casErr == nil {
			staged := &datasetscan.StagedPending{ID: actID, HighestSlot: attempt, RawBytes: raw}
			return actID, finishActivationCommit(ctx, store, inv.Grammar, inv.DatasetID, staged)
		}
		applied, uncertain, recErr := reconcileActivationCAS(ctx, store, inv, actID, curHead, casErr)
		if applied {
			staged := &datasetscan.StagedPending{ID: actID, HighestSlot: attempt, RawBytes: raw}
			return actID, finishActivationCommit(ctx, store, inv.Grammar, inv.DatasetID, staged)
		}
		if uncertain {
			return "", recErr
		}
		if !errors.Is(casErr, lode.ErrSnapshotConflict) || attempt >= cfg.retry.MaxAttempts() {
			cleanupFailedActivation(ctx, store, inv, actID, attempt, blobKey)
			return "", casErr
		}
		if err := cfg.retry.Backoff(ctx, attempt+1); err != nil {
			cleanupFailedActivation(ctx, store, inv, actID, attempt, blobKey)
			return "", fmt.Errorf("retry backoff canceled: %w", err)
		}
	}
}

func stageActivationBlob(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	head *lode.Manifest,
	actID lode.SnapshotID,
) ([]lode.ObjectRef, string, error) {
	if len(head.Objects) != 1 {
		return nil, "", fmt.Errorf("lode: blob head %s must have 1 object, got %d: %w", head.SnapshotID, len(head.Objects), lode.ErrManifestInvalid)
	}
	src := head.Objects[0]
	raw, err := datasetscan.ReadBytes(ctx, store, src.Path)
	if err != nil {
		return nil, "", fmt.Errorf("failed to read head blob %s: %w", src.Path, err)
	}
	dstKey := inv.Grammar.DataFilePath(string(inv.DatasetID), string(actID), "", path.Base(src.Path))
	if err := putIdempotent(ctx, store, dstKey, raw); err != nil {
		return nil, "", err
	}
	ref := lode.ObjectRef{Path: dstKey, SizeBytes: int64(len(raw)), Checksum: src.Checksum}
	return []lode.ObjectRef{ref}, dstKey, nil
}

func cleanupFailedActivation(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	actID lode.SnapshotID,
	highestSlot int,
	blobKey string,
) {
	if highestSlot >= 0 {
		errs.IgnoreError(deleteStagedDescending(ctx, store, inv.Grammar, inv.DatasetID, &datasetscan.StagedPending{ID: actID, HighestSlot: highestSlot}))
	}
	if blobKey != "" {
		errs.IgnoreError(deleteIgnoreAbsent(ctx, store, blobKey))
	}
}

func reconcileActivationCAS(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	actID, expected lode.SnapshotID,
	casErr error,
) (applied, uncertain bool, err error) {
	pointer := inv.Grammar.LatestPointerPath(string(inv.DatasetID))
	observed, hasPtr, rErr := datasetscan.ReadLatest(ctx, store, pointer)
	if rErr != nil {
		if errors.Is(rErr, lode.ErrRemoved) {
			return false, false, rErr
		}
		return false, true, errors.Join(casErr, rErr)
	}
	if !hasPtr || observed == expected {
		return false, false, casErr
	}
	if observed == actID {
		return true, false, nil
	}
	return walkActivationAncestry(ctx, store, inv, observed, actID, expected, casErr)
}

func walkActivationAncestry(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	observed, actID, expected lode.SnapshotID,
	casErr error,
) (applied, uncertain bool, err error) {
	seen := make(map[lode.SnapshotID]struct{})
	for cur := observed; cur != expected && cur != ""; {
		if cur == actID {
			return true, false, nil
		}
		if _, dup := seen[cur]; dup {
			return false, true, errors.Join(casErr, fmt.Errorf("lode: snapshot ancestry repeats %s", cur))
		}
		seen[cur] = struct{}{}
		m, lErr := loadManifestOrStaged(ctx, store, inv, cur)
		if lErr != nil {
			return false, true, errors.Join(casErr, lErr)
		}
		cur = m.ParentSnapshotID
	}
	return false, false, casErr
}

func probeCanonicalOrStaged(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	id lode.SnapshotID,
) (*lode.Manifest, *datasetscan.StagedPending, error) {
	canonKey := inv.Grammar.ManifestPath(string(inv.DatasetID), string(id))
	raw, err := datasetscan.ReadBytes(ctx, store, canonKey)
	if err == nil {
		m, dErr := datasetscan.DecodeManifestBytes(raw, inv.DatasetID, id)
		return m, nil, dErr
	}
	if !errors.Is(err, lode.ErrNotFound) {
		return nil, nil, err
	}
	staged, sErr := datasetscan.ProbeStaged(ctx, store, inv.DatasetID, id, inv.Flat)
	if sErr != nil {
		return nil, nil, sErr
	}
	return staged.Manifest, staged, nil
}

func loadManifestOrStaged(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	id lode.SnapshotID,
) (*lode.Manifest, error) {
	m, _, err := probeCanonicalOrStaged(ctx, store, inv, id)
	return m, err
}

func finishActivationCommit(
	ctx context.Context,
	store lode.Store,
	g datasetlayout.Grammar,
	ds lode.DatasetID,
	staged *datasetscan.StagedPending,
) error {
	canonKey := g.ManifestPath(string(ds), string(staged.ID))
	if err := putIdempotent(ctx, store, canonKey, staged.RawBytes); err != nil {
		return err
	}
	return deleteStagedDescending(ctx, store, g, ds, staged)
}

func verifyLineageSince(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
) (lode.SnapshotID, *lode.Manifest, error) {
	curHead, hasPtr, err := datasetscan.ReadLatest(ctx, store, inv.Grammar.LatestPointerPath(string(inv.DatasetID)))
	if err != nil {
		return "", nil, err
	}
	if !hasPtr || curHead == "" {
		return "", nil, fmt.Errorf("lode: latest pointer vanished during migration of %s: %w", inv.DatasetID, lode.ErrHeadUncommitted)
	}
	if curHead == inv.HeadID {
		return curHead, inv.HeadManifest, nil
	}
	wantProto := activationProtocol(inv.Partitioned)
	var headManifest *lode.Manifest
	seen := make(map[lode.SnapshotID]struct{})
	for cur := curHead; cur != inv.HeadID; {
		if cur == "" {
			return "", nil, fmt.Errorf("lode: concurrent head %s did not descend from %s: %w", curHead, inv.HeadID, lode.ErrSnapshotConflict)
		}
		if _, dup := seen[cur]; dup {
			return "", nil, fmt.Errorf("lode: parent cycle at %s: %w", cur, lode.ErrManifestInvalid)
		}
		seen[cur] = struct{}{}
		m, lErr := loadOrCompleteConcurrentCommit(ctx, store, inv, cur)
		if lErr != nil {
			return "", nil, lErr
		}
		if m.FormatVersion != "1.3.0" || m.PublicationProtocol != wantProto {
			return "", nil, fmt.Errorf("lode: incompatible pre-1.3.0 commit %s appended during migration: %w", cur, lode.ErrSettingsMismatch)
		}
		if headManifest == nil {
			headManifest = m
		}
		cur = m.ParentSnapshotID
	}
	return curHead, headManifest, nil
}

func loadOrCompleteConcurrentCommit(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	id lode.SnapshotID,
) (*lode.Manifest, error) {
	m, staged, err := probeCanonicalOrStaged(ctx, store, inv, id)
	if errors.Is(err, lode.ErrNotFound) {
		return nil, fmt.Errorf("lode: concurrent commit %s has neither canonical nor staged manifest: %w", id, lode.ErrHeadUncommitted)
	}
	if err != nil || staged == nil {
		return m, err
	}
	if cErr := completeStagedCommit(ctx, store, inv.Grammar, inv.DatasetID, staged); cErr != nil {
		return nil, cErr
	}
	return m, nil
}

func activationProtocol(partitioned bool) string {
	if partitioned {
		return lode.PublicationProtocolIndexFirst
	}
	return lode.PublicationProtocolCanonical
}

func buildActivationBytes(
	inv *datasetscan.Inventory,
	base *lode.Manifest,
	actID, parentID lode.SnapshotID,
	hiveKeys []string,
	codecDesc string,
	objs []lode.ObjectRef,
	meta lode.Metadata,
) ([]byte, error) {
	if objs == nil {
		objs = []lode.ObjectRef{}
	}
	rowCount := int64(0)
	if base.Codec == "" && len(objs) == 1 {
		rowCount = 1
	}
	m := lode.Manifest{
		SchemaName:          "lode-manifest",
		FormatVersion:       "1.3.0",
		PublicationProtocol: activationProtocol(inv.Partitioned),
		DatasetID:           inv.DatasetID,
		SnapshotID:          actID,
		ParentSnapshotID:    parentID,
		CreatedAt:           time.Now().UTC(),
		Metadata:            meta,
		Objects:             objs,
		RowCount:            rowCount,
		Codec:               base.Codec,
		CodecDescription:    codecDesc,
		Compressor:          base.Compressor,
		ChecksumAlgorithm:   base.ChecksumAlgorithm,
		Partitioner:         base.Partitioner,
		Flat:                inv.Flat,
	}
	if inv.Partitioned {
		m.PartitionKeys = slices.Clone(hiveKeys)
		m.PartitionIndex = lode.PartitionIndexComplete
	}
	data, err := json.Marshal(m)
	if err != nil {
		return nil, fmt.Errorf("lode: failed to marshal activation manifest: %w", err)
	}
	return data, nil
}

func writeIndexCompleteMarker(
	ctx context.Context,
	store lode.Store,
	g datasetlayout.Grammar,
	ds lode.DatasetID,
	throughID lode.SnapshotID,
) error {
	data, err := partref.EncodeIndexComplete(string(ds), lode.PublicationProtocolIndexFirst, string(throughID), time.Now().UTC())
	if err != nil {
		return err
	}
	err = store.Put(ctx, g.IndexCompletePath(string(ds)), bytes.NewReader(data))
	if errors.Is(err, lode.ErrPathExists) {
		return nil
	}
	return err
}
