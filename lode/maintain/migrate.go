package maintain

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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
	if head.FormatVersion == "1.3.0" && head.PublicationProtocol == lode.PublicationProtocolCanonical && len(rep.SettledSnapshots) == 0 {
		rep.AlreadyMigrated = true
		return rep, nil
	}
	if cfg.dryRun {
		return rep, nil
	}
	actID, err := commitActivation(ctx, store, inv, cfg, nil)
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
	return activateHiveIndex(ctx, store, inv, cfg, keys, rep)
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
	rep *MigrationReport,
) (*MigrationReport, error) {
	actID, err := commitActivation(ctx, store, inv, cfg, keys)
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

func promotePreCanonical(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	dryRun bool,
	rep *MigrationReport,
) error {
	for _, pc := range inv.PreCanonical {
		if !dryRun {
			canon := inv.Grammar.ManifestPath(string(inv.DatasetID), string(pc.ID))
			if err := putIdempotent(ctx, store, canon, pc.RawBytes); err != nil {
				return err
			}
		}
		rep.PromotedManifests++
	}
	return nil
}

func backfillReferences(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	dryRun bool,
	rep *MigrationReport,
) error {
	ds := string(inv.DatasetID)
	for _, mr := range inv.MissingRefs {
		if dryRun {
			rep.BackfilledReferences++
			continue
		}
		kept, err := backfillSingleReference(ctx, store, inv.Grammar, ds, mr)
		if err != nil {
			return err
		}
		if kept {
			rep.BackfilledReferences++
		}
	}
	return nil
}

func backfillSingleReference(
	ctx context.Context,
	store lode.Store,
	g datasetlayout.Grammar,
	ds string,
	mr datasetscan.MissingRef,
) (bool, error) {
	canonKey := g.ManifestPath(ds, string(mr.SnapshotID))
	live, err := store.Exists(ctx, canonKey)
	if err != nil || !live {
		return false, err
	}
	refBytes, err := partref.EncodeReference(ds, string(mr.SnapshotID), mr.Partition)
	if err != nil {
		return false, err
	}
	refKey := g.ReferencePathInPartition(ds, string(mr.SnapshotID), mr.Partition)
	if err := putIdempotent(ctx, store, refKey, refBytes); err != nil {
		return false, err
	}
	stillLive, err := store.Exists(ctx, canonKey)
	if err != nil {
		return false, err
	}
	if !stillLive {
		return false, deleteIgnoreAbsent(ctx, store, refKey)
	}
	return true, nil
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
) (lode.SnapshotID, error) {
	actID := lode.SnapshotID(history.NewID())
	meta, err := lode.NewMetadata(lode.D{"lode.migration": activationProtocol(inv.Partitioned)})
	if err != nil {
		return "", err
	}
	highestAttempt := -1
	for attempt := 0; ; attempt++ {
		curHead, headManifest, vErr := verifyLineageSince(ctx, store, inv)
		if vErr != nil {
			return "", vErr
		}
		raw, mErr := buildActivationBytes(inv, headManifest, actID, curHead, hiveKeys, meta)
		if mErr != nil {
			return "", mErr
		}
		stagedKey := inv.Grammar.StagedAttemptPath(string(inv.DatasetID), string(actID), attempt)
		if err := putIdempotent(ctx, store, stagedKey, raw); err != nil {
			return "", err
		}
		highestAttempt = attempt
		casErr := store.CompareAndSwap(ctx, inv.Grammar.LatestPointerPath(string(inv.DatasetID)), string(curHead), string(actID))
		if casErr == nil {
			staged := &datasetscan.StagedPending{ID: actID, HighestSlot: highestAttempt, RawBytes: raw}
			return actID, finishActivationCommit(ctx, store, inv.Grammar, inv.DatasetID, staged)
		}
		if !errors.Is(casErr, lode.ErrSnapshotConflict) || attempt >= cfg.retry.MaxAttempts() {
			errs.IgnoreError(deleteStagedDescending(ctx, store, inv.Grammar, inv.DatasetID, &datasetscan.StagedPending{ID: actID, HighestSlot: highestAttempt}))
			return "", casErr
		}
		if err := cfg.retry.Backoff(ctx, attempt+1); err != nil {
			return "", fmt.Errorf("retry backoff canceled: %w", err)
		}
	}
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
	canonKey := inv.Grammar.ManifestPath(string(inv.DatasetID), string(id))
	raw, err := datasetscan.ReadBytes(ctx, store, canonKey)
	if err == nil {
		return datasetscan.DecodeManifestBytes(raw, inv.DatasetID, id)
	}
	if !errors.Is(err, lode.ErrNotFound) {
		return nil, err
	}
	staged, sErr := datasetscan.ProbeStaged(ctx, store, inv.DatasetID, id, inv.Flat)
	if sErr != nil {
		return nil, sErr
	}
	if staged == nil {
		return nil, fmt.Errorf("lode: concurrent commit %s has neither canonical nor staged manifest: %w", id, lode.ErrHeadUncommitted)
	}
	if err := completeStagedCommit(ctx, store, inv.Grammar, inv.DatasetID, staged); err != nil {
		return nil, err
	}
	return staged.Manifest, nil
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
	meta lode.Metadata,
) ([]byte, error) {
	m := lode.Manifest{
		SchemaName:          "lode-manifest",
		FormatVersion:       "1.3.0",
		PublicationProtocol: activationProtocol(inv.Partitioned),
		DatasetID:           inv.DatasetID,
		SnapshotID:          actID,
		ParentSnapshotID:    parentID,
		CreatedAt:           time.Now().UTC(),
		Metadata:            meta,
		Objects:             []lode.ObjectRef{},
		RowCount:            0,
		Codec:               base.Codec,
		CodecDescription:    base.CodecDescription,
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
