package maintain

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"slices"
	"strings"
	"sync/atomic"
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
// Operational precondition: pre-1.3.0 writer and retention binaries cache
// dataset settings after opening. Every pre-1.3.0 process that can mutate the
// dataset, such as writers, retention, and dataset removal, MUST be stopped and
// excluded before the earlier of the dataset's first format 1.3.0 commit and an
// in-place migration (or commit into a new dataset namespace where operational
// exclusion cannot be guaranteed).
//
// On Hive datasets, MigrateIndexFirst settles interrupted expiries, promotes
// pre-canonical partition manifests to canonical segments/<id>/manifest.json
// paths, backfills missing lode-partition-ref@1.0.0 reference objects, verifies
// no incompatible pre-1.3.0 commit occurred concurrently, commits an activation
// snapshot setting partition_index="complete" through Lode's shared snapshot
// history engine, and persists index-complete.json.
func MigrateIndexFirst[S lode.Store](
	ctx context.Context,
	factory lode.Factory[S],
	id lode.DatasetID,
	opts ...Option,
) (*MigrationReport, error) {
	cfg, store, err := prepareStore(factory, id, opts, nil)
	if err != nil {
		return nil, err
	}
	cfg.reporter = newReporter(cfg.progress, cfg.dryRun)
	rep, err := migrate(ctx, store, id, cfg)
	cfg.reporter.Finish(err)
	return rep, err
}

func migrate(ctx context.Context, store lode.Store, id lode.DatasetID, cfg config) (*MigrationReport, error) {
	inv, err := scanForMigration(ctx, store, id, cfg)
	if err != nil {
		return nil, err
	}
	rep := &MigrationReport{DatasetID: id, HeadID: inv.HeadID, DryRun: cfg.dryRun}
	if err := settleTombstonedSnapshots(ctx, store, inv, cfg, rep); err != nil {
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
	inv, err := datasetscan.ScanWithProgress(ctx, store, id, cfg.flat, cfg.concurrency, cfg.reporter)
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
		inv, err = datasetscan.ScanWithProgress(ctx, store, id, cfg.flat, cfg.concurrency, cfg.reporter)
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
	cfg config,
	rep *MigrationReport,
) error {
	ids := slices.DeleteFunc(slices.Clone(inv.IncompleteExpiries), func(id lode.SnapshotID) bool { return id == inv.HeadID })
	cfg.reporter.BeginPhase(datasetscan.Phase(PhaseSettleExpiries))
	cfg.reporter.BeginStep(datasetscan.Step(StepSettledSnapshots), len(ids))
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return endPhaseOn(ctx, cfg, err)
		}
		if !cfg.dryRun {
			if err := deleteTombstonedArtifacts(ctx, store, inv, id); err != nil {
				return endPhaseOn(ctx, cfg, err)
			}
		}
		rep.SettledSnapshots = append(rep.SettledSnapshots, id)
		cfg.reporter.Advance(1)
	}
	return endPhaseOn(ctx, cfg, nil)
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
		return rep, plannedPhase(ctx, cfg, PhaseActivation, StepActivationCommit, true)
	}
	var actID lode.SnapshotID
	err = countedPhase(cfg, PhaseActivation, StepActivationCommit, func() (bool, error) {
		var cErr error
		actID, cErr = commitActivation(ctx, store, inv, cfg, nil, codecDesc)
		return cErr == nil, cErr
	})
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
	if err := repairHiveHistory(ctx, store, inv, cfg, rep); err != nil {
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
		return rep, planHiveActivation(ctx, cfg, inv, head, rep)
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
	cfg config,
	rep *MigrationReport,
) error {
	if err := promotePreCanonical(ctx, store, inv, cfg, rep); err != nil {
		return err
	}
	return backfillReferences(ctx, store, inv, cfg, rep)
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
	head := inv.HeadManifest
	if isHeadAlreadyIndexComplete(head, rep) {
		if err := writeMarkerPhase(ctx, store, inv, cfg, head.SnapshotID); err != nil {
			return rep, err
		}
		rep.HeadID = head.SnapshotID
		return rep, nil
	}
	var actID lode.SnapshotID
	err := countedPhase(cfg, PhaseActivation, StepActivationCommit, func() (bool, error) {
		var cErr error
		actID, cErr = commitActivation(ctx, store, inv, cfg, keys, codecDesc)
		return cErr == nil, cErr
	})
	if err != nil {
		return rep, err
	}
	if err := writeMarkerPhase(ctx, store, inv, cfg, actID); err != nil {
		return rep, err
	}
	rep.ActivationSnapshotID = actID
	rep.HeadID = actID
	return rep, nil
}

func isHeadAlreadyIndexComplete(head *lode.Manifest, rep *MigrationReport) bool {
	return head.FormatVersion == "1.3.0" &&
		head.PublicationProtocol == lode.PublicationProtocolIndexFirst &&
		head.PartitionIndex == lode.PartitionIndexComplete &&
		rep.PromotedManifests == 0 &&
		rep.BackfilledReferences == 0 &&
		len(rep.SettledSnapshots) == 0
}

func isHiveAlreadyComplete(inv *datasetscan.Inventory, head *lode.Manifest, rep *MigrationReport) bool {
	return inv.IndexMarkerValid && isHeadAlreadyIndexComplete(head, rep)
}

type keyPayload struct {
	key     string
	payload []byte
}

type fencedBatch struct {
	targets []keyPayload
	live    func(context.Context) (bool, error)
}

func applyFencedBatches[T any](
	ctx context.Context,
	store lode.Store,
	pointerKey string,
	cfg config,
	items []T,
	prepare func(T) (fencedBatch, error),
) (int, error) {
	if cfg.dryRun {
		total := 0
		for _, item := range items {
			// Planning makes no store call, so only this check stops it.
			if err := ctx.Err(); err != nil {
				return total, err
			}
			b, err := prepare(item)
			if err != nil {
				return 0, err
			}
			total += len(b.targets)
			cfg.reporter.Advance(len(b.targets))
		}
		return total, nil
	}
	var written atomic.Int64
	err := datasetscan.RunParallel(ctx, cfg.concurrency, items, func(wCtx context.Context, _ int, item T) error {
		n, created, bErr := writeFencedBatch(wCtx, store, pointerKey, item, prepare)
		written.Add(int64(n))
		// Only objects this call created count: an object already present with
		// the same bytes counts in the report but was not written now. A failed
		// batch reports none to the report but still counts its creations,
		// unless a removal or a moot liveness check started cleaning them up;
		// such a batch counts none, even if its cleanup failed.
		cfg.reporter.Advance(created)
		return bErr
	})
	return int(written.Load()), err
}

func writeFencedBatch[T any](
	ctx context.Context,
	store lode.Store,
	pointerKey string,
	item T,
	prepare func(T) (fencedBatch, error),
) (n, created int, err error) {
	b, err := prepare(item)
	if err != nil {
		return 0, 0, err
	}
	ok, err := b.live(ctx)
	if err != nil || !ok {
		return 0, 0, err
	}
	writtenKeys := make([]string, 0, len(b.targets))
	var putErr error
	for _, t := range b.targets {
		writtenKeys = append(writtenKeys, t.key)
		wrote, err := putIdempotent(ctx, store, t.key, t.payload)
		if err != nil {
			putErr = err
			break
		}
		if wrote {
			created++
		}
	}
	if rErr := reconcileMaintainRemoval(ctx, store, pointerKey, writtenKeys, putErr); rErr != nil {
		// A removal deleted this batch's writes; any other failure leaves the
		// objects created before it in place, and they still count.
		if errors.Is(rErr, lode.ErrRemoved) {
			return 0, 0, rErr
		}
		return 0, created, rErr
	}
	stillOk, err := b.live(ctx)
	if err != nil {
		// No cleanup ran, so the objects this call created remain.
		return 0, created, err
	}
	if !stillOk {
		for _, k := range writtenKeys {
			if dErr := deleteIgnoreAbsent(ctx, store, k); dErr != nil {
				return 0, 0, dErr
			}
		}
		return 0, 0, nil
	}
	return len(b.targets), created, nil
}

func promotePreCanonical(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	cfg config,
	rep *MigrationReport,
) error {
	ds := string(inv.DatasetID)
	pointer := inv.Grammar.LatestPointerPath(ds)
	cfg.reporter.BeginPhase(datasetscan.Phase(PhasePromoteManifests))
	cfg.reporter.BeginStep(datasetscan.Step(StepPromotedManifests), len(inv.PreCanonical))
	n, err := applyFencedBatches(ctx, store, pointer, cfg, inv.PreCanonical, func(pc datasetscan.PreCanonical) (fencedBatch, error) {
		tombKey := inv.Grammar.TombstonePath(ds, string(pc.ID))
		return fencedBatch{
			targets: []keyPayload{{key: inv.Grammar.ManifestPath(ds, string(pc.ID)), payload: pc.RawBytes}},
			live: func(c context.Context) (bool, error) {
				expired, eErr := store.Exists(c, tombKey)
				return !expired, eErr
			},
		}, nil
	})
	rep.PromotedManifests += n
	return endPhaseOn(ctx, cfg, err)
}

type snapMissingRefs struct {
	id    lode.SnapshotID
	parts []string
}

func groupMissingRefs(missing []datasetscan.MissingRef) []snapMissingRefs {
	bySnap := make(map[lode.SnapshotID][]string)
	for _, mr := range missing {
		bySnap[mr.SnapshotID] = append(bySnap[mr.SnapshotID], mr.Partition)
	}
	out := make([]snapMissingRefs, 0, len(bySnap))
	for id, parts := range bySnap {
		slices.Sort(parts)
		out = append(out, snapMissingRefs{id: id, parts: parts})
	}
	slices.SortFunc(out, func(a, b snapMissingRefs) int {
		return strings.Compare(string(a.id), string(b.id))
	})
	return out
}

func backfillReferences(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	cfg config,
	rep *MigrationReport,
) error {
	ds := string(inv.DatasetID)
	pointer := inv.Grammar.LatestPointerPath(ds)
	grouped := groupMissingRefs(inv.MissingRefs)
	cfg.reporter.BeginPhase(datasetscan.Phase(PhaseBackfillReferences))
	cfg.reporter.BeginStep(datasetscan.Step(StepBackfilledReferences), len(inv.MissingRefs))
	n, err := applyFencedBatches(ctx, store, pointer, cfg, grouped, func(sr snapMissingRefs) (fencedBatch, error) {
		targets := make([]keyPayload, 0, len(sr.parts))
		for _, part := range sr.parts {
			refBytes, rErr := partref.EncodeReference(ds, string(sr.id), part)
			if rErr != nil {
				return fencedBatch{}, rErr
			}
			targets = append(targets, keyPayload{
				key:     inv.Grammar.ReferencePathInPartition(ds, string(sr.id), part),
				payload: refBytes,
			})
		}
		canonKey := inv.Grammar.ManifestPath(ds, string(sr.id))
		return fencedBatch{
			targets: targets,
			live:    func(c context.Context) (bool, error) { return store.Exists(c, canonKey) },
		}, nil
	})
	rep.BackfilledReferences += n
	return endPhaseOn(ctx, cfg, err)
}

// endPhaseOn reports the step's last unreported count, then the phase's
// completion when its work returned no error and the context has not ended,
// and passes the error through. A phase whose last item made no store call
// would otherwise report a completion after a cancellation.
func endPhaseOn(ctx context.Context, cfg config, err error) error {
	cfg.reporter.Flush()
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	cfg.reporter.EndPhase()
	return nil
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

var activationHistoryErrors = history.Errors{
	NotFound:         lode.ErrNotFound,
	NoSnapshots:      lode.ErrNoSnapshots,
	SnapshotConflict: lode.ErrSnapshotConflict,
	HeadUncommitted:  lode.ErrHeadUncommitted,
	Removed:          lode.ErrRemoved,
	PathExists:       lode.ErrPathExists,
}

type activationKind struct {
	ds    lode.DatasetID
	g     datasetlayout.Grammar
	other datasetlayout.Grammar
	store lode.Store
}

func newActivationKind(inv *datasetscan.Inventory, store lode.Store) activationKind {
	return activationKind{
		ds:    inv.DatasetID,
		g:     inv.Grammar,
		other: datasetlayout.NewGrammar(inv.Flat, !inv.Partitioned),
		store: store,
	}
}

func (k activationKind) SnapshotsPrefix() string { return k.g.SnapshotsPrefix(string(k.ds)) }
func (k activationKind) ManifestPath(id lode.SnapshotID) string {
	return k.g.ManifestPath(string(k.ds), string(id))
}

func (k activationKind) ParseManifest(p string) (lode.SnapshotID, bool) {
	sp, ok := k.g.Parse(p)
	if !ok || sp.Dataset != string(k.ds) || sp.Kind != datasetlayout.ManifestLeaf || sp.Snapshot == "" {
		return "", false
	}
	return lode.SnapshotID(sp.Snapshot), true
}

func (k activationKind) Decode(id lode.SnapshotID, r io.Reader) (*lode.Manifest, error) {
	raw, err := io.ReadAll(r)
	if err != nil {
		return nil, fmt.Errorf("lode: failed to read manifest %s: %w", id, err)
	}
	return datasetscan.DecodeManifestBytes(raw, k.ds, id)
}

func (k activationKind) AlternateAncestorPath(id lode.SnapshotID) string {
	return k.other.ManifestPath(string(k.ds), string(id))
}

func (activationKind) ParentID(m *lode.Manifest) lode.SnapshotID { return m.ParentSnapshotID }

func (k activationKind) NotExpired(ctx context.Context, id lode.SnapshotID) (bool, error) {
	expired, err := k.store.Exists(ctx, k.g.TombstonePath(string(k.ds), string(id)))
	if err != nil || !expired {
		return !expired, err
	}
	return k.store.Exists(ctx, k.ManifestPath(id))
}

func (k activationKind) StagedPath(id lode.SnapshotID) string {
	return k.g.StagedManifestPath(string(k.ds), string(id))
}

func (k activationKind) StagedAttemptPath(id lode.SnapshotID, attempt int) string {
	return k.g.StagedAttemptPath(string(k.ds), string(id), attempt)
}

func (activationKind) StagesCommit(string) bool { return true }

var (
	_ history.Kind[lode.SnapshotID, lode.Manifest] = activationKind{}
	_ history.AttemptStager[lode.SnapshotID]       = activationKind{}
)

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
	kind := newActivationKind(inv, store)
	h := history.New(store, kind, inv.Grammar.LatestPointerPath(string(inv.DatasetID)), "manifest", activationHistoryErrors)
	canonical := kind.ManifestPath(actID)

	var lastBlobParent lode.SnapshotID
	var blobObjs []lode.ObjectRef
	var blobKey string
	blobAttempt := 0
	loopErr := h.CommitLoop(ctx, &cfg.retry, func() error {
		curHead, headManifest, vErr := verifyLineageSince(ctx, store, inv)
		if vErr != nil {
			return vErr
		}
		if headManifest.Codec == "" && curHead != lastBlobParent {
			if blobKey != "" {
				errs.IgnoreError(deleteIgnoreAbsent(ctx, store, blobKey))
			}
			var bErr error
			blobObjs, blobKey, bErr = stageActivationBlob(ctx, store, inv, headManifest, actID, blobAttempt)
			if bErr != nil {
				return bErr
			}
			blobAttempt++
			lastBlobParent = curHead
		}
		m := buildActivationManifest(inv, headManifest, actID, curHead, hiveKeys, codecDesc, blobObjs, meta)
		return h.Advance(ctx, string(curHead), actID, &m, []string{canonical})
	})
	if loopErr != nil {
		if blobKey != "" && !errors.Is(loopErr, history.ErrManifestUncertain) {
			errs.IgnoreError(deleteIgnoreAbsent(ctx, store, blobKey))
		}
		return "", loopErr
	}
	return actID, nil
}

func stageActivationBlob(
	ctx context.Context,
	store lode.Store,
	inv *datasetscan.Inventory,
	head *lode.Manifest,
	actID lode.SnapshotID,
	attempt int,
) ([]lode.ObjectRef, string, error) {
	if len(head.Objects) != 1 {
		return nil, "", fmt.Errorf("lode: blob head %s must have 1 object, got %d: %w", head.SnapshotID, len(head.Objects), lode.ErrManifestInvalid)
	}
	src := head.Objects[0]
	raw, err := datasetscan.ReadBytes(ctx, store, src.Path)
	if err != nil {
		return nil, "", fmt.Errorf("failed to read head blob %s: %w", src.Path, err)
	}
	leaf := path.Base(src.Path)
	if attempt > 0 {
		leaf = fmt.Sprintf("attempt-%d-%s", attempt, leaf)
	}
	dstKey := inv.Grammar.DataFilePath(string(inv.DatasetID), string(actID), "", leaf)
	if _, err := putIdempotent(ctx, store, dstKey, raw); err != nil {
		return nil, "", err
	}
	ref := lode.ObjectRef{Path: dstKey, SizeBytes: int64(len(raw)), Checksum: src.Checksum}
	return []lode.ObjectRef{ref}, dstKey, nil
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

func buildActivationManifest(
	inv *datasetscan.Inventory,
	base *lode.Manifest,
	actID, parentID lode.SnapshotID,
	hiveKeys []string,
	codecDesc string,
	objs []lode.ObjectRef,
	meta lode.Metadata,
) lode.Manifest {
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
	return m
}

func writeIndexCompleteMarker(
	ctx context.Context,
	store lode.Store,
	g datasetlayout.Grammar,
	ds lode.DatasetID,
	throughID lode.SnapshotID,
) (wrote bool, err error) {
	data, err := partref.EncodeIndexComplete(string(ds), lode.PublicationProtocolIndexFirst, string(throughID), time.Now().UTC())
	if err != nil {
		return false, err
	}
	markerKey := g.IndexCompletePath(string(ds))
	putErr := store.Put(ctx, markerKey, bytes.NewReader(data))
	// An existing marker satisfies the migration, but this call wrote nothing.
	wrote = putErr == nil
	if errors.Is(putErr, lode.ErrPathExists) {
		putErr = nil
	}
	return wrote, reconcileMaintainRemoval(ctx, store, g.LatestPointerPath(string(ds)), []string{markerKey}, putErr)
}

// countedPhase runs one unit of work as its own phase, counting it when the
// work reports that it wrote. A write that a later check failed still counts,
// unless a dataset removal deleted it, and the phase then reports no
// completion. Completion is not gated on the context: once the work returns
// without error its write has happened.
func countedPhase(cfg config, phase Phase, step Step, work func() (bool, error)) error {
	cfg.reporter.BeginPhase(datasetscan.Phase(phase))
	cfg.reporter.BeginStep(datasetscan.Step(step), 1)
	wrote, err := work()
	if wrote && !errors.Is(err, lode.ErrRemoved) {
		cfg.reporter.Advance(1)
	}
	if err != nil {
		return err
	}
	cfg.reporter.EndPhase()
	return nil
}

// plannedPhase reports, in a dry run, the phase that a live run would execute,
// counting its one unit when the live run would create it, without doing the
// work. No write happens, so a cancellation stops it before it completes.
func plannedPhase(ctx context.Context, cfg config, phase Phase, step Step, creates bool) error {
	cfg.reporter.BeginPhase(datasetscan.Phase(phase))
	cfg.reporter.BeginStep(datasetscan.Step(step), 1)
	if err := ctx.Err(); err != nil {
		return err
	}
	if creates {
		cfg.reporter.Advance(1)
	}
	// The count's callback can cancel too, so the phase completes only if the
	// context is still live after it.
	return endPhaseOn(ctx, cfg, nil)
}

func writeMarkerPhase(ctx context.Context, store lode.Store, inv *datasetscan.Inventory, cfg config, through lode.SnapshotID) error {
	return countedPhase(cfg, PhaseIndexMarker, StepIndexMarkerWrite, func() (bool, error) {
		return writeIndexCompleteMarker(ctx, store, inv.Grammar, inv.DatasetID, through)
	})
}

// planHiveActivation reports, in a dry run, the activation and marker phases
// that a live run would execute: the marker alone when the head is already
// index complete, as activateHiveIndex decides. A marker the scan found
// present would not be created, as the live writer's ErrPathExists shows.
func planHiveActivation(ctx context.Context, cfg config, inv *datasetscan.Inventory, head *lode.Manifest, rep *MigrationReport) error {
	if !isHeadAlreadyIndexComplete(head, rep) {
		if err := plannedPhase(ctx, cfg, PhaseActivation, StepActivationCommit, true); err != nil {
			return err
		}
	}
	return plannedPhase(ctx, cfg, PhaseIndexMarker, StepIndexMarkerWrite, !inv.IndexMarkerPresent)
}
