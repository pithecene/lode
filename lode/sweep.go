package lode

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/pithecene/lode/internal/errs"
	"github.com/pithecene/lode/internal/history"
	"github.com/pithecene/lode/internal/partref"
	"github.com/pithecene/lode/internal/validate"
)

// Sweep completes interrupted expiries, restores the partition index of
// interrupted commits, and reclaims never-committed data
// (CONTRACT_RETENTION §Unreferenced-Object Sweep). It works from two
// listings taken up front; the report is never nil.
func (d *writer) Sweep(ctx context.Context, req SweepRequest) (*SweepReport, error) {
	report := &SweepReport{}
	if req.Grace <= 0 {
		return report, validate.Argument("Sweep grace must be positive, got %s", req.Grace)
	}
	inv, err := d.sweepInventory(ctx)
	report.Unparseable = inv.invalidTombstones // examined before any later failure
	if err == nil && !inv.guard.pending {
		err = d.checkCommittedHeadSettings(ctx, inv.guard.named)
	}
	if err != nil {
		return report, err
	}
	run := sweepRun{
		ds: d.dataset, inv: inv, dryRun: req.DryRun, cutoff: time.Now().Add(-req.Grace),
		settled: make(map[SnapshotID]tombstone), cleared: make(map[SnapshotID]struct{}),
		held: d.rejectedTombstoneIDs(inv.invalidTombstones),
	}
	if err := run.settle(ctx, report); err != nil {
		return report, err
	}
	if err := run.reclaim(ctx, report); err != nil {
		return report, err
	}
	return report, run.reindex(ctx, report)
}

// -----------------------------------------------------------------------------
// Inventory
// -----------------------------------------------------------------------------

// sweepInventory is what a sweep acts on, gathered before any delete.
type sweepInventory struct {
	tombstones        []tombstone // valid tombstones, oldest first
	invalidTombstones []string
	manifests         map[SnapshotID][]string // every manifest key, by snapshot
	references        map[SnapshotID][]string // every partition reference key, by snapshot
	objects           []snapshotKeys          // every data object key, by snapshot
	refOnly           []snapshotKeys          // snapshots with references and no listed data objects
	dataOf            map[SnapshotID][]string // the same keys, looked up by snapshot
	guard             headGuardian            // what the pointer says this run must not remove
}

func (d *dataset) sweepInventory(ctx context.Context) (sweepInventory, error) {
	var inv sweepInventory
	var err error
	if inv.tombstones, inv.invalidTombstones, err = d.inventoryTombstones(ctx); err != nil {
		return inv, err
	}
	keys, err := d.store.List(ctx, d.layout.snapshotsPrefix(d.id))
	if err != nil {
		return inv, fmt.Errorf("failed to list snapshots: %w", err)
	}
	all := func(SnapshotID) bool { return true }
	inv.manifests = make(map[SnapshotID][]string)
	for _, g := range groupBySnapshot(keys, d.objectsOfKind(manifestLeaf, all)) {
		inv.manifests[g.id] = g.paths
	}
	refGroups := groupBySnapshot(keys, d.objectsOfKind(referenceLeaf, all))
	inv.references = make(map[SnapshotID][]string, len(refGroups))
	for _, g := range refGroups {
		inv.references[g.id] = g.paths
	}
	inv.objects = groupBySnapshot(keys, d.objectsOfKind(dataLeaf, all))
	inv.dataOf = make(map[SnapshotID][]string, len(inv.objects))
	for _, g := range inv.objects {
		inv.dataOf[g.id] = g.paths
	}
	for _, g := range refGroups {
		if _, hasData := inv.dataOf[g.id]; !hasData {
			inv.refOnly = append(inv.refOnly, g)
		}
	}
	inv.guard, err = d.sweepGuard(ctx, inv)
	return inv, err
}

// inventoryTombstones splits the tombstones into those validly recorded,
// oldest first, and the keys of those that are not.
func (d *dataset) inventoryTombstones(ctx context.Context) (valid []tombstone, invalid []string, err error) {
	ts := d.tombstones()
	keys, err := ts.list(ctx)
	if err != nil {
		return nil, nil, err
	}
	slices.Sort(keys)
	for _, k := range keys {
		t, err := ts.recorded(ctx, k)
		if errors.Is(err, errInvalidTombstone) {
			invalid = append(invalid, k)
			continue
		}
		if err != nil {
			return valid, invalid, err // what was examined is still reported
		}
		valid = append(valid, t)
	}
	return valid, invalid, nil
}

// rejectedTombstoneIDs is the snapshots whose tombstone failed validation,
// named by key. They are held: a tombstone Lode cannot trust says nothing
// about whether the snapshot's objects are garbage.
func (d *dataset) rejectedTombstoneIDs(keys []string) map[SnapshotID]struct{} {
	prefix := d.layout.tombstonesPrefix(d.id)
	held := make(map[SnapshotID]struct{}, len(keys))
	for _, k := range keys {
		held[SnapshotID(strings.TrimPrefix(k, prefix))] = struct{}{}
	}
	return held
}

// headGuardian is what the pointer tells a sweep it must not remove: the
// committed head, or, while a commit is pending, that the head is
// unknown. Lode never tombstones a head, so it only keeps a misplaced object
// under expired/ or a stray object under the head's prefix from removing it.
type headGuardian struct {
	named       SnapshotID // the snapshot the pointer names, "" with no pointer
	pending     bool       // it has no manifest: a commit is pending
	recoverable bool       // pending head has a staged manifest for CompletePending
}

// holdsTombstone reports whether a tombstoned snapshot must stay unsettled:
// the one the pointer names, or every one while the head is unknown.
func (g headGuardian) holdsTombstone(id SnapshotID) bool {
	return g.pending || id == g.named
}

// holdsObjects reports whether a snapshot's objects are kept whatever the
// listing shows: those of the committed head, or of a pending head whose
// staged manifest allows CompletePending to complete it, are never orphans.
// An unrecoverable crashed commit with no staged manifest ages out past grace.
func (g headGuardian) holdsObjects(id SnapshotID) bool {
	return g.named != "" && id == g.named && (!g.pending || g.recoverable)
}

func (d *dataset) sweepGuard(ctx context.Context, inv sweepInventory) (headGuardian, error) {
	head, err := d.history.ReadPointer(ctx)
	if errors.Is(err, ErrNotFound) {
		if len(inv.manifests) > 0 || len(inv.tombstones) > 0 || len(inv.invalidTombstones) > 0 {
			return headGuardian{}, fmt.Errorf("lode: latest pointer is absent: %w", ErrHeadUncommitted)
		}
		return headGuardian{}, nil
	}
	if err != nil {
		return headGuardian{}, fmt.Errorf("failed to resolve head: %w", err)
	}
	// One pointer read decides: the value just read is the one confirmed.
	err = d.history.ConfirmCommitted(ctx, head)
	if errors.Is(err, ErrHeadUncommitted) {
		_, sErr := d.history.PeekStaged(ctx, head)
		if sErr != nil && !errors.Is(sErr, ErrNotFound) {
			return headGuardian{}, fmt.Errorf("failed to inspect staged head: %w", sErr)
		}
		return headGuardian{named: head, pending: true, recoverable: sErr == nil}, nil
	}
	return headGuardian{named: head}, err
}

// -----------------------------------------------------------------------------
// Settling
// -----------------------------------------------------------------------------

// sweepRun is one Sweep call's state: the inventory and what it settled.
type sweepRun struct {
	ds      *dataset
	inv     sweepInventory
	dryRun  bool
	cutoff  time.Time                // an orphan whose write began before this is reclaimed
	settled map[SnapshotID]tombstone // settled this run or earlier, with its inventory
	cleared map[SnapshotID]struct{}  // settled from what this run found, unlisted objects included
	held    map[SnapshotID]struct{}  // protected, or its tombstone rejected: never touched
}

// settle removes the remaining manifests of every tombstoned snapshot,
// canonical first (§Order of Operations, steps 2–3). A snapshot is settled
// only once all of them are gone; a dry run settles virtually.
func (r sweepRun) settle(ctx context.Context, report *SweepReport) error {
	for _, t := range r.inv.tombstones {
		if err := r.settleOne(ctx, t, report); err != nil {
			return err
		}
	}
	return nil
}

// settleOne settles one tombstoned snapshot from the manifest copies that
// are present, not only those the listing showed: a listing may omit one.
// A snapshot with nothing left in the listing has nothing to remove and
// costs no store call. A copy its tombstone does not describe means the
// tombstone belongs to another snapshot: it is held and reported, protected
// or not. A protected snapshot is held. Settled reports the snapshots whose
// manifests this run removed.
func (r sweepRun) settleOne(ctx context.Context, t tombstone, report *SweepReport) error {
	id := t.SnapshotID
	if r.nothingLeft(id) {
		r.settled[id] = t
		return nil
	}
	inventoryRefs := append(slices.Clone(t.Objects), refsTo(r.inv.dataOf[id])...)
	paths := r.ds.allManifestPaths(id, r.inv.manifests[id], inventoryRefs)
	refPaths := r.ds.allReferencePaths(id, r.inv.references[id], inventoryRefs)
	copies, err := r.ds.loadCopies(ctx, id, paths, nil)
	if err != nil {
		return err
	}
	if slices.ContainsFunc(copies, func(m *Manifest) bool { return !t.describes(m) }) {
		report.Unparseable = append(report.Unparseable, r.ds.layout.tombstonePath(r.ds.id, id))
		r.held[id] = struct{}{}
		return nil
	}
	if r.inv.guard.holdsTombstone(id) {
		r.held[id] = struct{}{}
		return nil
	}
	hasRefs, err := r.ds.anyPresent(ctx, refPaths)
	if err != nil {
		return err
	}
	removedIndex := len(copies) > 0 || hasRefs
	if removedIndex && !r.dryRun {
		if err := deleteObjects(ctx, r.ds.store, slices.Concat(paths, refPaths)); err != nil {
			return err
		}
	}
	r.settled[id], r.cleared[id] = t, struct{}{}
	if removedIndex {
		report.Settled = append(report.Settled, id)
	}
	return nil
}

// nothingLeft reports whether the listing showed neither a manifest, a
// partition reference, nor a data object of the snapshot.
func (r sweepRun) nothingLeft(id SnapshotID) bool {
	_, manifests := r.inv.manifests[id]
	_, refs := r.inv.references[id]
	return !manifests && !refs && len(r.inv.dataOf[id]) == 0
}

func (d *dataset) anyPresent(ctx context.Context, paths []string) (bool, error) {
	for _, p := range paths {
		ok, err := d.store.Exists(ctx, p)
		if err != nil {
			return false, fmt.Errorf("failed to check %s: %w", p, err)
		}
		if ok {
			return true, nil
		}
	}
	return false, nil
}

// refsTo wraps object paths as ObjectRefs, from which manifest paths derive.
func refsTo(paths []string) []ObjectRef {
	refs := make([]ObjectRef, 0, len(paths))
	for _, p := range paths {
		refs = append(refs, ObjectRef{Path: p})
	}
	return refs
}

// anyManifest reports whether a manifest of snapshot id is present at paths
// or the canonical path, whether or not a listing showed it.
func (d *dataset) anyManifest(ctx context.Context, id SnapshotID, paths []string) (bool, error) {
	for _, p := range d.manifestCopies(id, paths) {
		present, err := d.store.Exists(ctx, p)
		if err != nil {
			return false, fmt.Errorf("failed to check manifest %s: %w", p, err)
		}
		if present {
			return true, nil
		}
	}
	return false, nil
}

// -----------------------------------------------------------------------------
// Reclaiming
// -----------------------------------------------------------------------------

// objectClass is what a sweep does with one snapshot's data objects.
type objectClass int

const (
	classKept        objectClass = iota // live, held, or within the grace period
	classSettled                        // its snapshot was settled: reclaimed regardless of grace
	classOrphan                         // never committed and older than grace: reclaimed
	classUnparseable                    // never committed and its ID carries no instant: reported
)

// objectAction is what a sweep does with one group of objects.
type objectAction struct{ reclaim, orphan, report bool }

// objectActions is what each class does, as data.
var objectActions = map[objectClass]objectAction{
	classSettled:     {reclaim: true},
	classOrphan:      {reclaim: true, orphan: true},
	classUnparseable: {report: true},
}

// classify decides by settlement, liveness and age. A held snapshot (one
// the head guard held back, or whose tombstone was rejected) keeps its
// objects; otherwise the guard is not consulted, so a crashed commit's
// data, which the pointer may still name, ages out like any other orphan.
func (r sweepRun) classify(id SnapshotID) objectClass {
	if _, held := r.held[id]; held {
		return classKept
	}
	if _, settled := r.settled[id]; settled {
		return classSettled
	}
	if _, live := r.inv.manifests[id]; live || r.inv.guard.holdsObjects(id) {
		return classKept
	}
	began, ok := history.Instant(id)
	if !ok {
		return classUnparseable
	}
	if began.Before(r.cutoff) {
		return classOrphan
	}
	return classKept
}

// reclaim applies each snapshot's class to its data objects (§Definition,
// step 2). Reclaim is per snapshot; a settled snapshot's inventory decides
// only how each object is counted (§Accounting).
func (r sweepRun) reclaim(ctx context.Context, report *SweepReport) error {
	for _, g := range r.inv.objects {
		act, err := r.actionFor(ctx, g)
		if err != nil {
			return err
		}
		if act.report {
			report.Unparseable = append(report.Unparseable, g.paths...)
		}
		if !act.reclaim {
			continue
		}
		for _, refPath := range r.inv.references[g.id] {
			if err := r.delete(ctx, refPath); err != nil {
				return err
			}
		}
		sizes := recordedSizes(r.settled[g.id])
		for _, p := range g.paths {
			if err := r.delete(ctx, p); err != nil {
				return err
			}
			report.count(p, sizes, act.orphan)
		}
	}
	for _, g := range r.inv.refOnly {
		act, err := r.actionFor(ctx, g)
		if err != nil {
			return err
		}
		if !act.reclaim {
			continue
		}
		for _, refPath := range g.paths {
			if err := r.delete(ctx, refPath); err != nil {
				return err
			}
		}
	}
	return r.reclaimUnlisted(ctx)
}

// reclaimUnlisted deletes the inventory objects of snapshots this run
// settled that its listing did not show, so a lagging listing leaves no
// expired data behind. They are not counted: counts follow the listing
// (§Accounting).
func (r sweepRun) reclaimUnlisted(ctx context.Context) error {
	for _, id := range slices.Sorted(maps.Keys(r.cleared)) {
		for _, p := range r.unlisted(id) {
			if err := r.delete(ctx, p); err != nil {
				return err
			}
		}
	}
	return nil
}

// unlisted is the snapshot's own inventory objects its listing did not show.
func (r sweepRun) unlisted(id SnapshotID) []string {
	listed := r.inv.dataOf[id]
	var out []string
	for _, obj := range r.ds.splitObjects(id, r.settled[id].Objects).owned {
		if !slices.Contains(listed, obj.Path) {
			out = append(out, obj.Path)
		}
	}
	return out
}

// actionFor is what to do with one group. An orphan is reclaimed only once
// no manifest of its snapshot is found at a path its objects derive: a
// listing may omit one, and a manifest still describes its objects.
func (r sweepRun) actionFor(ctx context.Context, g snapshotKeys) (objectAction, error) {
	act := objectActions[r.classify(g.id)]
	if !act.orphan {
		return act, nil
	}
	derived := r.ds.allManifestPaths(g.id, nil, refsTo(g.paths))
	live, err := r.ds.anyManifest(ctx, g.id, derived)
	if err != nil || live {
		return objectAction{}, err
	}
	if history.IsGeneratedID(g.id) {
		keep, fenceErr := r.fenceOrphanCommit(ctx, g.id, derived)
		if fenceErr != nil || keep {
			return objectAction{}, fenceErr
		}
	}
	return act, nil
}

const orphanStagedHold = maxCommitAge + 5*time.Minute

func (r sweepRun) writeAbortFence(ctx context.Context, id SnapshotID, abortPath string) error {
	if r.dryRun {
		return nil
	}
	data, err := partref.EncodeAbortedCommit(string(r.ds.id), string(id), time.Now())
	if err != nil { //nolint:errjoin // reason: Put requires encoded abort-fence bytes
		return err
	}
	if putErr := r.ds.store.Put(ctx, abortPath, bytes.NewReader(data)); putErr != nil && !errors.Is(putErr, ErrPathExists) {
		return fmt.Errorf("failed to write abort fence %s: %w", abortPath, putErr)
	}
	return nil
}

// fenceOrphanCommit writes aborted/<id>.json before deleting any object of an
// uncommitted snapshot past grace, then checks staged and canonical manifests
// so Dekker store-buffer ordering guarantees no live writer can advance latest
// or publish a manifest after its objects are reclaimed, regardless of Grace.
func (r sweepRun) fenceOrphanCommit(ctx context.Context, id SnapshotID, derived []string) (keep bool, err error) {
	abortPath := r.ds.layout.abortedPath(r.ds.id, id)
	if err := r.writeAbortFence(ctx, id, abortPath); err != nil {
		return false, err
	}
	staged, sErr := r.ds.history.PeekStaged(ctx, id)
	switch {
	case sErr == nil:
		return r.reconcileStagedOrphan(ctx, id, abortPath, staged, derived)
	case !errors.Is(sErr, ErrNotFound):
		return true, sErr
	case r.dryRun:
		return false, nil
	}
	live, err := r.ds.anyManifest(ctx, id, derived)
	if err != nil {
		return true, err
	}
	if live {
		return r.spareOrphanFence(ctx, abortPath)
	}
	return false, nil
}

func (r sweepRun) spareOrphanFence(ctx context.Context, abortPath string) (bool, error) {
	if !r.dryRun {
		errs.IgnoreError(r.ds.store.Delete(ctx, abortPath))
	}
	return true, nil
}

func (r sweepRun) reconcileStagedOrphan(
	ctx context.Context,
	id SnapshotID,
	abortPath string,
	staged *history.Snapshot[SnapshotID, Manifest],
	derived []string,
) (bool, error) {
	if !staged.Pending {
		return r.spareOrphanFence(ctx, abortPath)
	}
	head, pErr := r.ds.history.ReadPointer(ctx)
	var currentHead SnapshotID
	switch {
	case pErr == nil:
		currentHead = head
	case !errors.Is(pErr, ErrNotFound):
		return true, pErr
	}
	if currentHead == id {
		return r.spareOrphanFence(ctx, abortPath)
	}
	live, mErr := r.ds.anyManifest(ctx, id, derived)
	if mErr != nil {
		return true, mErr
	}
	if live {
		return r.spareOrphanFence(ctx, abortPath)
	}
	if currentHead == staged.Manifest.ParentSnapshotID {
		if began, ok := history.Instant(id); !ok || time.Since(began) < orphanStagedHold {
			return r.spareOrphanFence(ctx, abortPath)
		}
	}
	if !r.dryRun {
		r.ds.deleteOrphanStaged(ctx, id)
	}
	return false, nil
}

func (d *dataset) deleteOrphanStaged(ctx context.Context, id SnapshotID) {
	count := 0
	for i := range 1024 {
		ok, err := d.store.Exists(ctx, d.layout.stagedAttemptPath(d.id, id, i))
		if err != nil || !ok {
			break
		}
		count = i + 1
	}
	for i := count - 1; i >= 0; i-- {
		errs.IgnoreError(d.store.Delete(ctx, d.layout.stagedAttemptPath(d.id, id, i)))
	}
	errs.IgnoreError(d.store.Delete(ctx, d.layout.stagedManifestPath(d.id, id)))
}

func (r sweepRun) delete(ctx context.Context, p string) error {
	if r.dryRun {
		return nil
	}
	return deleteObject(ctx, r.ds.store, p)
}

// recordedSizes maps each inventory path to its recorded size; empty for a
// snapshot with no tombstone.
func recordedSizes(t tombstone) map[string]int64 {
	sizes := make(map[string]int64, len(t.Objects))
	for _, obj := range t.Objects {
		sizes[obj.Path] = obj.SizeBytes
	}
	return sizes
}

// count meters one deleted object: its recorded size when an inventory
// lists it, otherwise as unsized and, for a never-committed snapshot, as an
// orphan.
func (r *SweepReport) count(p string, sizes map[string]int64, orphan bool) {
	r.Objects++
	if size, ok := sizes[p]; ok {
		r.Bytes += size
		return
	}
	r.Unsized++
	if orphan {
		r.Orphans++
	}
}
