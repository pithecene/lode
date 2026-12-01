// Package datasetscan inspects persisted Lode dataset state using the shared
// datasetlayout grammar without duplicating path or validation logic across
// lode/inspect and lode/maintain.
package datasetscan

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/pithecene/lode/internal/datasetlayout"
	"github.com/pithecene/lode/internal/errs"
	"github.com/pithecene/lode/internal/history"
	"github.com/pithecene/lode/internal/partref"
	"github.com/pithecene/lode/internal/storepath"
	"github.com/pithecene/lode/internal/validate"
	"github.com/pithecene/lode/lode"
)

// HeadState classifies the dataset's latest pointer state.
type HeadState string

// HeadState values report whether latest is committed, pending, or absent.
const (
	HeadCommitted            HeadState = "committed"
	HeadPendingRecoverable   HeadState = "pending-recoverable"
	HeadPendingUnrecoverable HeadState = "pending-unrecoverable"
	HeadPointerless          HeadState = "pointerless"
)

// ResolveStore validates the common store factory, dataset ID, and options for
// inspect and maintain entrypoints before opening the store.
func ResolveStore[S lode.ObjectStore](
	prefix string,
	factory lode.Factory[S],
	id lode.DatasetID,
	applyOpts func() error,
) (S, error) {
	var zero S
	if factory == nil {
		return zero, validate.Argument("%s: store factory must not be nil", prefix)
	}
	if !storepath.Segment(string(id)) {
		return zero, validate.Argument("%s: dataset ID %q must be %s", prefix, id, storepath.SegmentRule)
	}
	if err := applyOpts(); err != nil {
		return zero, err
	}
	store, err := factory()
	if err != nil {
		return zero, err
	}
	if validate.Nil(store) {
		return zero, validate.Argument("%s: factory returned nil store", prefix)
	}
	return store, nil
}

// Tombstone is the wire representation of an expiry tombstone.
type Tombstone struct {
	SnapshotID        lode.SnapshotID  `json:"snapshot_id"`
	RequestedAt       time.Time        `json:"requested_at"`
	ManifestCreatedAt time.Time        `json:"manifest_created_at"`
	Objects           []lode.ObjectRef `json:"objects"`
	LegacyFiles       []lode.ObjectRef `json:"files,omitempty"`
}

// MissingRef identifies a partition reference absent for a live Hive snapshot.
type MissingRef struct {
	SnapshotID lode.SnapshotID
	Partition  string
}

// Issue records an integrity or metadata anomaly observed during scanning.
type Issue struct {
	Kind       string
	Path       string
	SnapshotID lode.SnapshotID
	Detail     string
}

// PreCanonical holds a legacy Hive snapshot that lacks a canonical manifest.
type PreCanonical struct {
	ID       lode.SnapshotID
	Source   string
	RawBytes []byte
	Manifest *lode.Manifest
}

// StagedPending holds the highest staged manifest attempt of a snapshot.
type StagedPending struct {
	ID          lode.SnapshotID
	HighestSlot int // -1 when loaded from legacy staged/<id>.json
	RawBytes    []byte
	Manifest    *lode.Manifest
}

// Inventory is the complete read-only structural picture of one dataset.
type Inventory struct {
	DatasetID          lode.DatasetID
	Grammar            datasetlayout.Grammar
	Partitioned        bool
	Flat               bool
	HeadID             lode.SnapshotID
	HeadState          HeadState
	HeadManifest       *lode.Manifest
	StagedHead         *StagedPending
	IndexMarkerPresent bool
	IndexMarkerValid   bool
	IndexMarkerThrough lode.SnapshotID
	Canonical          map[lode.SnapshotID]*lode.Manifest
	PreCanonical       []PreCanonical
	Live               map[lode.SnapshotID]*lode.Manifest
	RefsBySnap         map[lode.SnapshotID]map[string]struct{}
	LegacyPartManifest map[lode.SnapshotID][]string
	DataBySnap         map[lode.SnapshotID][]string
	Tombstones         map[lode.SnapshotID]Tombstone
	IncompleteExpiries []lode.SnapshotID
	PendingStaged      []lode.SnapshotID
	MissingRefs        []MissingRef
	OrphanObjects      []string
	FormatVersions     []string
	Protocols          []string
	Issues             []Issue

	mu          sync.Mutex
	concurrency int
	progress    *Reporter
}

// ScanWithConcurrency inspects dataset id in store using up to concurrency
// bounded worker goroutines for object reads.
func ScanWithConcurrency(ctx context.Context, store lode.ObjectStore, id lode.DatasetID, flat bool, concurrency int) (*Inventory, error) {
	return ScanWithProgress(ctx, store, id, flat, concurrency, nil)
}

// ScanWithProgress is ScanWithConcurrency that also reports its phases and
// steps to progress, which may be nil. Reporting makes no store call. A phase
// that fails or is canceled reports no EventPhaseFinished.
func ScanWithProgress(
	ctx context.Context,
	store lode.ObjectStore,
	id lode.DatasetID,
	flat bool,
	concurrency int,
	progress *Reporter,
) (*Inventory, error) {
	if concurrency <= 0 {
		concurrency = DefaultConcurrency
	}
	unpart := datasetlayout.NewGrammar(flat, false)
	progress.BeginPhase(PhaseDiscovery)
	progress.BeginStep(StepHeadPointer, 1)
	headID, hasPointer, err := ReadLatest(ctx, store, unpart.LatestPointerPath(string(id)))
	if err != nil {
		return nil, err
	}
	progress.Advance(1)
	// The store returns a listing only when it is whole, so the step reports
	// before the call and once after it, never per page.
	progress.BeginStep(StepListedKeys, UnknownTotal)
	keys, err := store.List(ctx, unpart.DatasetPrefix(string(id)))
	if err != nil {
		return nil, fmt.Errorf("failed to list dataset %s: %w", id, err)
	}
	progress.Settle(len(keys))
	if !hasPointer && len(keys) == 0 {
		return nil, fmt.Errorf("lode: dataset %s: %w", id, lode.ErrNotFound)
	}
	if err := endPhase(ctx, progress); err != nil {
		return nil, err
	}
	g := detectGrammar(flat, string(id), keys)
	inv := &Inventory{
		DatasetID:          id,
		Grammar:            g,
		Partitioned:        g.Partitioned,
		Flat:               flat,
		HeadID:             headID,
		Canonical:          make(map[lode.SnapshotID]*lode.Manifest),
		Live:               make(map[lode.SnapshotID]*lode.Manifest),
		RefsBySnap:         make(map[lode.SnapshotID]map[string]struct{}),
		LegacyPartManifest: make(map[lode.SnapshotID][]string),
		DataBySnap:         make(map[lode.SnapshotID][]string),
		Tombstones:         make(map[lode.SnapshotID]Tombstone),
		concurrency:        concurrency,
		progress:           progress,
	}
	if err := inv.collect(ctx, store, keys, hasPointer); err != nil {
		return nil, err
	}
	return inv, nil
}

func detectGrammar(flat bool, ds string, keys []string) datasetlayout.Grammar {
	hive := datasetlayout.NewGrammar(flat, true)
	for _, k := range keys {
		if k == hive.IndexCompletePath(ds) {
			return hive
		}
		if sp, ok := hive.Parse(k); ok && sp.Dataset == ds {
			return hive
		}
	}
	return datasetlayout.NewGrammar(flat, false)
}

// ReadLatest reads the latest pointer, returning ErrRemoved when fenced.
func ReadLatest(ctx context.Context, store lode.ObjectStore, pointerPath string) (lode.SnapshotID, bool, error) {
	raw, err := ReadBytes(ctx, store, pointerPath)
	if errors.Is(err, lode.ErrNotFound) {
		return "", false, nil
	}
	if err != nil {
		return "", false, err
	}
	target := strings.TrimSpace(string(raw))
	if target == history.RemovedPointer {
		return "", true, lode.ErrRemoved
	}
	return lode.SnapshotID(target), true, nil
}

// ReadBytes reads the full byte content of key from store.
func ReadBytes(ctx context.Context, store lode.ObjectStore, key string) ([]byte, error) {
	rc, err := store.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	defer func() { errs.DiscardClose(rc) }()
	data, err := io.ReadAll(rc)
	if err != nil {
		return nil, fmt.Errorf("lode: failed to read %s: %w", key, err)
	}
	return data, nil
}

func (inv *Inventory) collect(ctx context.Context, store lode.ObjectStore, keys []string, hasPointer bool) error {
	inv.progress.BeginPhase(PhaseMetadata)
	partManifests, stagedSet, err := inv.classifyKeys(ctx, store, keys)
	if err != nil {
		return err
	}
	for id := range stagedSet {
		inv.PendingStaged = append(inv.PendingStaged, id)
	}
	slices.Sort(inv.PendingStaged)

	if err := errors.Join(inv.loadPreCanonical(ctx, store, partManifests), inv.checkIndexMarker(ctx, store)); err != nil { //nolint:errjoin // reason: the phase completes only after its loads succeed
		return err
	}
	if err := endPhase(ctx, inv.progress); err != nil { //nolint:errjoin // reason: reconciliation starts only after the metadata phase completes
		return err
	}
	return inv.finishCollect(ctx, store, keys, hasPointer)
}

func (inv *Inventory) finishCollect(ctx context.Context, store lode.ObjectStore, keys []string, hasPointer bool) error {
	inv.progress.BeginPhase(PhaseReconciliation)
	inv.progress.BeginStep(StepHeadResolution, 1)
	if err := inv.resolveHead(ctx, store, hasPointer); err != nil {
		return err
	}
	inv.progress.Advance(1)
	contradicted, err := inv.verifyTombstoneCopies(ctx, store)
	if err != nil {
		return err
	}
	inv.computeCompletenessAndOrphans(keys, contradicted)
	inv.checkProtocolRegression()
	return endPhase(ctx, inv.progress)
}

// endPhase reports the current phase complete, unless ctx has ended: a phase
// whose last step made no store call would otherwise report a completion
// after a cancellation.
func endPhase(ctx context.Context, progress *Reporter) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	progress.EndPhase()
	return nil
}

type scanTaskKind uint8

const (
	taskTombstone scanTaskKind = iota
	taskCanonical
	taskReference
)

type scanTask struct {
	kind scanTaskKind
	key  string
	id   lode.SnapshotID
	part string
}

func (inv *Inventory) classifyKeys(
	ctx context.Context,
	store lode.ObjectStore,
	keys []string,
) (map[lode.SnapshotID][]string, map[lode.SnapshotID]struct{}, error) {
	ds := string(inv.DatasetID)
	tombPref := inv.Grammar.TombstonesPrefix(ds)
	stagedPref := inv.Grammar.StagedPrefix(ds)
	partManifests := make(map[lode.SnapshotID][]string)
	stagedSet := make(map[lode.SnapshotID]struct{})
	var tasks []scanTask

	for _, k := range keys {
		if id, ok := parseTombstoneKey(k, tombPref); ok {
			tasks = append(tasks, scanTask{kind: taskTombstone, key: k, id: id})
			continue
		}
		if sid := parseStagedKey(k, stagedPref); sid != "" {
			stagedSet[lode.SnapshotID(sid)] = struct{}{}
			continue
		}
		if t, hasTask := inv.indexGrammarKey(k, partManifests); hasTask {
			tasks = append(tasks, t)
		}
	}
	inv.progress.BeginStep(StepMetadataObjects, len(tasks))
	err := RunParallel(ctx, inv.concurrency, tasks, func(wCtx context.Context, _ int, t scanTask) error {
		return inv.counted(inv.runScanTask(wCtx, store, t))
	})
	if err != nil {
		return nil, nil, err
	}
	inv.sortIssues()
	return partManifests, stagedSet, nil
}

func (inv *Inventory) runScanTask(ctx context.Context, store lode.ObjectStore, t scanTask) error {
	switch t.kind {
	case taskTombstone:
		return inv.loadTombstone(ctx, store, t.key, t.id)
	case taskCanonical:
		return inv.loadCanonicalManifest(ctx, store, t.key, t.id)
	default:
		return inv.loadReference(ctx, store, t.key, t.id, t.part)
	}
}

// counted advances the current progress step by one unit of work that ended
// without error, and passes err through.
func (inv *Inventory) counted(err error) error {
	if err == nil {
		inv.progress.Advance(1)
	}
	return err
}

func parseTombstoneKey(k, tombPref string) (lode.SnapshotID, bool) {
	rest, ok := strings.CutPrefix(k, tombPref)
	if !ok || !history.IsGeneratedID(rest) {
		return "", false
	}
	return lode.SnapshotID(rest), true
}

func parseStagedKey(k, stagedPref string) string {
	if id := datasetlayout.StagedAttemptID(k, stagedPref); id != "" {
		return id
	}
	return datasetlayout.LegacyStagedID(k, stagedPref)
}

func (inv *Inventory) indexGrammarKey(
	k string,
	partManifests map[lode.SnapshotID][]string,
) (scanTask, bool) {
	sp, ok := inv.Grammar.Parse(k)
	if !ok || sp.Dataset != string(inv.DatasetID) {
		return scanTask{}, false
	}
	sid := lode.SnapshotID(sp.Snapshot)
	switch sp.Kind {
	case datasetlayout.ManifestLeaf:
		if sp.Partition == "" {
			return scanTask{kind: taskCanonical, key: k, id: sid}, true
		}
		partManifests[sid] = append(partManifests[sid], k)
		inv.LegacyPartManifest[sid] = append(inv.LegacyPartManifest[sid], k)
	case datasetlayout.ReferenceLeaf:
		return scanTask{kind: taskReference, key: k, id: sid, part: sp.Partition}, true
	case datasetlayout.DataLeaf:
		inv.DataBySnap[sid] = append(inv.DataBySnap[sid], k)
	}
	return scanTask{}, false
}

func (inv *Inventory) sortIssues() {
	slices.SortFunc(inv.Issues, func(a, b Issue) int {
		if c := strings.Compare(a.Path, b.Path); c != 0 {
			return c
		}
		return strings.Compare(a.Kind, b.Kind)
	})
}

func (inv *Inventory) loadTombstone(ctx context.Context, store lode.ObjectStore, key string, id lode.SnapshotID) error {
	raw, err := ReadBytes(ctx, store, key)
	if errors.Is(err, lode.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	t, vErr := DecodeTombstone(raw, id)
	inv.mu.Lock()
	defer inv.mu.Unlock()
	if vErr == nil {
		inv.Tombstones[id] = t
	} else {
		inv.Issues = append(inv.Issues, Issue{Kind: "invalid-tombstone", Path: key, SnapshotID: id, Detail: vErr.Error()})
	}
	return nil
}

func (inv *Inventory) loadCanonicalManifest(ctx context.Context, store lode.ObjectStore, key string, id lode.SnapshotID) error {
	raw, err := ReadBytes(ctx, store, key)
	if errors.Is(err, lode.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	m, vErr := DecodeManifestBytes(raw, inv.DatasetID, id)
	inv.mu.Lock()
	defer inv.mu.Unlock()
	if vErr == nil {
		inv.Canonical[id] = m
		inv.Live[id] = m
	} else {
		inv.Issues = append(inv.Issues, Issue{Kind: "invalid-manifest", Path: key, SnapshotID: id, Detail: vErr.Error()})
	}
	return nil
}

func (inv *Inventory) loadReference(ctx context.Context, store lode.ObjectStore, key string, id lode.SnapshotID, part string) error {
	raw, err := ReadBytes(ctx, store, key)
	if errors.Is(err, lode.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	_, vErr := partref.DecodeReference(raw, string(inv.DatasetID), string(id), part)
	inv.mu.Lock()
	defer inv.mu.Unlock()
	if vErr == nil {
		if inv.RefsBySnap[id] == nil {
			inv.RefsBySnap[id] = make(map[string]struct{})
		}
		inv.RefsBySnap[id][part] = struct{}{}
	} else {
		inv.Issues = append(inv.Issues, Issue{Kind: "invalid-reference", Path: key, SnapshotID: id, Detail: vErr.Error()})
	}
	return nil
}

func (inv *Inventory) loadPreCanonical(ctx context.Context, store lode.ObjectStore, partManifests map[lode.SnapshotID][]string) error {
	var ids []lode.SnapshotID
	for id := range partManifests {
		if _, hasCanon := inv.Canonical[id]; !hasCanon {
			if _, tomb := inv.Tombstones[id]; !tomb {
				ids = append(ids, id)
			}
		}
	}
	slices.Sort(ids)
	for _, id := range ids {
		slices.Sort(partManifests[id])
	}
	inv.progress.BeginStep(StepPreCanonicalManifests, len(ids))
	err := RunParallel(ctx, inv.concurrency, ids, func(wCtx context.Context, _ int, id lode.SnapshotID) error {
		return inv.counted(inv.loadPreCanonicalManifest(wCtx, store, id, partManifests[id][0]))
	})
	if err != nil {
		return err
	}
	slices.SortFunc(inv.PreCanonical, func(a, b PreCanonical) int {
		return strings.Compare(string(a.ID), string(b.ID))
	})
	inv.sortIssues()
	return nil
}

func (inv *Inventory) loadPreCanonicalManifest(ctx context.Context, store lode.ObjectStore, id lode.SnapshotID, src string) error {
	raw, rErr := ReadBytes(ctx, store, src)
	if errors.Is(rErr, lode.ErrNotFound) {
		return nil
	}
	if rErr != nil {
		return rErr
	}
	m, vErr := DecodeManifestBytes(raw, inv.DatasetID, id)
	inv.mu.Lock()
	defer inv.mu.Unlock()
	if vErr != nil {
		inv.Issues = append(inv.Issues, Issue{Kind: "invalid-manifest", Path: src, SnapshotID: id, Detail: vErr.Error()})
		return nil
	}
	inv.PreCanonical = append(inv.PreCanonical, PreCanonical{ID: id, Source: src, RawBytes: raw, Manifest: m})
	inv.Live[id] = m
	return nil
}

func (inv *Inventory) checkIndexMarker(ctx context.Context, store lode.ObjectStore) error {
	if !inv.Partitioned {
		return nil
	}
	inv.progress.BeginStep(StepIndexMarker, 1)
	return inv.counted(inv.readIndexMarker(ctx, store))
}

func (inv *Inventory) readIndexMarker(ctx context.Context, store lode.ObjectStore) error {
	markerKey := inv.Grammar.IndexCompletePath(string(inv.DatasetID))
	raw, err := ReadBytes(ctx, store, markerKey)
	if errors.Is(err, lode.ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	inv.IndexMarkerPresent = true
	if marker, vErr := partref.DecodeIndexComplete(raw, string(inv.DatasetID)); vErr == nil {
		inv.IndexMarkerValid = true
		inv.IndexMarkerThrough = lode.SnapshotID(marker.ThroughSnapshotID)
	} else {
		inv.Issues = append(inv.Issues, Issue{Kind: "invalid-index-marker", Path: markerKey, Detail: vErr.Error()})
	}
	return nil
}

func (inv *Inventory) checkProtocolRegression() {
	if !inv.Partitioned || !inv.IndexMarkerValid || inv.HeadState != HeadCommitted || inv.HeadManifest == nil {
		return
	}
	seen := make(map[lode.SnapshotID]struct{})
	for cur := inv.HeadID; cur != ""; {
		if _, dup := seen[cur]; dup {
			return
		}
		seen[cur] = struct{}{}
		m, ok := inv.Live[cur]
		if !ok {
			return
		}
		if m.FormatVersion != "1.3.0" || m.PartitionIndex != lode.PartitionIndexComplete {
			inv.Issues = append(inv.Issues, Issue{
				Kind:       "protocol-regression",
				Path:       inv.Grammar.ManifestPath(string(inv.DatasetID), string(cur)),
				SnapshotID: cur,
				Detail:     fmt.Sprintf("post-migration snapshot records format %s (partition_index=%q)", m.FormatVersion, m.PartitionIndex),
			})
			return
		}
		if cur == inv.IndexMarkerThrough {
			return
		}
		cur = m.ParentSnapshotID
	}
}

func (inv *Inventory) resolveHead(ctx context.Context, store lode.ObjectStore, hasPointer bool) error {
	if !hasPointer || inv.HeadID == "" {
		inv.HeadState = HeadPointerless
		return nil
	}
	if !storepath.Segment(string(inv.HeadID)) || !history.IsGeneratedID(inv.HeadID) {
		inv.HeadState = HeadPendingUnrecoverable
		inv.Issues = append(inv.Issues, Issue{Kind: "invalid-head-pointer", Path: inv.Grammar.LatestPointerPath(string(inv.DatasetID)), SnapshotID: inv.HeadID, Detail: "pointer is not a generated snapshot ID"})
		return nil
	}
	if m, ok := inv.Live[inv.HeadID]; ok {
		inv.HeadState = HeadCommitted
		inv.HeadManifest = m
		return nil
	}
	aborted, err := store.Exists(ctx, inv.Grammar.AbortedPath(string(inv.DatasetID), string(inv.HeadID)))
	if err != nil {
		return fmt.Errorf("failed to check abort marker: %w", err)
	}
	if !aborted {
		staged, sErr := ProbeStaged(ctx, store, inv.DatasetID, inv.HeadID, inv.Flat)
		if sErr != nil && !errors.Is(sErr, lode.ErrNotFound) {
			return sErr
		}
		if sErr == nil {
			inv.HeadState = HeadPendingRecoverable
			inv.StagedHead = staged
			if !inv.Partitioned && staged.Manifest.Partitioner == "hive" {
				inv.Grammar = datasetlayout.NewGrammar(inv.Flat, true)
				inv.Partitioned = true
			}
			return nil
		}
	}
	inv.HeadState = HeadPendingUnrecoverable
	return nil
}

// ProbeStaged probes per-attempt staged manifests (0..k) or legacy
// staged/<id>.json, returning lode.ErrNotFound when neither exists.
func ProbeStaged(ctx context.Context, store lode.ObjectStore, ds lode.DatasetID, id lode.SnapshotID, flat bool) (*StagedPending, error) {
	g := datasetlayout.NewGrammar(flat, false)
	var latestRaw []byte
	var latestManifest *lode.Manifest
	highest := -1
	for attempt := 0; ; attempt++ {
		p := g.StagedAttemptPath(string(ds), string(id), attempt)
		raw, err := ReadBytes(ctx, store, p)
		if errors.Is(err, lode.ErrNotFound) {
			break
		}
		if err != nil {
			return nil, err
		}
		m, vErr := DecodeManifestBytes(raw, ds, id)
		if vErr != nil {
			return nil, vErr
		}
		latestRaw, latestManifest, highest = raw, m, attempt
	}
	if latestManifest != nil {
		return &StagedPending{ID: id, HighestSlot: highest, RawBytes: latestRaw, Manifest: latestManifest}, nil
	}
	legacyRaw, err := ReadBytes(ctx, store, g.StagedManifestPath(string(ds), string(id)))
	if errors.Is(err, lode.ErrNotFound) {
		return nil, lode.ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	m, vErr := DecodeManifestBytes(legacyRaw, ds, id)
	if vErr != nil {
		return nil, vErr
	}
	return &StagedPending{ID: id, HighestSlot: -1, RawBytes: legacyRaw, Manifest: m}, nil
}

func (inv *Inventory) verifyTombstoneCopies(ctx context.Context, store lode.ObjectStore) (map[lode.SnapshotID]struct{}, error) {
	contradicted := make(map[lode.SnapshotID]struct{})
	inv.progress.BeginStep(StepTombstonesChecked, len(inv.Tombstones))
	for id, t := range inv.Tombstones {
		bad, err := inv.tombstoneContradicted(ctx, store, id, t)
		if cErr := inv.counted(err); cErr != nil {
			return nil, cErr
		}
		if bad {
			contradicted[id] = struct{}{}
		}
	}
	return contradicted, nil
}

func (inv *Inventory) tombstoneContradicted(ctx context.Context, store lode.ObjectStore, id lode.SnapshotID, t Tombstone) (bool, error) {
	tombPath := inv.Grammar.TombstonePath(string(inv.DatasetID), string(id))
	if m, ok := inv.Canonical[id]; ok && !TombstoneDescribes(t, m) {
		inv.Issues = append(inv.Issues, Issue{Kind: "contradicted-tombstone", Path: tombPath, SnapshotID: id, Detail: "tombstone does not match canonical manifest"})
		return true, nil
	}
	if !inv.Partitioned {
		return false, nil
	}
	return inv.checkLegacyTombstoneCopies(ctx, store, id, t, tombPath)
}

func (inv *Inventory) checkLegacyTombstoneCopies(
	ctx context.Context,
	store lode.ObjectStore,
	id lode.SnapshotID,
	t Tombstone,
	tombPath string,
) (bool, error) {
	ds := string(inv.DatasetID)
	candidates := slices.Clone(inv.LegacyPartManifest[id])
	allRefs := append(slices.Clone(t.Objects), pathsToObjectRefs(inv.DataBySnap[id])...)
	for _, part := range OwnedPartitions(inv.Grammar, inv.DatasetID, id, allRefs) {
		p := inv.Grammar.ManifestPathInPartition(ds, string(id), part)
		if !slices.Contains(candidates, p) {
			candidates = append(candidates, p)
		}
	}
	slices.Sort(candidates)
	for _, p := range candidates {
		raw, err := ReadBytes(ctx, store, p)
		if errors.Is(err, lode.ErrNotFound) {
			continue
		}
		if err != nil {
			return false, err
		}
		m, vErr := DecodeManifestBytes(raw, inv.DatasetID, id)
		if vErr == nil && TombstoneDescribes(t, m) {
			continue
		}
		detail := "tombstone does not match partition manifest"
		if vErr != nil {
			detail = vErr.Error()
		}
		inv.Issues = append(inv.Issues, Issue{Kind: "contradicted-tombstone", Path: tombPath, SnapshotID: id, Detail: detail})
		return true, nil
	}
	return false, nil
}

func pathsToObjectRefs(paths []string) []lode.ObjectRef {
	refs := make([]lode.ObjectRef, len(paths))
	for i, p := range paths {
		refs[i] = lode.ObjectRef{Path: p}
	}
	return refs
}

func (inv *Inventory) computeCompletenessAndOrphans(keys []string, contradicted map[lode.SnapshotID]struct{}) {
	versions := make(map[string]struct{})
	protocols := make(map[string]struct{})

	var liveIDs []lode.SnapshotID
	for id := range inv.Tombstones {
		if _, bad := contradicted[id]; bad {
			continue
		}
		_, hasCanon := inv.Canonical[id]
		hasPart := len(inv.LegacyPartManifest[id]) > 0 || len(inv.RefsBySnap[id]) > 0
		hasData := len(inv.DataBySnap[id]) > 0
		delete(inv.Live, id)
		if hasCanon || hasPart || hasData {
			inv.IncompleteExpiries = append(inv.IncompleteExpiries, id)
		}
	}
	slices.Sort(inv.IncompleteExpiries)

	for id, m := range inv.Live {
		liveIDs = append(liveIDs, id)
		versions[m.FormatVersion] = struct{}{}
		if m.PublicationProtocol != "" {
			protocols[m.PublicationProtocol] = struct{}{}
		}
	}
	slices.Sort(liveIDs)
	inv.FormatVersions = sortedKeys(versions)
	inv.Protocols = sortedKeys(protocols)

	if inv.Partitioned {
		inv.findMissingReferences(liveIDs)
	}
	inv.findOrphans(keys)
}

func (inv *Inventory) findMissingReferences(liveIDs []lode.SnapshotID) {
	for _, id := range liveIDs {
		m := inv.Live[id]
		refs := inv.RefsBySnap[id]
		needed := OwnedPartitions(inv.Grammar, inv.DatasetID, id, m.Objects)
		for _, part := range needed {
			if _, ok := refs[part]; !ok {
				inv.MissingRefs = append(inv.MissingRefs, MissingRef{SnapshotID: id, Partition: part})
			}
		}
	}
}

func (inv *Inventory) findOrphans(keys []string) {
	for _, k := range keys {
		sp, ok := inv.Grammar.Parse(k)
		if !ok || sp.Dataset != string(inv.DatasetID) || (sp.Kind != datasetlayout.DataLeaf && sp.Kind != datasetlayout.ReferenceLeaf) {
			continue
		}
		sid := lode.SnapshotID(sp.Snapshot)
		if _, live := inv.Live[sid]; live {
			continue
		}
		if _, tomb := inv.Tombstones[sid]; tomb {
			continue
		}
		if inv.StagedHead != nil && inv.StagedHead.ID == sid {
			continue
		}
		inv.OrphanObjects = append(inv.OrphanObjects, k)
	}
	slices.Sort(inv.OrphanObjects)
}

// OwnedPartitions extracts sorted unique Hive partition paths from objects of snapshot.
func OwnedPartitions(g datasetlayout.Grammar, ds lode.DatasetID, snap lode.SnapshotID, objects []lode.ObjectRef) []string {
	seen := make(map[string]struct{})
	for _, obj := range objects {
		sp, ok := g.Parse(obj.Path)
		if ok && sp.Kind == datasetlayout.DataLeaf && sp.Dataset == string(ds) && sp.Snapshot == string(snap) && sp.Partition != "" && datasetlayout.ValidPartitionPath(sp.Partition) {
			seen[sp.Partition] = struct{}{}
		}
	}
	return sortedKeys(seen)
}

func sortedKeys(m map[string]struct{}) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}

// DecodeManifestBytes unmarshals and validates a dataset Manifest.
func DecodeManifestBytes(data []byte, wantDS lode.DatasetID, wantSnap lode.SnapshotID) (*lode.Manifest, error) {
	var m lode.Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("lode: failed to unmarshal manifest: %w", err)
	}
	checks := []validate.Check{
		{Invalid: m.SchemaName != "lode-manifest", Field: "schema_name", Message: fmt.Sprintf("got %q, want \"lode-manifest\"", m.SchemaName)},
		{Invalid: wantDS != "" && m.DatasetID != wantDS, Field: "dataset_id", Message: fmt.Sprintf("got %q, want %q", m.DatasetID, wantDS)},
		{Invalid: wantSnap != "" && m.SnapshotID != wantSnap, Field: "snapshot_id", Message: fmt.Sprintf("got %q, want %q", m.SnapshotID, wantSnap)},
		{Invalid: m.CreatedAt.IsZero(), Field: "created_at", Message: "is required"},
		{Invalid: !m.Metadata.Valid(), Field: "metadata", Message: "must be a valid JSON object"},
		{Invalid: m.Objects == nil, Field: "objects", Message: "must not be nil"},
		{Invalid: m.RowCount < 0, Field: "row_count", Message: "must be non-negative"},
		{Invalid: m.Compressor == "", Field: "compressor", Message: "is required"},
		{Invalid: m.Partitioner != "noop" && m.Partitioner != "hive", Field: "partitioner", Message: fmt.Sprintf("unsupported %q", m.Partitioner)},
	}
	if err := validate.FirstInvalid(checks); err != nil {
		return nil, err
	}
	if err := validateManifestObjects(m.Objects); err != nil {
		return nil, err
	}
	return &m, checkManifestVersion(&m)
}

func validateManifestObjects(objects []lode.ObjectRef) error {
	for i, obj := range objects {
		if key, ok := storepath.Key(obj.Path); !ok || key != obj.Path {
			return &validate.ManifestError{
				Field:   fmt.Sprintf("objects[%d].path", i),
				Message: fmt.Sprintf("invalid object path %q", obj.Path),
			}
		}
		if obj.SizeBytes < 0 {
			return &validate.ManifestError{
				Field:   fmt.Sprintf("objects[%d].size_bytes", i),
				Message: "must be non-negative",
			}
		}
	}
	return nil
}

func checkManifestVersion(m *lode.Manifest) error {
	switch m.FormatVersion {
	case "1.0.0", "1.1.0", "1.2.0":
		if m.PublicationProtocol != "" || m.PartitionIndex != "" {
			return &validate.ManifestError{Field: "publication_protocol", Message: "protocol and partition_index must be empty before 1.3.0"}
		}
		return nil
	case "1.3.0":
		want := lode.PublicationProtocolIndexFirst
		if m.Partitioner == "noop" {
			want = lode.PublicationProtocolCanonical
		}
		if m.PublicationProtocol != want {
			return &validate.ManifestError{Field: "publication_protocol", Message: fmt.Sprintf("got %q, want %q", m.PublicationProtocol, want)}
		}
		if m.PartitionIndex != "" && (m.Partitioner == "noop" || m.PartitionIndex != lode.PartitionIndexComplete) {
			return &validate.ManifestError{Field: "partition_index", Message: fmt.Sprintf("invalid %q", m.PartitionIndex)}
		}
		return nil
	default:
		return &validate.ManifestError{Field: "format_version", Message: fmt.Sprintf("unsupported %q", m.FormatVersion)}
	}
}

// DecodeTombstone parses and validates a tombstone object.
func DecodeTombstone(data []byte, wantID lode.SnapshotID) (Tombstone, error) {
	if len(data) == 0 {
		return Tombstone{}, errors.New("lode: empty tombstone")
	}
	var t Tombstone
	if err := json.Unmarshal(data, &t); err != nil {
		return Tombstone{}, fmt.Errorf("lode: failed to unmarshal tombstone: %w", err)
	}
	if t.Objects == nil && t.LegacyFiles != nil {
		t.Objects = t.LegacyFiles
	}
	if t.SnapshotID != wantID || t.Objects == nil {
		return Tombstone{}, fmt.Errorf("lode: invalid tombstone for %s", wantID)
	}
	return t, nil
}

// TombstoneDescribes reports whether t matches manifest m's CreatedAt and object inventory.
func TombstoneDescribes(t Tombstone, m *lode.Manifest) bool {
	return t.ManifestCreatedAt.Equal(m.CreatedAt) &&
		slices.EqualFunc(t.Objects, m.Objects, func(a, b lode.ObjectRef) bool {
			return a.Path == b.Path && a.SizeBytes == b.SizeBytes
		})
}
