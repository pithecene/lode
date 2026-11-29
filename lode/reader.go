package lode

import (
	"context"
	"errors"
	"fmt"
	"io"
	"iter"
	"slices"
	"sort"
	"strings"
	"sync"

	"github.com/pithecene/lode/internal/errs"

	"github.com/pithecene/lode/internal/history"
	"github.com/pithecene/lode/internal/storepath"
	"github.com/pithecene/lode/internal/validate"
)

// -----------------------------------------------------------------------------
// Listing (CONTRACT_READ_API.md)
// -----------------------------------------------------------------------------

// listDatasets returns the IDs of committed datasets under datasets/. When the
// store implements PrefixLister, discovery uses shallow prefix enumeration plus
// per-dataset pointer/manifest checks (O(D) instead of scanning every object).
// Uncommitted and removed datasets are invisible, and an empty store returns an
// empty slice.
func listDatasets(ctx context.Context, store ObjectStore, flat bool, opts DatasetListOptions) ([]DatasetID, error) {
	if flat {
		return nil, ErrDatasetsNotModeled
	}
	if lister, ok := store.(PrefixLister); ok {
		return listDatasetsByPrefix(ctx, store, lister, opts)
	}
	return listDatasetsByScan(ctx, store, opts)
}

func listDatasetsByPrefix(ctx context.Context, store ObjectStore, lister PrefixLister, opts DatasetListOptions) ([]DatasetID, error) {
	prefixes, err := lister.ListPrefixes(ctx, datasetsDir+"/")
	if err != nil {
		return nil, err
	}
	unpart := newPathGrammar(false, false)
	hive := newPathGrammar(false, true)
	datasets := make([]DatasetID, 0, len(prefixes))
	for _, p := range prefixes {
		rel, ok := strings.CutPrefix(p, datasetsDir+"/")
		if !ok {
			continue
		}
		seg, ok := strings.CutSuffix(rel, "/")
		if !ok || !storepath.Segment(seg) {
			continue
		}
		id := DatasetID(seg)
		committed, err := datasetHasCommittedManifest(ctx, store, id, unpart, hive)
		if err != nil {
			return nil, err
		}
		if committed {
			datasets = append(datasets, id)
		}
	}
	sort.Slice(datasets, func(i, j int) bool { return datasets[i] < datasets[j] })
	return cursorWindow(datasets, func(id DatasetID) bool { return id > opts.StartAfter }, opts.Limit), nil
}

func datasetHasCommittedManifest(ctx context.Context, store ObjectStore, id DatasetID, unpart, hive pathGrammar) (bool, error) {
	pointer := join(datasetsDir, string(id), latestFile)
	rc, err := store.Get(ctx, pointer)
	if err == nil {
		data, readErr := io.ReadAll(rc)
		errs.DiscardClose(rc)
		if readErr != nil {
			return false, fmt.Errorf("lode: failed to read latest pointer: %w", readErr)
		}
		target := strings.TrimSpace(string(data))
		if target == history.RemovedPointer {
			return false, nil
		}
		snapID := SnapshotID(target)
		if history.IsGeneratedID(snapID) {
			for _, g := range []pathGrammar{unpart, hive} {
				ok, exErr := store.Exists(ctx, g.objectPath(id, "", snapID, "", manifestFile))
				if exErr != nil {
					return false, exErr
				}
				if ok {
					return true, nil
				}
			}
		}
	} else if !errors.Is(err, ErrNotFound) {
		return false, err
	}

	// Fallback for pointerless pre-v0.10 datasets or datasets with a pending
	// commit on top of an already-committed history.
	keys, err := store.List(ctx, datasetsDir+"/"+string(id)+"/")
	if err != nil {
		return false, err
	}
	for _, k := range keys {
		for _, g := range []pathGrammar{unpart, hive} {
			if sp, ok := g.parse(k); ok && sp.kind == manifestLeaf && sp.dataset == id {
				return true, nil
			}
		}
	}
	return false, nil
}

func listDatasetsByScan(ctx context.Context, store ObjectStore, opts DatasetListOptions) ([]DatasetID, error) {
	paths, err := store.List(ctx, datasetsDir+"/")
	if err != nil {
		return nil, err
	}
	grammars := []pathGrammar{newPathGrammar(false, false), newPathGrammar(false, true)}
	seen := make(map[DatasetID]struct{})
	datasets := []DatasetID{}
	for _, p := range paths {
		for _, g := range grammars {
			sp, ok := g.parse(p)
			if !ok || sp.kind != manifestLeaf {
				continue
			}
			if _, dup := seen[sp.dataset]; dup {
				continue
			}
			removed, err := isPointerRemoved(ctx, store, join(datasetsDir, string(sp.dataset), latestFile))
			if err != nil {
				return nil, err
			}
			seen[sp.dataset] = struct{}{}
			if !removed {
				datasets = append(datasets, sp.dataset)
			}
		}
	}
	sort.Slice(datasets, func(i, j int) bool { return datasets[i] < datasets[j] })
	return cursorWindow(datasets, func(id DatasetID) bool { return id > opts.StartAfter }, opts.Limit), nil
}

func isPointerRemoved(ctx context.Context, store ObjectStore, pointer string) (bool, error) {
	rc, err := store.Get(ctx, pointer)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer closer(rc)()
	data, err := io.ReadAll(rc)
	if err != nil {
		return false, fmt.Errorf("lode: failed to read latest pointer: %w", err)
	}
	return strings.TrimSpace(string(data)) == history.RemovedPointer, nil
}

// ListPartitions returns the canonical partition paths present in the dataset's
// committed snapshots, sorted lexicographically. On Hive layouts, partition
// paths are derived directly from listed partition reference or manifest keys
// (0 manifest Gets when all snapshots are indexed); canonical-only snapshots
// whose partition index was not yet persisted are loaded individually.
func (d *dataset) ListPartitions(ctx context.Context, opts PartitionListOptions) ([]PartitionPath, error) {
	if !validPartitionPrefix(opts.Prefix) {
		return nil, ErrInvalidPath
	}
	if opts.Prefix != "" && !d.layout.supportsPartitions() {
		return nil, ErrNotPartitioned
	}
	if err := d.history.CheckLive(ctx); err != nil {
		return nil, err
	}
	prefix := d.layout.snapshotsPrefixForPartition(d.id, "")
	if opts.Prefix != "" {
		prefix = d.layout.partitionsPrefix(d.id, opts.Prefix)
	}
	paths, err := d.store.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	partitions, anyManifest, err := d.extractListedPartitions(ctx, paths, prefix, opts.Prefix)
	if err != nil {
		return nil, err
	}
	if !anyManifest {
		if opts.Prefix == "" {
			return nil, ErrNotFound
		}
		return partitions, nil
	}
	sort.Slice(partitions, func(i, j int) bool { return partitions[i].path < partitions[j].path })
	return cursorWindow(partitions, func(p PartitionPath) bool { return p.path > opts.StartAfter.path }, opts.Limit), nil
}

type rawPartitionScan struct {
	canonicalSet    map[SnapshotID]struct{}
	canonical       []listedManifest
	refByPart       map[string][]SnapshotID
	refSource       map[string]string
	legacyManifests []listedManifest
	dataPairs       []snapPartPair
}

type snapPartPair struct {
	id   SnapshotID
	part string
}

func (d *dataset) scanPartitionKeys(paths []string) rawPartitionScan {
	scan := rawPartitionScan{
		canonicalSet: make(map[SnapshotID]struct{}),
		refByPart:    make(map[string][]SnapshotID),
		refSource:    make(map[string]string),
	}
	refPairs := make(map[snapPartPair]struct{})
	var rawLegacy []listedManifest
	for _, p := range paths {
		sp, ok := d.layout.parse(p)
		if !ok {
			continue
		}
		switch sp.kind {
		case dataLeaf:
			if sp.snapshot != "" && sp.partition != "" {
				scan.dataPairs = append(scan.dataPairs, snapPartPair{id: sp.snapshot, part: sp.partition})
			}
		case referenceLeaf:
			if sp.snapshot != "" && sp.partition != "" {
				scan.refByPart[sp.partition] = append(scan.refByPart[sp.partition], sp.snapshot)
				if _, has := scan.refSource[sp.partition]; !has {
					scan.refSource[sp.partition] = p
				}
				refPairs[snapPartPair{id: sp.snapshot, part: sp.partition}] = struct{}{}
			}
		case manifestLeaf:
			if !d.layout.supportsPartitions() || sp.partition == "" {
				if sp.snapshot != "" {
					scan.canonicalSet[sp.snapshot] = struct{}{}
					scan.canonical = append(scan.canonical, listedManifest{id: sp.snapshot, path: p})
				} else {
					scan.canonical = append(scan.canonical, listedManifest{path: p})
				}
				continue
			}
			rawLegacy = append(rawLegacy, listedManifest{id: sp.snapshot, partition: sp.partition, path: p})
		}
	}
	for _, m := range rawLegacy {
		if _, covered := refPairs[snapPartPair{id: m.id, part: m.partition}]; !covered {
			scan.legacyManifests = append(scan.legacyManifests, m)
		}
	}
	return scan
}

func (d *dataset) extractListedPartitions(ctx context.Context, paths []string, listPrefix, filterPrefix string) ([]PartitionPath, bool, error) {
	scan := d.scanPartitionKeys(paths)
	anyManifest := len(scan.canonical) > 0
	if !d.layout.supportsPartitions() {
		return []PartitionPath{}, anyManifest, nil
	}

	seenPartitions := make(map[string]struct{})
	indexedSnapshots := make(map[SnapshotID]struct{})
	indexedParts := make(map[SnapshotID]map[string]struct{})
	partitions := []PartitionPath{}

	// 1. Evaluate referenceLeaf partitions (canonical manifest is sole authority).
	partKeys := make([]string, 0, len(scan.refByPart))
	for part := range scan.refByPart {
		partKeys = append(partKeys, part)
	}
	slices.Sort(partKeys)
	for _, part := range partKeys {
		ids := scan.refByPart[part]
		live, err := d.confirmReferencedPartition(ctx, ids, part, filterPrefix == "", scan.canonicalSet, indexedSnapshots, indexedParts)
		if err != nil {
			return nil, false, err
		}
		if !live {
			continue
		}
		anyManifest = true
		if strings.HasPrefix(part, filterPrefix) {
			partPath, err := listedPartitionPath(part, scan.refSource[part])
			if err != nil {
				return nil, false, err
			}
			seenPartitions[part] = struct{}{}
			partitions = append(partitions, partPath)
		}
	}

	// 2. Evaluate legacy partition manifest.json copies (only when present without a reference).
	if len(scan.legacyManifests) > 0 {
		expFilter, err := d.newExpiryFilter(ctx, paths, listPrefix)
		if err != nil {
			return nil, false, err
		}
		for _, m := range scan.legacyManifests {
			skip, err := expFilter.skipSnapshot(ctx, m.id)
			if err != nil {
				return nil, false, err
			}
			if skip {
				continue
			}
			anyManifest = true
			if m.id == "" {
				continue
			}
			indexedSnapshots[m.id] = struct{}{}
			addIndexedPartition(indexedParts, m.id, m.partition)
			if _, dup := seenPartitions[m.partition]; !dup && strings.HasPrefix(m.partition, filterPrefix) {
				partPath, err := listedPartitionPath(m.partition, m.path)
				if err != nil {
					return nil, false, err
				}
				seenPartitions[m.partition] = struct{}{}
				partitions = append(partitions, partPath)
			}
		}
	}

	if !anyManifest {
		return partitions, false, nil
	}

	partialSnapshots := make(map[SnapshotID]struct{})
	for _, dp := range scan.dataPairs {
		if _, indexed := indexedParts[dp.id][dp.part]; !indexed {
			partialSnapshots[dp.id] = struct{}{}
		}
	}
	partitions, err := d.collectUnindexedPartitions(ctx, scan.canonical, indexedSnapshots, partialSnapshots, seenPartitions, filterPrefix, partitions)
	return partitions, true, err
}

func (d *dataset) confirmReferencedPartition(
	ctx context.Context,
	ids []SnapshotID,
	part string,
	fullDatasetListed bool,
	canonicalSet map[SnapshotID]struct{},
	indexedSnapshots map[SnapshotID]struct{},
	indexedParts map[SnapshotID]map[string]struct{},
) (bool, error) {
	if fullDatasetListed {
		live := false
		for _, id := range ids {
			if _, ok := canonicalSet[id]; ok {
				live = true
				indexedSnapshots[id] = struct{}{}
				addIndexedPartition(indexedParts, id, part)
			}
		}
		return live, nil
	}
	sorted := slices.Clone(ids)
	slices.Sort(sorted)
	for i := len(sorted) - 1; i >= 0; i-- {
		ok, err := d.store.Exists(ctx, d.layout.manifestPath(d.id, sorted[i]))
		if err != nil {
			return false, err
		}
		if ok {
			return true, nil
		}
	}
	return false, nil
}

func addIndexedPartition(indexedParts map[SnapshotID]map[string]struct{}, id SnapshotID, part string) {
	if indexedParts[id] == nil {
		indexedParts[id] = make(map[string]struct{})
	}
	indexedParts[id][part] = struct{}{}
}

// collectUnindexedPartitions loads only canonical manifests whose partition
// index is absent or incomplete in the store listing.
func (d *dataset) collectUnindexedPartitions(
	ctx context.Context,
	canonical []listedManifest,
	indexed, partial map[SnapshotID]struct{},
	seen map[string]struct{},
	prefix string,
	partitions []PartitionPath,
) ([]PartitionPath, error) {
	for _, m := range canonical {
		_, isIndexed := indexed[m.id]
		_, isPartial := partial[m.id]
		if isIndexed && !isPartial {
			continue
		}
		manifest, err := d.loadListed(ctx, m)
		if errors.Is(err, ErrNotFound) {
			continue
		}
		if err != nil {
			return nil, err
		}
		for _, obj := range manifest.Objects {
			part := d.layout.extractPartitionPath(obj.Path)
			if part == "" || !strings.HasPrefix(part, prefix) {
				continue
			}
			if _, dup := seen[part]; dup {
				continue
			}
			partPath, err := listedPartitionPath(part, m.path)
			if err != nil {
				return nil, err
			}
			seen[part] = struct{}{}
			partitions = append(partitions, partPath)
		}
	}
	return partitions, nil
}

// Manifests yields the dataset's committed manifests, within partition when
// non-zero, in (Partition, ID) order after opts.StartAfter and up to
// opts.Limit. Each manifest in the window is loaded and validated once on
// demand. Yields ErrNotFound when the dataset holds no committed snapshots, and
// yields zero items without error when an existing dataset has no snapshots
// matching partition.
func (d *dataset) Manifests(ctx context.Context, partition PartitionPath, opts ManifestListOptions) iter.Seq2[LoadedManifest, error] {
	return func(yield func(LoadedManifest, error) bool) {
		if !validPartitionPath(partition.path) {
			yield(LoadedManifest{}, fmt.Errorf("lode: partition path %q: %w", partition.path, ErrInvalidPath))
			return
		}
		if partition.path != "" && !d.layout.supportsPartitions() {
			yield(LoadedManifest{}, fmt.Errorf("lode: Manifests partition %q: %w", partition.path, ErrNotPartitioned))
			return
		}
		if err := d.history.CheckLive(ctx); err != nil {
			yield(LoadedManifest{}, err)
			return
		}
		if partition.path != "" && opts.RequireComplete {
			if err := d.refreshIndexComplete(ctx); err != nil {
				yield(LoadedManifest{}, err)
				return
			}
			if !d.indexComplete {
				committed, err := d.history.HasCommitted(ctx)
				if err != nil {
					yield(LoadedManifest{}, err)
					return
				}
				if !committed {
					yield(LoadedManifest{}, ErrNotFound)
					return
				}
				yield(LoadedManifest{}, fmt.Errorf("lode: dataset %s: %w", d.id, ErrIndexIncomplete))
				return
			}
		}
		listing, err := d.listManifests(ctx, d.layout.snapshotsPrefixForPartition(d.id, partition.path), partition.path)
		if err != nil {
			yield(LoadedManifest{}, err)
			return
		}
		if !listing.any {
			d.yieldEmptyListing(ctx, partition.path, yield)
			return
		}
		d.yieldLoaded(ctx, partition.path, inRefOrder(listing.manifests), listing.tombstoned, opts, yield)
	}
}

func (d *dataset) yieldEmptyListing(ctx context.Context, partition string, yield func(LoadedManifest, error) bool) {
	if partition == "" {
		yield(LoadedManifest{}, ErrNotFound)
		return
	}
	committed, err := d.history.HasCommitted(ctx)
	if err != nil {
		yield(LoadedManifest{}, err)
		return
	}
	if !committed {
		yield(LoadedManifest{}, ErrNotFound)
	}
}

func (d *dataset) yieldLoaded(ctx context.Context, partition string, listed []listedManifest, tombstoned map[SnapshotID]struct{}, opts ManifestListOptions, yield func(LoadedManifest, error) bool) {
	// listed is in ref order, so the manifests after the cursor are a suffix.
	start := sort.Search(len(listed), func(i int) bool {
		return manifestRefLess(opts.StartAfter, ManifestRef{ID: listed[i].id, Partition: PartitionPath{path: listed[i].partition}})
	})
	window := listed[start:]
	checkExistenceOnZero := start == 0 && (opts.Limit <= 0 || len(window) == 0)
	if opts.Prefetch > 0 {
		d.yieldPrefetched(ctx, partition, window, tombstoned, opts, checkExistenceOnZero, yield)
		return
	}
	yielded := 0
	for _, m := range window {
		if opts.Limit > 0 && yielded == opts.Limit {
			return
		}
		r := d.loadWindowed(ctx, partition, m, tombstoned)
		if r.skip {
			continue
		}
		if !yield(r.loaded, r.err) || r.err != nil {
			return
		}
		yielded++
	}
	if yielded == 0 && checkExistenceOnZero {
		d.yieldEmptyListing(ctx, partition, yield)
	}
}

// windowLoad is the outcome of loading one listed manifest: a manifest, an
// error that stops the listing, or a skip for a snapshot that went away.
type windowLoad struct {
	loaded LoadedManifest
	err    error
	skip   bool
}

// loadWindowed loads one listed manifest, skipping a snapshot that an expiry
// or a removal took after the listing.
func (d *dataset) loadWindowed(ctx context.Context, partitionFilter string, m listedManifest, tombstoned map[SnapshotID]struct{}) windowLoad {
	if m.fromRef && !history.IsGeneratedID(m.id) {
		return windowLoad{err: fmt.Errorf("lode: reference %s names invalid snapshot ID %q: %w", m.sourcePath, m.id, ErrManifestInvalid)}
	}
	if _, isTombstoned := tombstoned[m.id]; !m.fromRef && m.partition != "" && isTombstoned {
		live, err := newDatasetKind(d.id, d.layout, d.store).NotExpired(ctx, m.id)
		if err != nil {
			return windowLoad{err: err}
		}
		if !live {
			return windowLoad{skip: true}
		}
	}
	loaded, err := d.loadRef(ctx, partitionFilter, m)
	if errors.Is(err, ErrNotFound) {
		return windowLoad{skip: true}
	}
	return windowLoad{loaded: loaded, err: err}
}

// yieldPrefetched yields the window in order while up to opts.Prefetch loads
// run ahead of the caller. A load starts only while the manifests yielded and
// in flight stay within opts.Limit, so no manifest beyond the limit is read.
// A caller that cancels its context receives the context's error at its next
// advance, in place of a manifest already loaded. Every load has finished when
// it returns.
func (d *dataset) yieldPrefetched(ctx context.Context, partition string, window []listedManifest, tombstoned map[SnapshotID]struct{}, opts ManifestListOptions, checkExistenceOnZero bool, yield func(LoadedManifest, error) bool) {
	caller := ctx
	ctx, cancel := context.WithCancel(ctx)
	p := &prefetch{d: d, ctx: ctx, partitionFilter: partition, tombstoned: tombstoned}
	defer p.loads.Wait()
	defer cancel()
	var pending []chan windowLoad
	next, yielded := 0, 0
	for {
		for next < len(window) && len(pending) < opts.Prefetch && (opts.Limit <= 0 || yielded+len(pending) < opts.Limit) {
			pending = append(pending, p.startLoad(window[next]))
			next++
		}
		if len(pending) == 0 {
			// Nothing remains to load, as when the cursor follows the last
			// manifest: a caller that cancelled still receives its error.
			if err := caller.Err(); err != nil {
				yield(LoadedManifest{}, err)
				return
			}
			if yielded == 0 && checkExistenceOnZero {
				d.yieldEmptyListing(caller, partition, yield)
			}
			return
		}
		r := <-pending[0]
		pending = pending[1:]
		if err := caller.Err(); err != nil {
			yield(LoadedManifest{}, err)
			return
		}
		if r.skip {
			continue
		}
		if !yield(r.loaded, r.err) || r.err != nil {
			return
		}
		yielded++
		// The caller has advanced: a cancellation it made since the last
		// manifest ends the listing here, also after the window's last one.
		if err := caller.Err(); err != nil {
			yield(LoadedManifest{}, err)
			return
		}
	}
}

// prefetch runs the loads of one prefetched listing, which waits for every
// load before it returns.
type prefetch struct {
	d               *dataset
	ctx             context.Context
	partitionFilter string
	tombstoned      map[SnapshotID]struct{}
	loads           sync.WaitGroup
}

func (p *prefetch) acquireSlot() (func(), bool) {
	if p.d.sem == nil {
		return func() {}, true
	}
	release := func() { <-p.d.sem }
	select {
	case p.d.sem <- struct{}{}:
		return release, true
	default:
	}
	select {
	case p.d.sem <- struct{}{}:
		return release, true
	case <-p.ctx.Done():
		return nil, false
	}
}

func (p *prefetch) acquireSlot() (func(), bool) {
	if p.d.sem == nil {
		return func() {}, true
	}
	release := func() { <-p.d.sem }
	select {
	case p.d.sem <- struct{}{}:
		return release, true
	default:
	}
	select {
	case p.d.sem <- struct{}{}:
		return release, true
	case <-p.ctx.Done():
		return nil, false
	}
}

// startLoad starts loading m. The outcome channel holds one value, so the
// load can send its outcome after the listing stops receiving, and the
// listing's wait for its loads never blocks on an unread send.
func (p *prefetch) startLoad(m listedManifest) chan windowLoad {
	done := make(chan windowLoad, 1)
	p.loads.Go(func() {
		release, ok := p.acquireSlot()
		if !ok {
			done <- windowLoad{err: p.ctx.Err()}
			return
		}
		defer release()
		done <- p.d.loadWindowed(p.ctx, p.partitionFilter, m, p.tombstoned)
	})
	return done
}

func (d *dataset) loadRef(ctx context.Context, partitionFilter string, m listedManifest) (LoadedManifest, error) {
	manifest, err := d.loadListed(ctx, m)
	if err != nil {
		return LoadedManifest{}, err
	}
	source := m.path
	if m.sourcePath != "" {
		source = m.sourcePath
	}
	partPath, err := listedPartitionPath(m.partition, source)
	if err != nil {
		return LoadedManifest{}, err
	}
	if m.fromRef && m.partition != "" && !d.ownsDataInPartition(m.id, manifest, m.partition) {
		if partitionFilter != "" {
			return LoadedManifest{}, &validate.ManifestError{
				Field:   "objects",
				Message: fmt.Sprintf("snapshot %s has no data object in referenced partition %q", m.id, m.partition),
			}
		}
		fallbackPart := ""
		if len(manifest.Objects) > 0 {
			fallbackPart = d.layout.extractPartitionPath(manifest.Objects[0].Path)
		}
		partPath, err = listedPartitionPath(fallbackPart, m.path)
		if err != nil {
			return LoadedManifest{}, err
		}
	}
	return LoadedManifest{Ref: ManifestRef{ID: m.id, Partition: partPath}, Manifest: manifest}, nil
}

func (d *dataset) ownsDataInPartition(id SnapshotID, m *Manifest, partition string) bool {
	return slices.ContainsFunc(m.Objects, func(obj ObjectRef) bool {
		return d.layout.isObjectOf(d.id, id, dataLeaf, obj.Path) && d.layout.extractPartitionPath(obj.Path) == partition
	})
}

func inRefOrder(listed []listedManifest) []listedManifest {
	ordered := slices.Clone(listed)
	sort.SliceStable(ordered, func(i, j int) bool {
		return manifestRefLess(
			ManifestRef{ID: ordered[i].id, Partition: PartitionPath{path: ordered[i].partition}},
			ManifestRef{ID: ordered[j].id, Partition: PartitionPath{path: ordered[j].partition}},
		)
	})
	return ordered
}

type listedManifest struct {
	id         SnapshotID
	partition  string
	path       string
	sourcePath string
	fromRef    bool
}

type manifestListing struct {
	manifests  []listedManifest
	tombstoned map[SnapshotID]struct{}
	any        bool
}

func (d *dataset) listManifests(ctx context.Context, prefix, partitionFilter string) (manifestListing, error) {
	paths, err := d.store.List(ctx, prefix)
	if err != nil {
		return manifestListing{}, err
	}
	var refs, rawLegacyPart, canonical []listedManifest
	refPairs := make(map[snapPartPair]struct{})
	anyParsed := false
	for _, p := range paths {
		sp, ok := d.layout.parse(p)
		if !ok {
			continue
		}
		if partitionFilter != "" && sp.partition != "" && !withinPartition(sp.partition, partitionFilter) {
			continue
		}
		switch sp.kind {
		case referenceLeaf:
			anyParsed = true
			if sp.snapshot != "" {
				refs = append(refs, listedManifest{
					id:         sp.snapshot,
					partition:  sp.partition,
					path:       d.layout.manifestPath(d.id, sp.snapshot),
					sourcePath: p,
					fromRef:    true,
				})
				refPairs[snapPartPair{id: sp.snapshot, part: sp.partition}] = struct{}{}
			}
		case manifestLeaf:
			if !d.layout.supportsPartitions() || sp.partition == "" {
				anyParsed = true
				if sp.snapshot != "" {
					canonical = append(canonical, listedManifest{id: sp.snapshot, partition: sp.partition, path: p})
				}
				continue
			}
			rawLegacyPart = append(rawLegacyPart, listedManifest{id: sp.snapshot, partition: sp.partition, path: p})
		}
	}

	var legacyPart []listedManifest
	for _, m := range rawLegacyPart {
		if _, covered := refPairs[snapPartPair{id: m.id, part: m.partition}]; !covered {
			legacyPart = append(legacyPart, m)
		}
	}

	var expFilter expiryFilter
	if len(legacyPart) > 0 {
		expFilter, err = d.newExpiryFilter(ctx, paths, prefix)
		if err != nil {
			return manifestListing{}, err
		}
	}

	listing := manifestListing{tombstoned: expFilter.tombstoned, any: anyParsed}
	indexed := slices.Clone(refs)
	for _, m := range legacyPart {
		skip, skipErr := expFilter.skipSnapshot(ctx, m.id)
		if skipErr != nil {
			return manifestListing{}, skipErr
		}
		if skip {
			continue
		}
		listing.any = true
		if m.id != "" {
			indexed = append(indexed, m)
		}
	}
	sortListed(indexed)

	seen := make(map[SnapshotID]struct{}, len(indexed)+len(canonical))
	for _, m := range slices.Concat(indexed, canonical) {
		if _, dup := seen[m.id]; !dup {
			seen[m.id] = struct{}{}
			listing.manifests = append(listing.manifests, m)
		}
	}
	sortListed(listing.manifests)
	return listing, nil
}

type expiryFilter struct {
	ds         *dataset
	tombstoned map[SnapshotID]struct{}
	cache      map[SnapshotID]*bool
}

func (d *dataset) newExpiryFilter(ctx context.Context, listedPaths []string, prefix string) (expiryFilter, error) {
	f := expiryFilter{ds: d}
	if !d.layout.supportsPartitions() {
		return f, nil
	}
	tombPrefix := d.layout.tombstonesPrefix(d.id)
	var keys []string
	if prefix == d.layout.datasetPrefix(d.id) {
		for _, p := range listedPaths {
			if isTombstoneName(p, tombPrefix) {
				keys = append(keys, p)
			}
		}
	} else {
		var err error
		keys, err = d.tombstones().list(ctx)
		if err != nil {
			return f, err
		}
	}
	if len(keys) == 0 {
		return f, nil
	}
	f.tombstoned = make(map[SnapshotID]struct{}, len(keys))
	for _, k := range keys {
		f.tombstoned[SnapshotID(strings.TrimPrefix(k, tombPrefix))] = struct{}{}
	}
	f.cache = make(map[SnapshotID]*bool, len(keys))
	return f, nil
}

func (f expiryFilter) skipSnapshot(ctx context.Context, id SnapshotID) (bool, error) {
	if id == "" {
		return false, nil
	}
	if _, ok := f.tombstoned[id]; !ok {
		return false, nil
	}
	if cached, ok := f.cache[id]; ok {
		return *cached, nil
	}
	live, err := newDatasetKind(f.ds.id, f.ds.layout, f.ds.store).NotExpired(ctx, id)
	if err != nil {
		return false, err
	}
	expired := !live
	f.cache[id] = &expired
	return expired, nil
}

func sortListed(ms []listedManifest) {
	sort.Slice(ms, func(i, j int) bool {
		if ms[i].partition != ms[j].partition {
			return ms[i].partition < ms[j].partition
		}
		return ms[i].path < ms[j].path
	})
}

func validPartitionPrefix(prefix string) bool {
	return !strings.HasPrefix(prefix, "/") && validPartitionPath(strings.TrimSuffix(prefix, "/"))
}

// ParsePartitionPath parses a canonical relative partition path. The empty
// string parses to the zero value.
func ParsePartitionPath(s string) (PartitionPath, error) {
	if !validPartitionPath(s) {
		return PartitionPath{}, fmt.Errorf("lode: partition path %q: %w", s, ErrInvalidPath)
	}
	return PartitionPath{path: s}, nil
}

// String returns the path as it appears in storage keys, or "" for the zero
// value.
func (p PartitionPath) String() string { return p.path }

// MarshalText encodes the path as its string.
func (p PartitionPath) MarshalText() ([]byte, error) { return []byte(p.path), nil }

// UnmarshalText parses text as ParsePartitionPath does.
func (p *PartitionPath) UnmarshalText(text []byte) error {
	parsed, err := ParsePartitionPath(string(text))
	if err != nil {
		return err
	}
	*p = parsed
	return nil
}

func listedPartitionPath(p, source string) (PartitionPath, error) {
	if !validPartitionPath(p) {
		return PartitionPath{}, fmt.Errorf("lode: manifest %s names partition %q, which is not a canonical path: %w", source, p, ErrManifestInvalid)
	}
	return PartitionPath{path: p}, nil
}

func validPartitionPath(path string) bool {
	if path == "" {
		return true
	}
	if strings.ContainsRune(path, '\\') {
		return false
	}
	for seg := range strings.SplitSeq(path, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

func manifestRefLess(a, b ManifestRef) bool {
	if a.Partition != b.Partition {
		return a.Partition.path < b.Partition.path
	}
	return a.ID < b.ID
}

func cursorWindow[T any](items []T, after func(T) bool, limit int) []T {
	start := 0
	for start < len(items) && !after(items[start]) {
		start++
	}
	items = items[start:]
	if limit > 0 && len(items) > limit {
		items = items[:limit]
	}
	return items
}

// OpenObject returns a reader for the raw stored bytes of a data object in this
// dataset without decompressing or verifying checksums. The caller closes the
// returned reader.
func (d *dataset) OpenObject(ctx context.Context, obj ObjectRef) (io.ReadCloser, error) {
	if err := d.checkObject(obj); err != nil {
		return nil, err
	}
	return d.store.Get(ctx, obj.Path)
}

// OpenDecompressed returns a streaming reader for the decompressed payload of
// obj using m's recorded compressor and checksum settings. When m records a
// checksum algorithm, reading to io.EOF verifies the stored digest and returns
// ErrChecksumMismatch on corruption. The caller closes the returned reader.
func (d *dataset) OpenDecompressed(ctx context.Context, m *Manifest, obj ObjectRef) (io.ReadCloser, error) {
	if err := validateManifest(m); err != nil {
		return nil, err
	}
	if m.DatasetID != d.id {
		return nil, &validate.ManifestError{
			Field:   "dataset_id",
			Message: fmt.Sprintf("got %q, want %q", m.DatasetID, d.id),
		}
	}
	if err := d.checkObject(obj); err != nil {
		return nil, err
	}
	if !d.layout.isObjectOf(d.id, m.SnapshotID, dataLeaf, obj.Path) {
		return nil, validate.Argument("object %q does not belong to snapshot %s of dataset %s", obj.Path, m.SnapshotID, d.id)
	}
	for _, recorded := range m.Objects {
		if recorded.Path == obj.Path {
			return d.openObjectStream(ctx, m, recorded)
		}
	}
	return nil, validate.Argument("object %q is absent from the inventory of snapshot %s", obj.Path, m.SnapshotID)
}

// ReaderAt returns an io.ReaderAt for random access to the raw stored bytes of
// a data object in this dataset. Returns ErrRangeReadNotSupported if the store
// does not implement RangeReader.
func (d *dataset) ReaderAt(ctx context.Context, obj ObjectRef) (io.ReaderAt, error) {
	if err := d.checkObject(obj); err != nil {
		return nil, err
	}
	ranges, ok := d.store.(RangeReader)
	if !ok {
		return nil, ErrRangeReadNotSupported
	}
	return ranges.ReaderAt(ctx, obj.Path)
}

func (d *dataset) checkObject(obj ObjectRef) error {
	if key, ok := storepath.Key(obj.Path); !ok || key != obj.Path {
		return validate.Argument("object %q is not a canonical data object key of dataset %s", obj.Path, d.id)
	}
	sp, ok := d.layout.parse(obj.Path)
	if !ok || sp.dataset != d.id || sp.kind != dataLeaf || sp.snapshot == "" || !validPartitionPath(sp.partition) {
		return validate.Argument("object %q is not a data object of dataset %s", obj.Path, d.id)
	}
	return nil
}

func (d *dataset) loadListed(ctx context.Context, m listedManifest) (*Manifest, error) {
	s, err := d.history.LoadAt(ctx, m.id, m.path)
	if err != nil {
		return nil, fmt.Errorf("failed to load manifest %s: %w", m.path, err)
	}
	return s.Manifest, nil
}

// -----------------------------------------------------------------------------
// Manifest Validation
// -----------------------------------------------------------------------------

func validateManifest(m *Manifest) error {
	if m == nil {
		return &validate.ManifestError{Field: "manifest", Message: "is nil"}
	}
	if err := validateManifestHeader(m); err != nil {
		return err
	}
	if m.CreatedAt.IsZero() {
		return &validate.ManifestError{Field: "created_at", Message: "is required"}
	}
	if !m.Metadata.Valid() {
		return &validate.ManifestError{Field: "metadata", Message: "must be a JSON object (use {} for no metadata)"}
	}
	if m.Objects == nil {
		return &validate.ManifestError{Field: "objects", Message: "must not be nil (use empty slice for no objects)"}
	}
	if m.RowCount < 0 {
		return &validate.ManifestError{Field: "row_count", Message: "must be non-negative"}
	}
	if m.Compressor == "" {
		return &validate.ManifestError{Field: "compressor", Message: "is required"}
	}
	if err := checkLegacyPaths(m); err != nil {
		return err
	}
	return validateObjects(m.Objects)
}

func validateManifestHeader(m *Manifest) error {
	checks := []validate.Check{
		{Invalid: m.SchemaName == "", Field: "schema_name", Message: "is required"},
		{Invalid: m.SchemaName != "" && m.SchemaName != manifestSchemaName, Field: "schema_name", Message: fmt.Sprintf("got %q, want %q", m.SchemaName, manifestSchemaName)},
		{Invalid: m.FormatVersion == "", Field: "format_version", Message: "is required"},
		{Invalid: m.DatasetID == "", Field: "dataset_id", Message: "is required"},
		{Invalid: m.SnapshotID == "", Field: "snapshot_id", Message: "is required"},
		{Invalid: m.ParentSnapshotID == m.SnapshotID, Field: "parent_snapshot_id", Message: "must differ from snapshot_id"},
		{Invalid: m.Partitioner == "", Field: "partitioner", Message: "is required"},
		{Invalid: m.Partitioner != "" && m.Partitioner != string(noopPartitioner) && m.Partitioner != string(hivePartitioner), Field: "partitioner", Message: fmt.Sprintf("unsupported partitioner %q", m.Partitioner)},
	}
	if err := validate.FirstInvalid(checks); err != nil {
		return err
	}
	return validateFormatAndProtocol(m)
}

func validateFormatAndProtocol(m *Manifest) error {
	switch m.FormatVersion {
	case legacyFormatVersion, v11FormatVersion, v12FormatVersion:
		if m.PublicationProtocol != "" {
			return &validate.ManifestError{
				Field:   "publication_protocol",
				Message: fmt.Sprintf("must be empty in format version %s, got %q", m.FormatVersion, m.PublicationProtocol),
			}
		}
		if m.PartitionIndex != "" {
			return &validate.ManifestError{
				Field:   "partition_index",
				Message: fmt.Sprintf("must be empty in format version %s, got %q", m.FormatVersion, m.PartitionIndex),
			}
		}
		return nil
	case v13FormatVersion:
		want := PublicationProtocolIndexFirst
		if m.Partitioner == string(noopPartitioner) {
			want = PublicationProtocolCanonical
		}
		if m.PublicationProtocol != want {
			return &validate.ManifestError{
				Field:   "publication_protocol",
				Message: fmt.Sprintf("got %q, want %q for partitioner %q in format version %s", m.PublicationProtocol, want, m.Partitioner, m.FormatVersion),
			}
		}
		if m.PartitionIndex != "" && (m.Partitioner == string(noopPartitioner) || m.PartitionIndex != PartitionIndexComplete) {
			return &validate.ManifestError{
				Field:   "partition_index",
				Message: fmt.Sprintf("invalid partition_index %q for partitioner %q", m.PartitionIndex, m.Partitioner),
			}
		}
		return nil
	default:
		return &validate.ManifestError{
			Field:   "format_version",
			Message: fmt.Sprintf("unsupported format version %q", m.FormatVersion),
		}
	}
}

func validateObjects(objects []ObjectRef) error {
	for i, obj := range objects {
		if obj.Path == "" {
			return &validate.ManifestError{Field: fmt.Sprintf("objects[%d].path", i), Message: "is required"}
		}
		if obj.SizeBytes < 0 {
			return &validate.ManifestError{Field: fmt.Sprintf("objects[%d].size_bytes", i), Message: "must be non-negative"}
		}
	}
	return nil
}
