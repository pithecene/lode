package lode

import (
	"github.com/pithecene/lode/internal/datasetlayout"
)

// Fixed internal path segment names (CONTRACT_LAYOUT.md). Custom bucket
// placement uses lode.Prefixed; WithFlatPaths omits datasetsDir and, on
// unpartitioned layouts, snapshotsDir.
const (
	latestFile        = datasetlayout.LatestFile
	datasetsDir       = datasetlayout.DatasetsDir
	snapshotsDir      = datasetlayout.SnapshotsDir
	partitionsDir     = datasetlayout.PartitionsDir
	segmentsDir       = datasetlayout.SegmentsDir
	manifestFile      = datasetlayout.ManifestFile
	referenceFile     = datasetlayout.ReferenceFile
	indexCompleteFile = datasetlayout.IndexCompleteFile
	dataDir           = datasetlayout.DataDir
	expiredDir        = datasetlayout.ExpiredDir
	stagedDir         = datasetlayout.StagedDir
	abortedDir        = datasetlayout.AbortedDir
)

// defaultLegacyPaths returns the 1.1.0 paths object corresponding to flat,
// used to check compatibility when reading format 1.1.0 manifests.
func defaultLegacyPaths(flat bool) legacyManifestPaths {
	p := legacyManifestPaths{
		Partitions: partitionsDir,
		Segments:   segmentsDir,
		Manifest:   manifestFile,
		Data:       dataDir,
		Expired:    expiredDir,
		Staged:     stagedDir,
		Flat:       flat,
	}
	if !flat {
		p.Datasets = datasetsDir
		p.Snapshots = snapshotsDir
	}
	return p
}

// -----------------------------------------------------------------------------
// Path grammar
// -----------------------------------------------------------------------------

type pathGrammar struct {
	g datasetlayout.Grammar
}

func newPathGrammar(flat, partitioned bool) pathGrammar {
	return pathGrammar{g: datasetlayout.NewGrammar(flat, partitioned)}
}

type pathKind = datasetlayout.PathKind

const (
	otherPath     = datasetlayout.OtherPath
	manifestLeaf  = datasetlayout.ManifestLeaf
	referenceLeaf = datasetlayout.ReferenceLeaf
	dataLeaf      = datasetlayout.DataLeaf
)

type snapshotPath struct {
	dataset   DatasetID
	partition string
	snapshot  SnapshotID
	kind      pathKind
}

func join(parts ...string) string {
	return datasetlayout.Join(parts...)
}

func (g pathGrammar) objectPath(dataset DatasetID, partition string, snapshot SnapshotID, dir, file string) string {
	return g.g.ObjectPath(string(dataset), partition, string(snapshot), dir, file)
}

func (g pathGrammar) parse(p string) (snapshotPath, bool) {
	sp, ok := g.g.Parse(p)
	if !ok {
		return snapshotPath{}, false
	}
	return snapshotPath{
		dataset:   DatasetID(sp.Dataset),
		partition: sp.Partition,
		snapshot:  SnapshotID(sp.Snapshot),
		kind:      sp.Kind,
	}, true
}

// -----------------------------------------------------------------------------
// The dataset layout
// -----------------------------------------------------------------------------

type pathLayout struct {
	grammar pathGrammar
	part    partitionScheme
}

func newPathLayout(flat bool, part partitionScheme) *pathLayout {
	return &pathLayout{grammar: newPathGrammar(flat, !part.isNoop()), part: part}
}

func (l *pathLayout) supportsPartitions() bool      { return l.grammar.g.Partitioned }
func (l *pathLayout) partitioning() partitionScheme { return l.part }
func (l *pathLayout) isFlat() bool                  { return l.grammar.g.Flat }

func (l *pathLayout) snapshotsPrefix(dataset DatasetID) string {
	return l.grammar.g.SnapshotsPrefix(string(dataset))
}

func (l *pathLayout) canonicalSnapshotsPrefix(dataset DatasetID) string {
	return l.grammar.g.CanonicalSnapshotsPrefix(string(dataset))
}

func (l *pathLayout) snapshotsPrefixForPartition(dataset DatasetID, partition string) string {
	return l.grammar.g.SnapshotsPrefixForPartition(string(dataset), partition, len(l.part.keys))
}

func (l *pathLayout) partitionsPrefix(dataset DatasetID, partitionPrefix string) string {
	return l.grammar.g.PartitionsPrefix(string(dataset), partitionPrefix)
}

func (l *pathLayout) manifestPath(dataset DatasetID, snapshot SnapshotID) string {
	return l.grammar.g.ManifestPath(string(dataset), string(snapshot))
}

func (l *pathLayout) manifestPathInPartition(dataset DatasetID, snapshot SnapshotID, partition string) string {
	return l.grammar.g.ManifestPathInPartition(string(dataset), string(snapshot), partition)
}

func (l *pathLayout) referencePathInPartition(dataset DatasetID, snapshot SnapshotID, partition string) string {
	return l.grammar.g.ReferencePathInPartition(string(dataset), string(snapshot), partition)
}

func (l *pathLayout) indexCompletePath(dataset DatasetID) string {
	return l.grammar.g.IndexCompletePath(string(dataset))
}

func (l *pathLayout) abortedPath(dataset DatasetID, snapshot SnapshotID) string {
	return l.grammar.g.AbortedPath(string(dataset), string(snapshot))
}

func (l *pathLayout) dataFilePath(dataset DatasetID, snapshot SnapshotID, partition, filename string) string {
	return l.grammar.g.DataFilePath(string(dataset), string(snapshot), partition, filename)
}

func (l *pathLayout) latestPointerPath(dataset DatasetID) string {
	return l.grammar.g.LatestPointerPath(string(dataset))
}

func (l *pathLayout) stagedManifestPath(dataset DatasetID, snapshot SnapshotID) string {
	return l.grammar.g.StagedManifestPath(string(dataset), string(snapshot))
}

func (l *pathLayout) stagedAttemptPath(dataset DatasetID, snapshot SnapshotID, attempt int) string {
	return l.grammar.g.StagedAttemptPath(string(dataset), string(snapshot), attempt)
}

func (l *pathLayout) datasetPrefix(dataset DatasetID) string {
	return l.grammar.g.DatasetPrefix(string(dataset))
}

func (l *pathLayout) ownsObject(dataset DatasetID, p string) bool {
	return l.grammar.g.OwnsObject(string(dataset), p)
}

func (l *pathLayout) tombstonePath(dataset DatasetID, snapshot SnapshotID) string {
	return l.grammar.g.TombstonePath(string(dataset), string(snapshot))
}

func (l *pathLayout) tombstonesPrefix(dataset DatasetID) string {
	return l.grammar.g.TombstonesPrefix(string(dataset))
}

func (l *pathLayout) parse(p string) (snapshotPath, bool) {
	return l.grammar.parse(p)
}

func (l *pathLayout) isObjectOf(dataset DatasetID, snapshot SnapshotID, kind pathKind, p string) bool {
	return l.grammar.g.IsObjectOf(string(dataset), string(snapshot), kind, p)
}

func withinPartition(p, partition string) bool {
	return datasetlayout.WithinPartition(p, partition)
}

func (l *pathLayout) manifest(p string) (snapshotPath, bool) {
	if sp, ok := l.grammar.parse(p); ok && sp.kind == manifestLeaf {
		return sp, true
	}
	return snapshotPath{}, false
}

func (l *pathLayout) extractPartitionPath(filePath string) string {
	if sp, ok := l.grammar.parse(filePath); ok {
		return sp.partition
	}
	return ""
}
