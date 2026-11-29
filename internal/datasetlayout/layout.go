// Package datasetlayout defines Lode's deterministic dataset path grammar and
// control-file path rules shared across core handles, inspection, and
// maintenance packages.
package datasetlayout

import (
	"path"
	"strings"

	"github.com/pithecene/lode/internal/history"
	"github.com/pithecene/lode/internal/storepath"
)

// Fixed internal path segment names (CONTRACT_LAYOUT.md).
const (
	LatestFile        = "latest"
	DatasetsDir       = "datasets"
	SnapshotsDir      = "snapshots"
	PartitionsDir     = "partitions"
	SegmentsDir       = "segments"
	ManifestFile      = "manifest.json"
	ReferenceFile     = "reference"
	IndexCompleteFile = "index-complete.json"
	DataDir           = "data"
	ExpiredDir        = "expired"
	StagedDir         = "staged"
	AbortedDir        = "aborted"
)

// PathKind identifies what the leaf of a parsed dataset path names.
type PathKind int

// PathKind values classify parsed dataset storage keys.
const (
	OtherPath PathKind = iota
	ManifestLeaf
	ReferenceLeaf
	DataLeaf
)

// SnapshotPath is a storage key parsed against a dataset Grammar.
type SnapshotPath struct {
	Dataset   string
	Partition string
	Snapshot  string
	Kind      PathKind
}

// Grammar describes a dataset layout's object paths as data.
type Grammar struct {
	Root        string
	SnapshotDir string
	Partitioned bool
	Flat        bool
}

// NewGrammar constructs the path grammar for flat and partitioned topology flags.
func NewGrammar(flat, partitioned bool) Grammar {
	g := Grammar{Partitioned: partitioned, Flat: flat}
	if !flat {
		g.Root = DatasetsDir
		g.SnapshotDir = SnapshotsDir
	}
	if partitioned {
		g.SnapshotDir = SegmentsDir
	}
	return g
}

// Join is path.Join over the non-empty parts.
func Join(parts ...string) string {
	size, n := 0, 0
	for _, part := range parts {
		if part != "" {
			size += len(part)
			n++
		}
	}
	if n == 0 {
		return ""
	}
	var b strings.Builder
	b.Grow(size + n - 1)
	for _, part := range parts {
		if part == "" {
			continue
		}
		if b.Len() > 0 {
			b.WriteByte('/')
		}
		b.WriteString(part)
	}
	return path.Clean(b.String())
}

func (g Grammar) partitionParts(partition string) (dir, part string) {
	if !g.Partitioned || partition == "" {
		return "", ""
	}
	return PartitionsDir, partition
}

// DatasetDir returns the dataset's root directory without a trailing slash.
func (g Grammar) DatasetDir(dataset string) string {
	return Join(g.Root, dataset)
}

// DatasetPrefix returns the dataset's root prefix with a trailing slash.
func (g Grammar) DatasetPrefix(dataset string) string {
	return g.DatasetDir(dataset) + "/"
}

// SnapshotDirFor returns the snapshot directory for dataset and optional partition.
func (g Grammar) SnapshotDirFor(dataset, partition string) string {
	partDir, part := g.partitionParts(partition)
	return Join(g.Root, dataset, partDir, part, g.SnapshotDir)
}

// ObjectPath returns the storage key for a manifest, reference, or data file.
func (g Grammar) ObjectPath(dataset, partition, snapshot, dir, file string) string {
	partDir, part := g.partitionParts(partition)
	return Join(g.Root, dataset, partDir, part, g.SnapshotDir, snapshot, dir, file)
}

// SnapshotsPrefix returns the broad prefix covering all snapshot objects.
func (g Grammar) SnapshotsPrefix(dataset string) string {
	if g.Partitioned {
		return g.DatasetDir(dataset) + "/"
	}
	return g.SnapshotDirFor(dataset, "") + "/"
}

// CanonicalSnapshotsPrefix returns the prefix covering canonical manifests only.
func (g Grammar) CanonicalSnapshotsPrefix(dataset string) string {
	return g.SnapshotDirFor(dataset, "") + "/"
}

// PartitionsPrefix returns the prefix under partitions/ for partitionPrefix.
func (g Grammar) PartitionsPrefix(dataset, partitionPrefix string) string {
	if !g.Partitioned {
		return g.SnapshotsPrefix(dataset)
	}
	return Join(g.Root, dataset, PartitionsDir) + "/" + partitionPrefix
}

// SnapshotsPrefixForPartition returns the listing prefix for a leaf or partial partition.
func (g Grammar) SnapshotsPrefixForPartition(dataset, partition string, keyCount int) string {
	if partition == "" || !g.Partitioned {
		return g.SnapshotsPrefix(dataset)
	}
	if keyCount == 0 || strings.Count(partition, "/")+1 < keyCount {
		return g.PartitionsPrefix(dataset, partition+"/")
	}
	return g.SnapshotDirFor(dataset, partition) + "/"
}

// ManifestPath returns the canonical manifest path for snapshot.
func (g Grammar) ManifestPath(dataset, snapshot string) string {
	return g.ObjectPath(dataset, "", snapshot, "", ManifestFile)
}

// ManifestPathInPartition returns the legacy partition manifest copy path.
func (g Grammar) ManifestPathInPartition(dataset, snapshot, partition string) string {
	return g.ObjectPath(dataset, partition, snapshot, "", ManifestFile)
}

// ReferencePathInPartition returns the format 1.3.0+ partition reference path.
func (g Grammar) ReferencePathInPartition(dataset, snapshot, partition string) string {
	return g.ObjectPath(dataset, partition, snapshot, "", ReferenceFile)
}

// DataFilePath returns the data file path for snapshot in partition.
func (g Grammar) DataFilePath(dataset, snapshot, partition, filename string) string {
	return g.ObjectPath(dataset, partition, snapshot, DataDir, filename)
}

// LatestPointerPath returns the head pointer path for dataset.
func (g Grammar) LatestPointerPath(dataset string) string {
	return Join(g.Root, dataset, LatestFile)
}

// IndexCompletePath returns the index-completeness marker path for dataset.
func (g Grammar) IndexCompletePath(dataset string) string {
	return Join(g.DatasetDir(dataset), IndexCompleteFile)
}

// AbortedPath returns the orphan-commit abort fence path for snapshot.
func (g Grammar) AbortedPath(dataset, snapshot string) string {
	return Join(g.DatasetDir(dataset), AbortedDir, snapshot+".json")
}

// AbortedPrefix returns the prefix under which commit-abort markers live.
func (g Grammar) AbortedPrefix(dataset string) string {
	return Join(g.DatasetDir(dataset), AbortedDir) + "/"
}

// StagedManifestPath returns the legacy single-file staged manifest path.
func (g Grammar) StagedManifestPath(dataset, snapshot string) string {
	return Join(g.DatasetDir(dataset), StagedDir, snapshot+".json")
}

// StagedAttemptPath returns the per-attempt staged manifest path.
func (g Grammar) StagedAttemptPath(dataset, snapshot string, attempt int) string {
	return Join(g.DatasetDir(dataset), StagedDir, snapshot, FormatAttemptLeaf(attempt))
}

// StagedPrefix returns the dataset's staged/ prefix.
func (g Grammar) StagedPrefix(dataset string) string {
	return Join(g.DatasetDir(dataset), StagedDir) + "/"
}

// TombstonePath returns the expiry tombstone path for snapshot.
func (g Grammar) TombstonePath(dataset, snapshot string) string {
	return Join(g.DatasetDir(dataset), ExpiredDir, snapshot)
}

// TombstonesPrefix returns the dataset's expired/ prefix.
func (g Grammar) TombstonesPrefix(dataset string) string {
	return Join(g.DatasetDir(dataset), ExpiredDir) + "/"
}

// FormatAttemptLeaf formats an attempt number as a 6-digit zero-padded JSON leaf.
func FormatAttemptLeaf(attempt int) string {
	if attempt < 0 {
		attempt = 0
	}
	var buf [11]byte // "000000.json"
	v := attempt
	for i := 5; i >= 0; i-- {
		buf[i] = byte('0' + v%10)
		v /= 10
	}
	copy(buf[6:], ".json")
	if v > 0 {
		return strings.Repeat("9", 6) + "_" + FormatAttemptLeaf(attempt%1000000)
	}
	return string(buf[:])
}

// Parse reads a storage key against g without allocating.
func (g Grammar) Parse(p string) (sp SnapshotPath, ok bool) {
	rem, hasMore := p, true
	next := func() (string, bool) {
		if !hasMore {
			return "", false
		}
		head, tail, found := strings.Cut(rem, "/")
		rem, hasMore = tail, found
		return head, true
	}
	expect := func(want string) bool {
		got, ok := next()
		return ok && got == want
	}

	if g.Root != "" && !expect(g.Root) {
		return sp, false
	}
	ds, ok := next()
	if !ok || ds == "" {
		return sp, false
	}
	sp.Dataset = ds

	if g.Partitioned && hasMore {
		var okPart bool
		if sp.Partition, rem, hasMore, okPart = g.parsePartitionSegment(rem); !okPart {
			return sp, false
		}
	}
	if g.SnapshotDir != "" && !expect(g.SnapshotDir) {
		return sp, false
	}
	id, ok := next()
	if !ok || id == "" {
		return sp, false
	}
	sp.Snapshot = id

	return g.parseLeaf(&sp, next, &hasMore)
}

func (g Grammar) parsePartitionSegment(rem string) (partition, rest string, hasMore, ok bool) {
	first, tail, found := strings.Cut(rem, "/")
	if first != PartitionsDir {
		return "", rem, true, true
	}
	if !found {
		return "", "", false, false
	}
	partRem, partMore := tail, true
	partLen := 0
	for partMore {
		seg, nextTail, nextFound := strings.Cut(partRem, "/")
		if seg == g.SnapshotDir {
			if partLen == 0 {
				return "", "", false, false
			}
			return tail[:partLen-1], partRem, true, true
		}
		partLen += len(seg) + 1
		partRem, partMore = nextTail, nextFound
	}
	return "", "", false, false
}

func (g Grammar) parseLeaf(sp *SnapshotPath, next func() (string, bool), hasMore *bool) (SnapshotPath, bool) {
	leaf, ok := next()
	if !ok {
		return *sp, false
	}
	if !*hasMore && leaf == ManifestFile {
		sp.Kind = ManifestLeaf
		return *sp, true
	}
	if !*hasMore && g.Partitioned && sp.Partition != "" && leaf == ReferenceFile {
		sp.Kind = ReferenceLeaf
		return *sp, true
	}
	if *hasMore && leaf == DataDir {
		file, ok := next()
		if ok && !*hasMore && file != "" {
			sp.Kind = DataLeaf
			return *sp, true
		}
	}
	return *sp, false
}

// OwnsObject reports whether p is a Lode-owned object or lock file of dataset.
func (g Grammar) OwnsObject(dataset, p string) bool {
	if sp, ok := g.Parse(p); ok && sp.Dataset == dataset {
		return true
	}
	pointer := g.LatestPointerPath(dataset)
	indexComp := g.IndexCompletePath(dataset)
	stagedPref := g.StagedPrefix(dataset)
	abortedPref := g.AbortedPrefix(dataset)
	tombPref := g.TombstonesPrefix(dataset)
	return p == pointer || p == pointer+".lock" ||
		p == indexComp || p == indexComp+".lock" ||
		SnapshotLeaf(p, stagedPref, ".json") ||
		StagedAttemptID(p, stagedPref) != "" ||
		SnapshotLeaf(p, abortedPref, ".json") ||
		SnapshotLeaf(p, abortedPref, ".json.lock") ||
		SnapshotLeaf(p, tombPref, "") ||
		SnapshotLeaf(p, tombPref, ".lock")
}

// StagedAttemptID extracts the generated snapshot ID from a staged/<id>/<attempt>.json key.
func StagedAttemptID(p, stagedPrefix string) string {
	rest, ok := strings.CutPrefix(p, stagedPrefix)
	if !ok {
		return ""
	}
	id, file, ok := strings.Cut(rest, "/")
	if !ok || strings.Contains(file, "/") || !strings.HasSuffix(file, ".json") || !history.IsGeneratedID(id) {
		return ""
	}
	return id
}

// LegacyStagedID extracts the generated snapshot ID from a legacy staged/<id>.json key.
func LegacyStagedID(p, stagedPrefix string) string {
	rest, ok := strings.CutPrefix(p, stagedPrefix)
	if !ok {
		return ""
	}
	id, ok := strings.CutSuffix(rest, ".json")
	if !ok || !history.IsGeneratedID(id) {
		return ""
	}
	return id
}

// SnapshotLeaf reports whether p equals prefix + <generated-id> + suffix.
func SnapshotLeaf(p, prefix, suffix string) bool {
	rest, ok := strings.CutPrefix(p, prefix)
	if !ok {
		return false
	}
	id, ok := strings.CutSuffix(rest, suffix)
	return ok && history.IsGeneratedID(id)
}

// IsObjectOf reports whether p is a canonical store key of kind belonging to snapshot of dataset.
func (g Grammar) IsObjectOf(dataset, snapshot string, kind PathKind, p string) bool {
	if key, ok := storepath.Key(p); !ok || key != p {
		return false
	}
	sp, ok := g.Parse(p)
	if !ok || sp.Kind != kind || sp.Dataset != dataset || sp.Snapshot != snapshot {
		return false
	}
	return ValidPartitionPath(sp.Partition)
}

// ValidPartitionPath reports whether p is empty or a slash-separated relative
// partition path without empty, ".", "..", or backslash segments.
func ValidPartitionPath(p string) bool {
	if p == "" {
		return true
	}
	if strings.ContainsRune(p, '\\') {
		return false
	}
	for seg := range strings.SplitSeq(p, "/") {
		if seg == "" || seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

// WithinPartition reports whether p equals partition or lies beneath partition/.
func WithinPartition(p, partition string) bool {
	return p == partition || strings.HasPrefix(p, partition+"/")
}
