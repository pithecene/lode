package lode

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/pithecene/lode/internal/errs"
	"github.com/pithecene/lode/internal/history"
	"github.com/pithecene/lode/internal/partref"
)

const (
	blobFile               = "blob"
	dataFile               = "data"
	maxCommitAge           = 15 * time.Minute
	defaultAbortCheckAfter = time.Minute
)

type pendingSnapshot struct {
	id         SnapshotID
	startedAt  time.Time
	metadata   Metadata
	objects    []ObjectRef
	partitions []string
	rowCount   int64
	timestamps timestampRange
	streamed   string
}

func (d *writer) newPending(metadata any) (pendingSnapshot, error) {
	m, err := NewMetadata(metadata)
	if err != nil {
		return pendingSnapshot{}, err
	}
	return pendingSnapshot{
		id:        SnapshotID(history.NewID()),
		startedAt: time.Now(),
		metadata:  m,
		objects:   []ObjectRef{},
	}, nil
}

func (p *pendingSnapshot) add(ref ObjectRef, partition string) {
	p.objects = append(p.objects, ref)
	p.partitions = append(p.partitions, partition)
}

func (d *writer) commit(ctx context.Context, p *pendingSnapshot) (*Snapshot, error) {
	slices.SortFunc(p.objects, func(a, b ObjectRef) int { return strings.Compare(a.Path, b.Path) })
	if d.layout.supportsPartitions() {
		if err := d.stagePartitionReferences(ctx, p); err != nil {
			return nil, err
		}
	}

	var manifest *Manifest
	canonical := d.layout.manifestPath(d.id, p.id)
	err := d.history.CommitLoop(ctx, &d.retry, func() error {
		if err := d.checkCommitLive(ctx, p); err != nil {
			return err
		}
		parent, expected, err := d.history.Resolve(ctx)
		if err != nil {
			return err
		}
		if err := d.checkSettings(ctx, parent); err != nil {
			return err
		}
		if parent != "" && d.pendingHead == parent {
			if err := d.completePendingParent(ctx, parent); err != nil {
				return err
			}
		}
		if parent != "" && d.layout.supportsPartitions() {
			if err := d.ensureIndexComplete(ctx); err != nil {
				return err
			}
		}
		manifest = d.manifest(p, parent)
		return d.history.Advance(ctx, expected, p.id, manifest, []string{canonical})
	})
	if err != nil {
		err = d.classifyConflict(ctx, err)
		if !errors.Is(err, history.ErrManifestUncertain) {
			d.discard(ctx, p.streamed)
		}
		return nil, err
	}
	if err := d.reconcileAbortedAfterPublish(ctx, p, canonical); err != nil {
		return nil, err
	}
	if d.layout.supportsPartitions() && !d.indexComplete && manifest.PartitionIndex == PartitionIndexComplete {
		if err := d.persistIndexComplete(ctx, p.id, manifest.CreatedAt, true); err != nil {
			return nil, err
		}
		d.indexComplete = true
	}
	d.verifiedHead = p.id
	return &Snapshot{ID: p.id, Manifest: manifest}, nil
}

func (d *writer) ensureIndexComplete(ctx context.Context) error {
	if err := d.refreshIndexComplete(ctx); err != nil { //nolint:errjoin // reason: completeness marker check must precede conditional restoration
		return err
	}
	if d.indexComplete || d.completeHead == nil {
		return nil
	}
	err := d.persistIndexComplete(ctx, d.completeHead.SnapshotID, d.completeHead.CreatedAt, false)
	if err == nil {
		d.indexComplete = true
	}
	return err
}

func (d *writer) completePendingParent(ctx context.Context, parent SnapshotID) error {
	if err := d.verifyPendingParent(ctx, parent); err != nil { //nolint:errjoin // reason: CompletePending must not publish an aborted or incomplete parent
		return err
	}
	err := d.history.CompletePending(ctx, parent)
	if err == nil {
		d.pendingHead = ""
		d.pendingManifest = nil
	}
	return err
}

func (d *writer) verifyPendingParent(ctx context.Context, parent SnapshotID) error {
	aborted, err := d.store.Exists(ctx, d.layout.abortedPath(d.id, parent))
	if err != nil {
		return fmt.Errorf("failed to check pending parent abort marker: %w", err)
	}
	if aborted {
		return fmt.Errorf("lode: pending parent %s was aborted by sweep: %w", parent, ErrHeadUncommitted)
	}
	return d.verifyPendingObjects(ctx, parent, d.pendingManifest)
}

func (d *writer) verifyPendingObjects(ctx context.Context, parent SnapshotID, m *Manifest) error {
	if m == nil || len(m.Objects) == 0 {
		return nil
	}
	committed, err := d.store.Exists(ctx, d.layout.manifestPath(d.id, parent))
	if err != nil {
		return fmt.Errorf("failed to check pending parent manifest: %w", err)
	}
	if committed {
		return nil
	}
	for _, obj := range m.Objects {
		ok, err := d.store.Exists(ctx, obj.Path)
		if err != nil {
			return fmt.Errorf("failed to check pending parent object %s: %w", obj.Path, err)
		}
		if !ok {
			return fmt.Errorf("lode: pending parent %s is missing data object %s: %w", parent, obj.Path, ErrHeadUncommitted)
		}
	}
	return nil
}

func (d *writer) abortThreshold() time.Duration {
	if d.abortCheckAfter != nil {
		return *d.abortCheckAfter
	}
	return defaultAbortCheckAfter
}

func (d *writer) checkCommitLive(ctx context.Context, p *pendingSnapshot) error {
	elapsed := time.Since(p.startedAt)
	if elapsed > maxCommitAge {
		return fmt.Errorf("lode: commit %s exceeded maximum commit lifetime %s", p.id, maxCommitAge)
	}
	if elapsed < d.abortThreshold() {
		return nil
	}
	aborted, err := d.store.Exists(ctx, d.layout.abortedPath(d.id, p.id))
	if err != nil {
		return fmt.Errorf("failed to check commit abort fence: %w", err)
	}
	if aborted {
		return fmt.Errorf("lode: commit %s was aborted by sweep", p.id)
	}
	return nil
}

func (d *writer) reconcileAbortedAfterPublish(ctx context.Context, p *pendingSnapshot, canonical string) error {
	if time.Since(p.startedAt) < d.abortThreshold() {
		return nil
	}
	aborted, err := d.store.Exists(ctx, d.layout.abortedPath(d.id, p.id))
	if err != nil {
		return fmt.Errorf("failed to verify commit abort fence after publication: %w", err)
	}
	if !aborted {
		return nil
	}
	d.history.Forget()
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), streamCleanupTimeout)
	defer cancel()
	errs.IgnoreError(d.store.Delete(cleanupCtx, canonical))
	return fmt.Errorf("lode: commit %s was aborted by sweep", p.id)
}

func (d *writer) persistIndexComplete(ctx context.Context, id SnapshotID, at time.Time, ownManifest bool) error {
	data, err := partref.EncodeIndexComplete(string(d.id), PublicationProtocolIndexFirst, string(id), at)
	if err != nil {
		return err
	}
	markerPath := d.layout.indexCompletePath(d.id)
	putErr := d.store.Put(ctx, markerPath, bytes.NewReader(data))
	if putErr != nil && !errors.Is(putErr, ErrPathExists) {
		return fmt.Errorf("failed to write index-complete marker: %w", putErr)
	}
	if fenceErr := d.history.CheckLive(ctx); errors.Is(fenceErr, ErrRemoved) {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), streamCleanupTimeout)
		defer cancel()
		errs.IgnoreError(d.store.Delete(cleanupCtx, markerPath))
		if ownManifest {
			errs.IgnoreError(d.store.Delete(cleanupCtx, d.layout.manifestPath(d.id, id)))
		}
		return fenceErr
	}
	return nil
}

func (d *writer) stagePartitionReferences(ctx context.Context, p *pendingSnapshot) error {
	seen := make(map[string]struct{}, len(p.partitions))
	for _, pk := range p.partitions {
		if pk == "" {
			continue
		}
		if _, dup := seen[pk]; dup {
			continue
		}
		seen[pk] = struct{}{}
		if err := d.putPartitionReference(ctx, p.id, pk); err != nil {
			return err
		}
	}
	return nil
}

func (d *writer) putPartitionReference(ctx context.Context, id SnapshotID, partition string) error {
	data, err := partref.EncodeReference(string(d.id), string(id), partition)
	if err != nil {
		return err
	}
	refPath := d.layout.referencePathInPartition(d.id, id, partition)
	putErr := d.store.Put(ctx, refPath, bytes.NewReader(data))
	if errors.Is(putErr, ErrPathExists) {
		existing, readErr := d.readRawBytes(ctx, refPath)
		if readErr == nil && bytes.Equal(existing, data) {
			return nil
		}
	}
	if putErr != nil {
		return fmt.Errorf("failed to write partition reference: %w", putErr)
	}
	return nil
}

func (d *dataset) readRawBytes(ctx context.Context, path string) ([]byte, error) {
	rc, err := d.store.Get(ctx, path)
	if err != nil {
		return nil, err
	}
	defer closer(rc)()
	return io.ReadAll(rc)
}

func (d *writer) classifyConflict(ctx context.Context, err error) error {
	if errors.Is(err, history.ErrManifestUncertain) || !errors.Is(err, ErrSnapshotConflict) {
		return err
	}
	if refreshErr := d.history.Refresh(ctx); refreshErr != nil {
		if errors.Is(refreshErr, ErrManifestInvalid) || errors.Is(refreshErr, ErrRemoved) {
			return refreshErr
		}
		return err
	}
	parent, _, resolveErr := d.history.Resolve(ctx)
	if resolveErr != nil || parent == "" {
		return err
	}
	if mismatch := d.checkSettings(ctx, parent); errors.Is(mismatch, ErrSettingsMismatch) || errors.Is(mismatch, ErrManifestInvalid) {
		return mismatch
	}
	return err
}

func (d *writer) manifest(p *pendingSnapshot, parent SnapshotID) *Manifest {
	m := &Manifest{
		SchemaName:       manifestSchemaName,
		FormatVersion:    manifestFormatVersion,
		DatasetID:        d.id,
		SnapshotID:       p.id,
		CreatedAt:        time.Now().UTC(),
		Metadata:         p.metadata,
		Objects:          p.objects,
		ParentSnapshotID: parent,
		RowCount:         p.rowCount,
		MinTimestamp:     p.timestamps.min,
		MaxTimestamp:     p.timestamps.max,
	}
	d.settings().record(m)
	if d.layout.supportsPartitions() && (parent == "" || d.indexComplete) {
		m.PartitionIndex = PartitionIndexComplete
	}
	return m
}

func (d *dataset) manifestPaths(snapshotID SnapshotID, partitionKeys []string) []string {
	canonical := d.layout.manifestPath(d.id, snapshotID)
	paths := []string{canonical}
	if !d.layout.supportsPartitions() {
		return paths
	}
	seen := map[string]struct{}{canonical: {}}
	for _, pk := range partitionKeys {
		if pk == "" {
			continue
		}
		p := d.layout.manifestPathInPartition(d.id, snapshotID, pk)
		if _, dup := seen[p]; !dup {
			seen[p] = struct{}{}
			paths = append(paths, p)
		}
	}
	return paths
}

const streamCleanupTimeout = 10 * time.Second

func (d *writer) discard(ctx context.Context, path string) {
	if path != "" {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), streamCleanupTimeout)
		defer cancel()
		errs.IgnoreError(d.store.Delete(cleanupCtx, path))
	}
}

// -----------------------------------------------------------------------------
// Buffered staging (Write)
// -----------------------------------------------------------------------------

func (d *writer) stageBlob(ctx context.Context, p *pendingSnapshot, blob []byte) error {
	ref, err := d.putObject(ctx, d.filePath(p.id, "", blobFile), blobContent(blob))
	if err != nil {
		return fmt.Errorf("failed to write blob: %w", err)
	}
	p.add(ref, "")
	p.rowCount = 1
	return nil
}

func stageRecords[T any](ctx context.Context, r *Records[T], p *pendingSnapshot, records []T) error {
	d := r.writer
	partitions, err := groupRecords(records, r.partitionKey, !d.layout.partitioning().isNoop())
	if err != nil {
		return fmt.Errorf("partitioning failed: %w", err)
	}
	for key, group := range partitions {
		var stats *ObjectStats
		content := &encodedRecords[T]{codec: r.codec, records: group, stats: &stats}
		ref, err := d.putObject(ctx, d.filePath(p.id, key, dataFile), content)
		if err != nil {
			return fmt.Errorf("failed to write data object: %w", err)
		}
		ref.Stats = stats
		p.add(ref, key)
	}
	p.rowCount = int64(len(records))
	if r.timestamped {
		for i := range records {
			p.timestamps.observe(records[i])
		}
	}
	return nil
}

func (d *writer) filePath(id SnapshotID, partition, role string) string {
	return d.layout.dataFilePath(d.id, id, partition, role+d.writes.compressor.Extension())
}

func (d *writer) putObject(ctx context.Context, path string, content objectContent) (ObjectRef, error) {
	ref, err := d.storeObject(ctx, path, content)
	if err != nil {
		return ObjectRef{}, fmt.Errorf("%s: %w", content.op(), err)
	}
	return ref, nil
}

func (d *writer) storeObject(ctx context.Context, path string, content objectContent) (ObjectRef, error) {
	var buf bytes.Buffer
	comp, err := d.writes.compressor.Compress(&buf)
	if err != nil {
		return ObjectRef{}, err
	}
	if err := content.writeTo(comp); err != nil {
		errs.DiscardClose(comp)
		return ObjectRef{}, err
	}
	if err := comp.Close(); err != nil {
		return ObjectRef{}, err
	}

	data := buf.Bytes()
	if err := d.store.Put(ctx, path, bytes.NewReader(data)); err != nil {
		return ObjectRef{}, err
	}
	return ObjectRef{Path: path, SizeBytes: int64(len(data)), Checksum: d.checksumBytes(data)}, nil
}

func (d *writer) checksumBytes(data []byte) string {
	if d.writes.checksum == nil {
		return ""
	}
	hasher := d.writes.checksum.NewHasher()
	errs.IgnoreResult(hasher.Write(data))
	return hasher.Sum()
}

type objectContent interface {
	writeTo(w io.Writer) error
	op() string
}

type blobContent []byte

func (b blobContent) writeTo(w io.Writer) error {
	_, err := w.Write(b)
	return err
}

func (blobContent) op() string { return "write blob" }

type encodedRecords[T any] struct {
	codec   Codec[T]
	records []T
	stats   **ObjectStats
}

func (e *encodedRecords[T]) writeTo(w io.Writer) error {
	if sc, ok := e.codec.(StatisticalCodec[T]); ok {
		s, err := sc.EncodeWithStats(w, e.records)
		if err != nil {
			return err
		}
		*e.stats = s
		return nil
	}
	return e.codec.Encode(w, e.records)
}

func (*encodedRecords[T]) op() string { return "write data object" }

func streamEncoderStats(encoder any) *ObjectStats {
	if s, ok := encoder.(StatisticalStreamEncoder); ok {
		return s.ObjectStats()
	}
	return nil
}

type timestampRange struct {
	min, max *time.Time
}

func (r *timestampRange) observe(record any) {
	ts, ok := record.(Timestamped)
	if !ok {
		return
	}
	t := ts.Timestamp()
	if r.min == nil || t.Before(*r.min) {
		r.min = &t
	}
	if r.max == nil || t.After(*r.max) {
		r.max = &t
	}
}
