package lode

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pithecene/lode/internal/errs"
)

// scaleHiveStore layers real writes in overlay over a deterministic, sorted
// background keyspace of N committed Hive snapshots and N/4 tombstones, so
// selective retrieval, empty-partition queries, absent-snapshot misses, and
// explicit-ID expiry are measured against 15K, 100K, and 1M dataset scales
// with S3 1,000-key page accounting.
type scaleHiveStore struct {
	overlay  RangeStore
	bgSorted []string
	deleted  sync.Map

	gets         atomic.Int64
	exists       atomic.Int64
	lists        atomic.Int64
	listPages    atomic.Int64
	listKeys     atomic.Int64
	expiredLists atomic.Int64
}

func newScaleHiveStore(nSnapshots int) (*scaleHiveStore, SnapshotID) {
	// Each background snapshot contributes:
	// - 1 canonical manifest key (datasets/quarry/segments/<id>/manifest.json)
	// - 1 partition reference key (datasets/quarry/partitions/.../reference)
	// - 1 partition data key (datasets/quarry/partitions/.../data/data)
	// Plus nSnapshots/4 tombstones under datasets/quarry/expired/<id>.
	tombstones := nSnapshots / 4
	bg := make([]string, 0, 3*nSnapshots+tombstones)
	baseNano := int64(1770000000000000000)
	var lastID SnapshotID
	for i := range nSnapshots {
		id := fmt.Sprintf("%d-%016x", baseNano+int64(i)*1000000, uint64(i+1))
		lastID = SnapshotID(id)
		day := fmt.Sprintf("2026-%02d-%02d", (i%10)+1, (i%28)+1)
		run := fmt.Sprintf("r-bg-%07d", i)
		part := "datasets/quarry/partitions/source=web/category=events/day=" + day + "/run_id=" + run + "/segments/" + id
		bg = append(bg,
			"datasets/quarry/segments/"+id+"/manifest.json",
			part+"/reference",
			part+"/data/data",
		)
	}
	for t := range tombstones {
		tid := fmt.Sprintf("%d-%016x", baseNano-int64(t+1)*1000000, uint64(t+1))
		bg = append(bg, "datasets/quarry/expired/"+tid)
	}
	slices.Sort(bg)
	return &scaleHiveStore{
		overlay:  NewMemory(),
		bgSorted: bg,
	}, lastID
}

func (s *scaleHiveStore) resetMeters() {
	s.gets.Store(0)
	s.exists.Store(0)
	s.lists.Store(0)
	s.listPages.Store(0)
	s.listKeys.Store(0)
	s.expiredLists.Store(0)
}

func (s *scaleHiveStore) hasBG(key string) bool {
	if _, gone := s.deleted.Load(key); gone {
		return false
	}
	idx, ok := slices.BinarySearch(s.bgSorted, key)
	return ok && idx < len(s.bgSorted)
}

func (s *scaleHiveStore) Put(ctx context.Context, path string, r io.Reader) error {
	if s.hasBG(path) {
		return ErrPathExists
	}
	s.deleted.Delete(path)
	return s.overlay.Put(ctx, path, r)
}

func (s *scaleHiveStore) Get(ctx context.Context, path string) (io.ReadCloser, error) {
	s.gets.Add(1)
	rc, err := s.overlay.Get(ctx, path)
	if err == nil || !errors.Is(err, ErrNotFound) {
		return rc, err
	}
	if s.hasBG(path) {
		return io.NopCloser(strings.NewReader(`{}`)), nil
	}
	return nil, ErrNotFound
}

func (s *scaleHiveStore) Exists(ctx context.Context, path string) (bool, error) {
	s.exists.Add(1)
	ok, err := s.overlay.Exists(ctx, path)
	if err != nil || ok {
		return ok, err
	}
	return s.hasBG(path), nil
}

func (s *scaleHiveStore) Delete(ctx context.Context, path string) error {
	s.deleted.Store(path, struct{}{})
	return s.overlay.Delete(ctx, path)
}

func (s *scaleHiveStore) CompareAndSwap(ctx context.Context, path, expected, replacement string) error {
	return s.overlay.CompareAndSwap(ctx, path, expected, replacement)
}

func (s *scaleHiveStore) ReadRange(ctx context.Context, path string, offset, length int64) ([]byte, error) {
	return s.overlay.ReadRange(ctx, path, offset, length)
}

func (s *scaleHiveStore) ReaderAt(ctx context.Context, path string) (io.ReaderAt, error) {
	return s.overlay.ReaderAt(ctx, path)
}

func (s *scaleHiveStore) List(ctx context.Context, prefix string) ([]string, error) {
	s.lists.Add(1)
	if strings.Contains(prefix, "/expired/") {
		s.expiredLists.Add(1)
	}
	overKeys, err := s.overlay.List(ctx, prefix)
	if err != nil {
		return nil, err
	}
	start := sort.SearchStrings(s.bgSorted, prefix)
	var out []string
	out = append(out, overKeys...)
	for i := start; i < len(s.bgSorted) && strings.HasPrefix(s.bgSorted[i], prefix); i++ {
		k := s.bgSorted[i]
		if _, gone := s.deleted.Load(k); !gone {
			out = append(out, k)
		}
	}
	slices.Sort(out)
	out = slices.Compact(out)
	pages := int64(1)
	if len(out) > 1000 {
		pages = int64((len(out) + 999) / 1000)
	}
	s.listPages.Add(pages)
	s.listKeys.Add(int64(len(out)))
	return out, nil
}

func seedScaleDataset(t testing.TB, nSnapshots int) (*scaleHiveStore, *Records[D], []SnapshotID) {
	t.Helper()
	ctx := t.Context()
	store, lastBG := newScaleHiveStore(nSnapshots)

	// Seed the latest background snapshot with a valid 1.3.0 canonical manifest,
	// pointer, and index-complete marker so real commits append cleanly on top.
	bootstrap := NewMemory()
	layout := Hive("source", "category", "day", "run_id")
	bootDS, err := Open(Use(bootstrap)).Records(ctx, "quarry", jsonl, WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}
	bootSnap, err := bootDS.Write(ctx, R(D{"source": "web", "category": "events", "day": "2026-10-28", "run_id": "r-boot", "seq": 0}), nil)
	if err != nil {
		t.Fatal(err)
	}
	bootManifest := *bootSnap.Manifest
	bootManifest.SnapshotID = lastBG
	bootManifest.Objects = []ObjectRef{}
	bootManifest.RowCount = 0
	store.deleted.Store("datasets/quarry/segments/"+string(lastBG)+"/manifest.json", struct{}{})
	writeManifestAtTB(t, store.overlay, "datasets/quarry/segments/"+string(lastBG)+"/manifest.json", &bootManifest)
	rawMarker, err := readBytesTB(ctx, bootstrap, "datasets/quarry/index-complete.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.overlay.Put(ctx, "datasets/quarry/index-complete.json", strings.NewReader(string(rawMarker))); err != nil {
		t.Fatal(err)
	}
	if err := store.overlay.Put(ctx, "datasets/quarry/latest", strings.NewReader(string(lastBG))); err != nil {
		t.Fatal(err)
	}

	ds, err := Open(Use(store)).Records(ctx, "quarry", jsonl, WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}
	targetIDs := writeTargetRunCommits(ctx, t, ds, "r-head")
	return store, ds, targetIDs
}

func readBytesTB(ctx context.Context, store ObjectStore, key string) ([]byte, error) {
	rc, err := store.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	defer func() { errs.DiscardClose(rc) }()
	return io.ReadAll(rc)
}

func writeManifestAtTB(t testing.TB, store Store, key string, m *Manifest) {
	t.Helper()
	if tt, ok := t.(*testing.T); ok {
		writeManifestAt(tt, store, key, m)
		return
	}
	raw := marshalManifestForScale(m)
	if err := store.Put(t.Context(), key, strings.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
}

func marshalManifestForScale(m *Manifest) string {
	return fmt.Sprintf(`{"schema_name":"lode-manifest","format_version":"1.3.0","publication_protocol":"index-first-v1","partition_index":"complete","dataset_id":%q,"snapshot_id":%q,"created_at":"2026-11-28T00:00:00Z","metadata":{},"objects":[],"row_count":0,"codec":"jsonl","compressor":"noop","partitioner":"hive","partition_keys":["source","category","day","run_id"]}`,
		m.DatasetID, m.SnapshotID)
}

func decodeManifestRows(ctx context.Context, tb testing.TB, view *RecordView[D], m *Manifest) int {
	tb.Helper()
	rows := 0
	for _, obj := range m.Objects {
		rc, err := view.OpenDecompressed(ctx, m, obj)
		if err != nil {
			tb.Fatal(err)
		}
		decoded, dErr := jsonl.Decode(rc)
		errs.DiscardClose(rc)
		if dErr != nil {
			tb.Fatal(dErr)
		}
		rows += len(decoded)
	}
	return rows
}

func countPartitionEvents(ctx context.Context, tb testing.TB, view *RecordView[D], part PartitionPath) int {
	tb.Helper()
	total := 0
	for loaded, err := range view.Manifests(ctx, part, ManifestListOptions{Prefetch: 8, RequireComplete: true}) {
		if err != nil {
			tb.Fatal(err)
		}
		total += decodeManifestRows(ctx, tb, view, loaded.Manifest)
	}
	return total
}

func TestScaleQualification_SelectiveRetrievalIndependentOfDatasetSize(t *testing.T) {
	t.Parallel()
	layout := Hive("source", "category", "day", "run_id")

	for _, scale := range []int{15_000, 100_000, 1_000_000} {
		t.Run(fmt.Sprintf("snapshots=%d", scale), func(t *testing.T) {
			ctx := t.Context()
			store, ds, targetIDs := seedScaleDataset(t, scale)

			// Cold ReadRoot open + selective retrieval of 5-event run.
			store.resetMeters()
			view, err := OpenReadOnly(Use(store)).Records(ctx, "quarry", jsonl, WithLayout(layout))
			if err != nil {
				t.Fatalf("OpenReadOnly(scale=%d) = %v", scale, err)
			}
			targetPart, err := ParsePartitionPath("source=web/category=events/day=2026-11-28/run_id=r-target")
			if err != nil {
				t.Fatal(err)
			}
			if events := countPartitionEvents(ctx, t, view, targetPart); events != 5 {
				t.Fatalf("events = %d, want 5", events)
			}
			if store.lists.Load() != 1 || store.listPages.Load() != 1 || store.listKeys.Load() != 10 || store.expiredLists.Load() != 0 {
				t.Fatalf("scale=%d Lists=%d Pages=%d Keys=%d ExpiredLists=%d, want 1, 1, 10, 0",
					scale, store.lists.Load(), store.listPages.Load(), store.listKeys.Load(), store.expiredLists.Load())
			}
			if store.gets.Load() != 13 || store.exists.Load() != 1 {
				t.Fatalf("scale=%d cold open + 5-event read Gets=%d Exists=%d, want 13, 1",
					scale, store.gets.Load(), store.exists.Load())
			}

			// Empty partition on existing dataset: 1 List (0 keys), 0 manifest Gets.
			store.resetMeters()
			emptyPart, err := ParsePartitionPath("source=web/category=events/day=2026-11-28/run_id=r-empty")
			if err != nil {
				t.Fatal(err)
			}
			for _, mErr := range view.Manifests(ctx, emptyPart, ManifestListOptions{RequireComplete: true}) {
				if mErr != nil {
					t.Fatalf("empty partition err = %v, want nil", mErr)
				}
				t.Fatal("unexpected item in empty partition")
			}
			if store.lists.Load() != 1 || store.listKeys.Load() != 0 || store.gets.Load() != 2 || store.exists.Load() != 1 {
				t.Fatalf("scale=%d empty partition Lists=%d Keys=%d Gets=%d Exists=%d, want 1, 0, 2, 1",
					scale, store.lists.Load(), store.listKeys.Load(), store.gets.Load(), store.exists.Load())
			}

			// Absent snapshot lookup: 0 List calls, 0 Exists calls.
			store.resetMeters()
			absent := idAt(time.Now().Add(-48 * time.Hour))
			if _, sErr := view.Snapshot(ctx, absent); !errors.Is(sErr, ErrNotFound) {
				t.Fatalf("Snapshot(absent) = %v, want ErrNotFound", sErr)
			}
			if store.lists.Load() != 0 || store.exists.Load() != 0 {
				t.Fatalf("scale=%d Snapshot(absent) Lists=%d Exists=%d, want 0, 0",
					scale, store.lists.Load(), store.exists.Load())
			}

			// Explicit-ID Expire of the 5 target snapshots: 0 List calls and O(K) Exists calls.
			store.resetMeters()
			rep, err := ds.Expire(ctx, ExpireRequest{IDs: targetIDs})
			if err != nil || len(rep.Expired) != 5 {
				t.Fatalf("Expire(IDs) = %+v, %v", rep, err)
			}
			if store.lists.Load() != 0 || store.exists.Load() > 20 {
				t.Fatalf("scale=%d Expire(IDs) Lists=%d Exists=%d, want 0 Lists and <= 20 Exists",
					scale, store.lists.Load(), store.exists.Load())
			}
		})
	}
}

func TestScaleQualification_QuarryFiveKeySubtreeWithSidecars(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store, lastBG := newScaleHiveStore(100_000)
	layout := Hive("source", "category", "day", "run_id", "event_type")

	bootstrap := NewMemory()
	bootDS, err := Open(Use(bootstrap)).Records(ctx, "quarry", jsonl, WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}
	bootSnap, err := bootDS.Write(ctx, R(D{
		"source": "web", "category": "events", "day": "2026-10-28", "run_id": "r-boot", "event_type": "item", "seq": 0,
	}), nil)
	if err != nil {
		t.Fatal(err)
	}
	bootManifest := *bootSnap.Manifest
	bootManifest.SnapshotID = lastBG
	bootManifest.Objects = []ObjectRef{}
	bootManifest.RowCount = 0
	store.deleted.Store("datasets/quarry/segments/"+string(lastBG)+"/manifest.json", struct{}{})
	writeManifestAt(t, store.overlay, "datasets/quarry/segments/"+string(lastBG)+"/manifest.json", &bootManifest)
	rawMarker, err := readBytesTB(ctx, bootstrap, "datasets/quarry/index-complete.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := store.overlay.Put(ctx, "datasets/quarry/index-complete.json", strings.NewReader(string(rawMarker))); err != nil {
		t.Fatal(err)
	}
	if err := store.overlay.Put(ctx, "datasets/quarry/latest", strings.NewReader(string(lastBG))); err != nil {
		t.Fatal(err)
	}

	ds, err := Open(Use(store)).Records(ctx, "quarry", jsonl, WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}
	eventTypes := []string{"item", "item", "item", "artifact", "run_complete"}
	for seq, et := range eventTypes {
		if _, wErr := ds.Write(ctx, R(D{
			"source": "web", "category": "events", "day": "2026-11-28", "run_id": "r-target", "event_type": et, "seq": seq + 1,
		}), nil); wErr != nil {
			t.Fatal(wErr)
		}
	}
	// Seed Quarry-style run sidecars under the 4-key run prefix.
	runPrefix := "datasets/quarry/partitions/source=web/category=events/day=2026-11-28/run_id=r-target/files/"
	for _, sidecar := range []string{"page.html", "page.html.meta.json", "screenshot.png", "screenshot.png.meta.json"} {
		if pErr := store.overlay.Put(ctx, runPrefix+sidecar, strings.NewReader("sidecar")); pErr != nil {
			t.Fatal(pErr)
		}
	}

	store.resetMeters()
	view, err := OpenReadOnly(Use(store)).Records(ctx, "quarry", jsonl, WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}
	runPart, err := ParsePartitionPath("source=web/category=events/day=2026-11-28/run_id=r-target")
	if err != nil {
		t.Fatal(err)
	}
	if events := countPartitionEvents(ctx, t, view, runPart); events != 5 {
		t.Fatalf("5-key subtree events = %d, want 5", events)
	}
	if store.lists.Load() != 1 || store.listPages.Load() != 1 || store.expiredLists.Load() != 0 {
		t.Fatalf("5-key subtree Lists=%d Pages=%d ExpiredLists=%d, want 1, 1, 0",
			store.lists.Load(), store.listPages.Load(), store.expiredLists.Load())
	}
	if store.gets.Load() != 13 || store.exists.Load() != 1 {
		t.Fatalf("5-key subtree Gets=%d Exists=%d, want 13, 1", store.gets.Load(), store.exists.Load())
	}
}

func BenchmarkSelectiveRetrieval_Scale(b *testing.B) {
	layout := Hive("source", "category", "day", "run_id")
	targetPart, err := ParsePartitionPath("source=web/category=events/day=2026-11-28/run_id=r-target")
	if err != nil {
		b.Fatal(err)
	}
	for _, scale := range []int{15_000, 100_000, 1_000_000} {
		b.Run(fmt.Sprintf("snapshots=%d", scale), func(b *testing.B) {
			store, _, _ := seedScaleDataset(b, scale)
			view, err := OpenReadOnly(Use(store)).Records(b.Context(), "quarry", jsonl, WithLayout(layout))
			if err != nil {
				b.Fatal(err)
			}
			b.ResetTimer()
			b.ReportAllocs()
			for b.Loop() {
				store.resetMeters()
				if n := countPartitionEvents(b.Context(), b, view, targetPart); n != 5 {
					b.Fatalf("events = %d, want 5", n)
				}
				b.ReportMetric(float64(store.gets.Load()), "gets/op")
				b.ReportMetric(float64(store.listPages.Load()), "list_pages/op")
			}
		})
	}
}
