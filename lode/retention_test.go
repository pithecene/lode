package lode

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pithecene/lode/internal/errs"

	"github.com/pithecene/lode/internal/history"
	"github.com/pithecene/lode/internal/testutil"
)

// -----------------------------------------------------------------------------
// Test stores
// -----------------------------------------------------------------------------

// hookStore wraps a Store with hooks. Embedding the interface hides any
// ConditionalWriter of the inner store, so it is also the non-CAS store.
type hookStore struct {
	Store
	onList   func(prefix string, keys []string)
	onGet    func(path string)
	onDelete func(path string) error
}

func (h *hookStore) Get(ctx context.Context, p string) (io.ReadCloser, error) {
	rc, err := h.Store.Get(ctx, p)
	if err == nil && h.onGet != nil {
		h.onGet(p)
	}
	return rc, err
}

func (h *hookStore) List(ctx context.Context, prefix string) ([]string, error) {
	keys, err := h.Store.List(ctx, prefix)
	if err == nil && h.onList != nil {
		h.onList(prefix, keys)
	}
	return keys, err
}

func (h *hookStore) Delete(ctx context.Context, p string) error {
	if h.onDelete != nil {
		if err := h.onDelete(p); err != nil {
			return err
		}
	}
	return h.Store.Delete(ctx, p)
}

// racingStore records a tombstone for the same snapshot just before the
// first tombstone CAS, as a concurrent expiry of the same ID would. With
// rival set, the raced tombstone is rival instead of this run's own.
type racingStore struct {
	*hookStore
	rival string
	raced bool
}

func (r *racingStore) CompareAndSwap(ctx context.Context, p, expected, replacement string) error {
	cw := r.Store.(ConditionalWriter)
	if !r.raced && strings.Contains(p, "/expired/") {
		r.raced = true
		if err := cw.CompareAndSwap(ctx, p, "", cmp.Or(r.rival, replacement)); err != nil {
			return err
		}
	}
	return cw.CompareAndSwap(ctx, p, expected, replacement)
}

// -----------------------------------------------------------------------------
// Fixtures
// -----------------------------------------------------------------------------

func newHiveRetention(t *testing.T, store Store) *Records[D] {
	t.Helper()
	ds, err := Open(Use(store)).Records(t.Context(), "events", JSONL[D](), hive("run_id", "event_type"))
	if err != nil {
		t.Fatal(err)
	}
	return ds
}

func newDefaultRetention(t *testing.T, store Store) *Records[D] {
	t.Helper()
	return recordsOn(t, store, "events")
}

// writeRun commits one snapshot whose records span the given event types of
// one run.
func writeRun(t *testing.T, ds *Records[D], run string, eventTypes ...string) *Snapshot {
	t.Helper()
	records := make([]D, 0, len(eventTypes))
	for _, et := range eventTypes {
		records = append(records, D{"run_id": run, "event_type": et})
	}
	snap, err := ds.Write(t.Context(), records, nil)
	if err != nil {
		t.Fatal(err)
	}
	testutil.AwaitClockPast(t, string(snap.ID))
	return snap
}

func writeRecord(t *testing.T, ds *Records[D], n int) *Snapshot {
	t.Helper()
	snap, err := ds.Write(t.Context(), R(D{"n": n}), nil)
	if err != nil {
		t.Fatal(err)
	}
	testutil.AwaitClockPast(t, string(snap.ID))
	return snap
}

// assertGone checks every manifest and data object of snap is absent.
func assertGone(t *testing.T, store Store, ds *Records[D], snap *Snapshot) {
	t.Helper()
	for _, k := range storeKeys(t, store) {
		if strings.Contains(k, "/"+string(snap.ID)+"/") {
			t.Errorf("object of expired snapshot remains: %s", k)
		}
	}
	_, err := ds.Snapshot(t.Context(), snap.ID)
	if !errors.Is(err, ErrSnapshotExpired) || !errors.Is(err, ErrNotFound) {
		t.Errorf("Snapshot(expired) = %v, want ErrSnapshotExpired matching ErrNotFound", err)
	}
	if _, err := ds.Read(t.Context(), snap.ID); !errors.Is(err, ErrSnapshotExpired) {
		t.Errorf("Read(expired) = %v, want ErrSnapshotExpired", err)
	}
}

func assertPresent(t *testing.T, ds *Records[D], snap *Snapshot) {
	t.Helper()
	if _, err := ds.Read(t.Context(), snap.ID); err != nil {
		t.Errorf("Read(%s) = %v, want readable", snap.ID, err)
	}
}

func newDefaultTombstones(t *testing.T, ds *Records[D]) tombstones {
	t.Helper()
	return ds.tombstones()
}

// setPointer points the events dataset's latest pointer at id.
func setPointer(t *testing.T, store Store, id string) {
	t.Helper()
	const p = "datasets/events/latest"
	if err := store.Delete(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), p, strings.NewReader(id)); err != nil {
		t.Fatal(err)
	}
}

// putTombstone writes tomb at expired/<at>, as an earlier run would have.
func putTombstone(t *testing.T, store Store, at SnapshotID, tomb tombstone) {
	t.Helper()
	data, err := json.Marshal(tomb)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), "datasets/events/expired/"+string(at), bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
}

// foreignTombstone records snapshot id as an earlier snapshot with that ID
// would have: objects, committed at an instant no test snapshot shares.
func foreignTombstone(id SnapshotID, objects []ObjectRef) tombstone {
	return newTombstone(id, &Manifest{CreatedAt: time.Unix(0, 1).UTC(), Objects: objects})
}

// vanishOnList deletes target right after any listing returns it, as a
// concurrent expiry would.
func vanishOnList(t *testing.T, hs *hookStore, target string) {
	t.Helper()
	hs.onList = func(_ string, keys []string) {
		if slices.Contains(keys, target) {
			errs.IgnoreError(hs.Store.Delete(t.Context(), target))
		}
	}
}

// rewriteManifest replaces the manifest at p, as only a test may.
func rewriteManifest(t *testing.T, store Store, p string, m *Manifest) {
	t.Helper()
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(t.Context(), p); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), p, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
}

// rewriteCopies replaces every manifest copy of snapshot id with m, as one
// commit would have written them.
func rewriteCopies(t *testing.T, store Store, id SnapshotID, m *Manifest) {
	t.Helper()
	for _, k := range storeKeys(t, store) {
		if strings.Contains(k, string(id)) && strings.HasSuffix(k, "manifest.json") {
			rewriteManifest(t, store, k, m)
		}
	}
}

// legacyize rewrites snaps as a writer before v0.11 stored them, under
// instant-only IDs and with no latest pointer, and updates snaps to match.
func legacyize(t *testing.T, store Store, snaps ...*Snapshot) {
	t.Helper()
	renamed := make(map[SnapshotID]SnapshotID, len(snaps))
	for _, s := range snaps {
		at, _ := history.Instant(s.ID)
		legacy := SnapshotID(strconv.FormatInt(at.UnixNano(), 10))
		renamed[s.ID] = legacy
		rename := func(p string) string { return strings.ReplaceAll(p, string(s.ID), string(legacy)) }
		m := *s.Manifest
		m.SnapshotID = legacy
		if parent, ok := renamed[m.ParentSnapshotID]; ok {
			m.ParentSnapshotID = parent
		}
		m.Objects = slices.Clone(m.Objects)
		for i := range m.Objects {
			m.Objects[i].Path = rename(m.Objects[i].Path)
		}
		for _, k := range storeKeys(t, store) {
			if !strings.Contains(k, string(s.ID)) {
				continue
			}
			if strings.HasSuffix(k, "manifest.json") {
				rewriteManifest(t, store, rename(k), &m)
			} else {
				moveObject(t, store, k, rename(k))
			}
			if err := store.Delete(t.Context(), k); err != nil {
				t.Fatal(err)
			}
		}
		s.ID, s.Manifest = legacy, &m
	}
	if err := store.Delete(t.Context(), "datasets/events/latest"); err != nil {
		t.Fatal(err)
	}
}

// -----------------------------------------------------------------------------
// Expire: requests and selection
// -----------------------------------------------------------------------------

func TestExpire_Validation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		hive bool
		req  ExpireRequest
		want error
	}{
		{"no selector", true, ExpireRequest{DryRun: true}, ErrInvalidArgument},
		{"empty IDs is unset", true, ExpireRequest{IDs: []SnapshotID{}}, ErrInvalidArgument},
		{"leading slash", true, ExpireRequest{Partition: "/run_id=a"}, ErrInvalidPath},
		{"dot-dot segment", true, ExpireRequest{Partition: "run_id=a/../x"}, ErrInvalidPath},
		{"empty segment", true, ExpireRequest{Partition: "run_id=a//x"}, ErrInvalidPath},
		{"backslash", true, ExpireRequest{Partition: `run_id=a\x`}, ErrInvalidPath},
		{"malformed before unsupported", false, ExpireRequest{Partition: "../x"}, ErrInvalidPath},
		{"partition without partitions", false, ExpireRequest{Partition: "run_id=a"}, ErrNotPartitioned},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs := testutil.NewFaultStore(NewMemory())
			ds := newDefaultRetention(t, fs)
			if tt.hive {
				ds = newHiveRetention(t, fs)
			}
			fs.Reset() // opening the handle read the head
			report, err := ds.Expire(t.Context(), tt.req)
			if !errors.Is(err, tt.want) {
				t.Fatalf("Expire = %v, want %v", err, tt.want)
			}
			if report == nil {
				t.Fatal("report is nil on error")
			}
			if calls := len(fs.ListCalls()) + len(fs.GetCalls()); calls != 0 {
				t.Errorf("store touched before validation: %d calls", calls)
			}
		})
	}
}

func TestExpire_Selection(t *testing.T) {
	t.Parallel()
	t.Run("by ID removes manifest and data", func(t *testing.T) {
		store := NewMemory()
		ds := newDefaultRetention(t, store)
		first := writeRecord(t, ds, 1)
		second := writeRecord(t, ds, 2)
		third := writeRecord(t, ds, 3)

		report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(report.Expired, []SnapshotID{first.ID}) {
			t.Errorf("Expired = %v, want [%s]", report.Expired, first.ID)
		}
		if report.Objects != len(first.Objects) || report.Bytes != totalBytes(first.Objects) {
			t.Errorf("Objects/Bytes = %d/%d, want %d/%d", report.Objects, report.Bytes, len(first.Objects), totalBytes(first.Objects))
		}
		if report.RetainedHead != "" || len(report.Mixed) != 0 || len(report.Skipped) != 0 {
			t.Errorf("unexpected report fields: %+v", report)
		}

		assertGone(t, store, ds, first)
		assertPresent(t, ds, second)
		assertPresent(t, ds, third)

		snaps, err := ds.Snapshots(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if len(snaps) != 2 {
			t.Errorf("Snapshots = %d, want 2", len(snaps))
		}
		latest, err := ds.Latest(t.Context())
		if err != nil || latest.ID != third.ID {
			t.Errorf("Latest = %v, %v; want %s", latest, err, third.ID)
		}

		ok, err := store.Exists(t.Context(), "datasets/events/expired/"+string(first.ID))
		if err != nil || !ok {
			t.Errorf("tombstone missing: %v %v", ok, err)
		}
	})

	t.Run("before uses the snapshot ID instant", func(t *testing.T) {
		store := NewMemory()
		ds := newDefaultRetention(t, store)
		old := writeRecord(t, ds, 1)
		cutoff := time.Now()
		newer := writeRecord(t, ds, 2)
		writeRecord(t, ds, 3) // head

		report, err := ds.Expire(t.Context(), ExpireRequest{Before: cutoff})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(report.Expired, []SnapshotID{old.ID}) {
			t.Errorf("Expired = %v, want [%s]", report.Expired, old.ID)
		}
		assertPresent(t, ds, newer)
	})

	t.Run("selectors intersect", func(t *testing.T) {
		ds := newDefaultRetention(t, NewMemory())
		a := writeRecord(t, ds, 1)
		cutoff := time.Now()
		b := writeRecord(t, ds, 2)
		writeRecord(t, ds, 3)

		report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{a.ID, b.ID}, Before: cutoff, DryRun: true})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(report.Expired, []SnapshotID{a.ID}) {
			t.Errorf("Expired = %v, want only [%s]", report.Expired, a.ID)
		}
	})

	t.Run("nothing selected is not an error", func(t *testing.T) {
		ds := newDefaultRetention(t, NewMemory())
		writeRecord(t, ds, 1)
		report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{"404"}})
		if err != nil {
			t.Fatal(err)
		}
		if len(report.Expired)+len(report.Mixed) != 0 || report.RetainedHead != "" {
			t.Errorf("report = %+v, want empty", report)
		}
	})

	t.Run("flat layout", func(t *testing.T) {
		store := NewMemory()
		ds, err := Open(Use(store), WithFlatPaths()).Records(t.Context(), "events", JSONL[D]())
		if err != nil {
			t.Fatal(err)
		}
		first := writeRecord(t, ds, 1)
		second := writeRecord(t, ds, 2)

		if _, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}}); err != nil {
			t.Fatal(err)
		}
		assertGone(t, store, ds, first)
		snaps, err := ds.Snapshots(t.Context())
		if err != nil || len(snaps) != 1 || snaps[0].ID != second.ID {
			t.Errorf("Snapshots = %v, %v; want only %s (the tombstone is not a snapshot)", snaps, err, second.ID)
		}
	})
}

func TestExpire_Partition(t *testing.T) {
	t.Parallel()
	t.Run("matches whole segments", func(t *testing.T) {
		store := NewMemory()
		ds := newHiveRetention(t, store)
		run1 := writeRun(t, ds, "run-1", "start", "end")
		run10 := writeRun(t, ds, "run-10", "start")
		writeRun(t, ds, "run-2", "start") // head

		report, err := ds.Expire(t.Context(), ExpireRequest{Partition: "run_id=run-1"})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(report.Expired, []SnapshotID{run1.ID}) {
			t.Errorf("Expired = %v, want [%s]", report.Expired, run1.ID)
		}
		if report.Objects != 2 || len(report.Mixed) != 0 {
			t.Errorf("Objects = %d, Mixed = %v; want 2 (one per event type) and none mixed", report.Objects, report.Mixed)
		}
		assertGone(t, store, ds, run1)
		assertPresent(t, ds, run10)
	})

	t.Run("a trailing slash is valid", func(t *testing.T) {
		ds := newHiveRetention(t, NewMemory())
		writeRun(t, ds, "a", "x")
		writeRun(t, ds, "b", "x")
		report, err := ds.Expire(t.Context(), ExpireRequest{Partition: "run_id=a/"})
		if err != nil {
			t.Fatal(err)
		}
		if len(report.Expired) != 1 {
			t.Errorf("Expired = %v, want one snapshot", report.Expired)
		}
	})

	t.Run("a foreign file does not make a snapshot mixed", func(t *testing.T) {
		mem := NewMemory()
		ds := newHiveRetention(t, mem)
		run := writeRun(t, ds, "a", "x")
		writeRun(t, ds, "b", "x") // head
		// A path outside the dataset is never deleted, so it cannot decide.
		m := *run.Manifest
		m.Objects = append(slices.Clone(m.Objects), ObjectRef{Path: "elsewhere/x", SizeBytes: 1})
		rewriteCopies(t, mem, run.ID, &m)

		report, err := ds.Expire(t.Context(), ExpireRequest{Partition: "run_id=a"})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(report.Expired, []SnapshotID{run.ID}) || len(report.Mixed) != 0 || !slices.Equal(report.Skipped, []string{"elsewhere/x"}) {
			t.Errorf("report = %+v, want the snapshot expired and the foreign path skipped", report)
		}
	})

	t.Run("a resumed expiry is checked against the partition", func(t *testing.T) {
		mem := NewMemory()
		hs := &hookStore{Store: mem}
		ds := newHiveRetention(t, hs)
		both, err := ds.Write(t.Context(), R(D{"run_id": "a", "event_type": "x"}, D{"run_id": "b", "event_type": "x"}), nil)
		if err != nil {
			t.Fatal(err)
		}
		writeRun(t, ds, "c", "x") // head
		putTombstone(t, mem, both.ID, newTombstone(both.ID, both.Manifest))
		// Another expiry removes every manifest right after this listing.
		hs.onList = func(string, []string) {
			hs.onList = nil
			for _, k := range storeKeys(t, mem) {
				if strings.Contains(k, string(both.ID)) && strings.HasSuffix(k, "manifest.json") {
					if err := mem.Delete(t.Context(), k); err != nil {
						t.Fatal(err)
					}
				}
			}
		}

		report, err := ds.Expire(t.Context(), ExpireRequest{Partition: "run_id=a"})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(report.Mixed, []SnapshotID{both.ID}) || len(report.Expired) != 0 {
			t.Errorf("report = %+v, want the snapshot reported mixed, not expired", report)
		}
		for _, obj := range both.Objects {
			if ok, _ := mem.Exists(t.Context(), obj.Path); !ok {
				t.Errorf("%s was deleted by a run scoped to run_id=a", obj.Path)
			}
		}
	})

	t.Run("mixed snapshot is kept", func(t *testing.T) {
		ds := newHiveRetention(t, NewMemory())
		mixed := writeRun(t, ds, "a", "x")
		// Records from two runs in one write make one snapshot spanning both.
		both, err := ds.Write(t.Context(), R(D{"run_id": "a", "event_type": "x"}, D{"run_id": "b", "event_type": "x"}), nil)
		if err != nil {
			t.Fatal(err)
		}
		writeRun(t, ds, "c", "x") // head

		report, err := ds.Expire(t.Context(), ExpireRequest{Partition: "run_id=a"})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(report.Mixed, []SnapshotID{both.ID}) {
			t.Errorf("Mixed = %v, want [%s]", report.Mixed, both.ID)
		}
		if !slices.Equal(report.Expired, []SnapshotID{mixed.ID}) {
			t.Errorf("Expired = %v, want [%s]", report.Expired, mixed.ID)
		}
		assertPresent(t, ds, both)

		// Named by ID without Partition, the mixed snapshot can be expired.
		report, err = ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{both.ID}})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(report.Expired, []SnapshotID{both.ID}) {
			t.Errorf("Expired by ID = %v, want [%s]", report.Expired, both.ID)
		}
	})
}

func TestExpire_DryRun(t *testing.T) {
	t.Parallel()
	// A manifest under an ID Lode never generates cannot be tombstoned, so
	// the real run fails on it; the dry run must report the same failure.
	t.Run("fails where the real run would on an ID it cannot tombstone", func(t *testing.T) {
		mem := NewMemory()
		ds := newDefaultRetention(t, mem)
		snap := writeRecord(t, ds, 1)
		writeRecord(t, ds, 2) // the head
		m := *snap.Manifest
		m.SnapshotID = "foo"
		rewriteManifest(t, mem, "datasets/events/snapshots/foo/manifest.json", &m)
		for _, dryRun := range []bool{true, false} {
			report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{"foo"}, DryRun: dryRun})
			if err == nil || len(report.Expired) != 0 {
				t.Errorf("DryRun=%v: Expire = %+v, %v; want an error and nothing expired", dryRun, report, err)
			}
		}
	})

	t.Run("changes nothing", func(t *testing.T) {
		store := NewMemory()
		ds := newHiveRetention(t, store)
		a := writeRun(t, ds, "a", "x", "y")
		head := writeRun(t, ds, "b", "x")
		before := storeKeys(t, store)

		report, err := ds.Expire(t.Context(), ExpireRequest{Before: time.Now().Add(time.Hour), DryRun: true})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(report.Expired, []SnapshotID{a.ID}) || report.RetainedHead != head.ID {
			t.Errorf("report = %+v, want Expired [%s] RetainedHead %s", report, a.ID, head.ID)
		}
		if report.Objects != 2 || report.Bytes != totalBytes(a.Objects) {
			t.Errorf("Objects/Bytes = %d/%d, want 2/%d", report.Objects, report.Bytes, totalBytes(a.Objects))
		}
		if after := storeKeys(t, store); !slices.Equal(before, after) {
			t.Errorf("dry run changed the store:\nbefore %v\nafter  %v", before, after)
		}
	})

	// Planning loads one manifest copy of each candidate, and the check of
	// every copy reuses it for a new tombstone, so a dry run reads every
	// copy of each candidate, canonical and partition, exactly once.
	t.Run("reads each manifest copy once", func(t *testing.T) {
		store := testutil.NewFaultStore(NewMemory())
		ds := newHiveRetention(t, store)
		var expired []SnapshotID
		for range 3 {
			expired = append(expired, writeRun(t, ds, "a", "x", "y").ID)
		}
		writeRun(t, ds, "b", "x") // the head
		for _, id := range expired {
			canon := "datasets/events/segments/" + string(id) + "/manifest.json"
			m := readManifest(t, store, canon)
			m.FormatVersion = "1.2.0"
			m.PublicationProtocol = ""
			m.PartitionIndex = ""
			rewriteManifest(t, store, canon, m)
			rewriteManifest(t, store, "datasets/events/partitions/run_id=a/event_type=x/segments/"+string(id)+"/manifest.json", m)
			rewriteManifest(t, store, "datasets/events/partitions/run_id=a/event_type=y/segments/"+string(id)+"/manifest.json", m)
		}
		want := map[string]int{}
		for _, k := range storeKeys(t, store) {
			for _, id := range expired {
				if strings.HasSuffix(k, "/"+string(id)+"/manifest.json") {
					want[k] = 1
				}
			}
		}
		if len(want) != 3*len(expired) {
			t.Fatalf("fixture has %d manifest copies, want a canonical and two partition copies of each: %v", len(want), want)
		}
		store.Reset()

		report, err := ds.Expire(t.Context(), ExpireRequest{Partition: "run_id=a", DryRun: true})
		if err != nil || !slices.Equal(report.Expired, expired) {
			t.Fatalf("Expire = %+v, %v; want %v expired", report, err, expired)
		}
		got := map[string]int{}
		for _, p := range store.GetCalls() {
			if _, ok := want[p]; ok {
				got[p]++
			}
		}
		if !maps.Equal(got, want) {
			t.Errorf("manifest copy reads = %v, want each once: %v", got, want)
		}
	})

	t.Run("fails where a real run would", func(t *testing.T) {
		mem := NewMemory()
		ds := newDefaultRetention(t, mem)
		first := writeRecord(t, ds, 1)
		writeRecord(t, ds, 2)
		putTombstone(t, mem, first.ID, newTombstone("123", first.Manifest))

		report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}, DryRun: true})
		if err == nil || len(report.Expired) != 0 {
			t.Errorf("dry run = %+v, %v; want the tombstone mismatch a real run hits", report, err)
		}
	})
}

// -----------------------------------------------------------------------------
// Expire: the head
// -----------------------------------------------------------------------------

func TestExpire_Head(t *testing.T) {
	t.Parallel()
	t.Run("retained and reported", func(t *testing.T) {
		store := NewMemory()
		ds := newDefaultRetention(t, store)
		first := writeRecord(t, ds, 1)
		head := writeRecord(t, ds, 2)

		report, err := ds.Expire(t.Context(), ExpireRequest{Before: time.Now().Add(time.Hour)})
		if err != nil {
			t.Fatal(err)
		}
		if report.RetainedHead != head.ID {
			t.Errorf("RetainedHead = %q, want %q", report.RetainedHead, head.ID)
		}
		if !slices.Equal(report.Expired, []SnapshotID{first.ID}) {
			t.Errorf("Expired = %v, want [%s]", report.Expired, first.ID)
		}
		assertPresent(t, ds, head)
		if ok, _ := store.Exists(t.Context(), "datasets/events/expired/"+string(head.ID)); ok {
			t.Error("a tombstone was written for the retained head")
		}
	})

	t.Run("superseded mid-run stays retained", func(t *testing.T) {
		mem := NewMemory()
		hs := &hookStore{Store: mem}
		ds := newDefaultRetention(t, hs)
		first := writeRecord(t, ds, 1)
		head := writeRecord(t, ds, 2)

		// After the first snapshot is gone, another writer commits: the head
		// the run saw at preflight is no longer the head when its turn comes.
		writer := newDefaultRetention(t, mem)
		hs.onDelete = func(p string) error {
			if strings.Contains(p, string(first.ID)+"/data/") {
				hs.onDelete = nil
				writeRecord(t, writer, 3)
			}
			return nil
		}
		report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID, head.ID}})
		if err != nil {
			t.Fatal(err)
		}
		if report.RetainedHead != head.ID || !slices.Equal(report.Expired, []SnapshotID{first.ID}) {
			t.Errorf("report = %+v, want %s retained and only %s expired", report, head.ID, first.ID)
		}
		assertPresent(t, ds, head)
	})

	t.Run("uncommitted expires nothing", func(t *testing.T) {
		store := NewMemory()
		ds := newDefaultRetention(t, store)
		first := writeRecord(t, ds, 1)
		writeRecord(t, ds, 2)
		setPointer(t, store, string(idAt(time.Now()))) // a commit in flight
		before := storeKeys(t, store)

		report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}})
		if !errors.Is(err, ErrHeadUncommitted) {
			t.Fatalf("Expire = %v, want ErrHeadUncommitted", err)
		}
		if len(report.Expired) != 0 {
			t.Errorf("Expired = %v, want none", report.Expired)
		}
		if after := storeKeys(t, store); !slices.Equal(before, after) {
			t.Error("store changed although the head was uncommitted")
		}
	})

	t.Run("uncommitted mid-run reports completed work", func(t *testing.T) {
		mem := NewMemory()
		hs := &hookStore{Store: mem}
		ds := newDefaultRetention(t, hs)
		first := writeRecord(t, ds, 1)
		second := writeRecord(t, ds, 2)
		writeRecord(t, ds, 3)

		// Once the first snapshot's data is deleted, a commit starts: the
		// pointer moves to a snapshot without a manifest yet.
		startCommitOnDataDelete(t, hs, mem, first.ID)
		report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID, second.ID}})
		if !errors.Is(err, ErrHeadUncommitted) {
			t.Fatalf("Expire = %v, want ErrHeadUncommitted", err)
		}
		if !slices.Equal(report.Expired, []SnapshotID{first.ID}) {
			t.Errorf("Expired = %v, want [%s] (work before the error)", report.Expired, first.ID)
		}
		assertPresent(t, ds, second)
	})

	t.Run("uncommitted before a retained head stops the run", func(t *testing.T) {
		mem := NewMemory()
		hs := &hookStore{Store: mem}
		ds := newDefaultRetention(t, hs)
		first := writeRecord(t, ds, 1)
		head := writeRecord(t, ds, 2)

		// After the first snapshot is expired, a commit starts before the run
		// reaches the head it already protects.
		startCommitOnDataDelete(t, hs, mem, first.ID)
		report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID, head.ID}})
		if !errors.Is(err, ErrHeadUncommitted) {
			t.Fatalf("Expire = %v, want ErrHeadUncommitted", err)
		}
		if report.RetainedHead != "" {
			t.Errorf("RetainedHead = %q, want none: the run stopped before deciding it", report.RetainedHead)
		}
		assertPresent(t, ds, head)
	})
}

// TestExpire_HeadResolution covers how Expire finds the head it protects:
// only the pointer names it, so a dataset with snapshots and no pointer is
// refused until a commit writes one.
func TestExpire_HeadResolution(t *testing.T) {
	t.Parallel()
	t.Run("a pointer-less dataset is refused", func(t *testing.T) {
		mem := NewMemory()
		ds := newDefaultRetention(t, mem)
		first := writeRecord(t, ds, 1)
		head := writeRecord(t, ds, 2)
		legacyize(t, mem, first, head)
		ds = newDefaultRetention(t, mem)

		_, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}})
		if !errors.Is(err, ErrHeadUncommitted) {
			t.Fatalf("Expire = %v, want ErrHeadUncommitted", err)
		}
		assertPresent(t, ds, first)
		assertPresent(t, ds, head)
	})

	t.Run("tombstones without a pointer or manifest are refused", func(t *testing.T) {
		mem := NewMemory()
		ds := newDefaultRetention(t, mem)
		// Only an interrupted expiry's tombstone and data remain.
		gone := idAt(time.Now().Add(-time.Hour))
		data := "datasets/events/snapshots/" + string(gone) + "/data/f"
		if err := mem.Put(t.Context(), data, strings.NewReader("x")); err != nil {
			t.Fatal(err)
		}
		putTombstone(t, mem, gone, foreignTombstone(gone, []ObjectRef{{Path: data, SizeBytes: 1}}))

		_, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{gone}})
		if !errors.Is(err, ErrHeadUncommitted) {
			t.Fatalf("Expire = %v, want ErrHeadUncommitted", err)
		}
		if ok, _ := mem.Exists(t.Context(), data); !ok {
			t.Error("data was deleted with no head to protect")
		}
	})

	t.Run("a pointer that is not a snapshot ID is refused", func(t *testing.T) {
		mem := NewMemory()
		ds := newDefaultRetention(t, mem)
		first := writeRecord(t, ds, 1)
		writeRecord(t, ds, 2)
		// Joined into a path, this would clean to an object that exists.
		setPointer(t, mem, "../../other/x")
		if err := mem.Put(t.Context(), "datasets/other/x/manifest.json", strings.NewReader("{}")); err != nil {
			t.Fatal(err)
		}
		ds = newDefaultRetention(t, mem)

		if _, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}}); err == nil {
			t.Fatal("Expire accepted a pointer that names no snapshot")
		}
		assertPresent(t, ds, first)
	})

	t.Run("a pointer outside the generated form is refused", func(t *testing.T) {
		mem := NewMemory()
		ds := newDefaultRetention(t, mem)
		first := writeRecord(t, ds, 1)
		writeRecord(t, ds, 2)
		// Path-safe, and a manifest sits at its path, but Lode never wrote it.
		setPointer(t, mem, "foo")
		if err := mem.Put(t.Context(), "datasets/events/snapshots/foo/manifest.json", strings.NewReader("{}")); err != nil {
			t.Fatal(err)
		}

		// A writer that opens now resolves the head, and the refusal may
		// come when it opens rather than at Expire.
		reopened, err := Open(Use(mem)).Records(t.Context(), "events", JSONL[D]())
		if err == nil {
			_, err = reopened.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}})
		}
		if err == nil {
			t.Fatal("a writer accepted a pointer Lode never wrote")
		}
		assertPresent(t, ds, first)
	})

	t.Run("an empty dataset needs no pointer", func(t *testing.T) {
		ds := newDefaultRetention(t, NewMemory())
		report, err := ds.Expire(t.Context(), ExpireRequest{Before: time.Now()})
		if err != nil || len(report.Expired) != 0 {
			t.Fatalf("Expire = %+v, %v; want nothing expired and no error", report, err)
		}
	})

	t.Run("a pointer missing beside new-form IDs is refused", func(t *testing.T) {
		mem := NewMemory()
		ds := newDefaultRetention(t, mem)
		first := writeRecord(t, ds, 1)
		writeRecord(t, ds, 2)
		// Only a hand edit, or a failed Put in SingleProcess's replacement,
		// leaves a dataset written with nonce IDs pointer-less.
		if err := mem.Delete(t.Context(), "datasets/events/latest"); err != nil {
			t.Fatal(err)
		}
		ds = newDefaultRetention(t, mem)

		_, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}})
		if !errors.Is(err, ErrHeadUncommitted) {
			t.Fatalf("Expire = %v, want ErrHeadUncommitted", err)
		}
		assertPresent(t, ds, first)
	})

	t.Run("legacy partition-only head is committed", func(t *testing.T) {
		store := NewMemory()
		ds := newHiveRetention(t, store)
		first := writeRun(t, ds, "a", "x")
		head := writeRun(t, ds, "b", "x")
		// Data written before canonical manifests existed has only partition
		// copies, and the pointer may name such a snapshot after self-heal.
		headCanon := "datasets/events/segments/" + string(head.ID) + "/manifest.json"
		m := readManifest(t, store, headCanon)
		m.FormatVersion = "1.2.0"
		m.PublicationProtocol = ""
		m.PartitionIndex = ""
		rewriteManifest(t, store, "datasets/events/partitions/run_id=b/event_type=x/segments/"+string(head.ID)+"/manifest.json", m)
		firstCanon := "datasets/events/segments/" + string(first.ID) + "/manifest.json"
		mFirst := readManifest(t, store, firstCanon)
		mFirst.PartitionIndex = ""
		rewriteManifest(t, store, firstCanon, mFirst)
		for _, del := range []string{
			headCanon,
			"datasets/events/partitions/run_id=b/event_type=x/segments/" + string(head.ID) + "/reference",
			"datasets/events/index-complete.json",
		} {
			if err := store.Delete(t.Context(), del); err != nil {
				t.Fatal(err)
			}
		}
		ds = newHiveRetention(t, store)

		report, err := ds.Expire(t.Context(), ExpireRequest{Before: time.Now().Add(time.Hour)})
		if err != nil {
			t.Fatalf("Expire = %v, want the legacy head treated as committed", err)
		}
		if report.RetainedHead != head.ID || !slices.Equal(report.Expired, []SnapshotID{first.ID}) {
			t.Errorf("report = %+v, want %s retained and %s expired", report, head.ID, first.ID)
		}
	})
}

// -----------------------------------------------------------------------------
// Expire: tombstones
// -----------------------------------------------------------------------------

func TestExpire_Tombstone(t *testing.T) {
	t.Parallel()
	t.Run("records the inventory", func(t *testing.T) {
		store := NewMemory()
		ds := newDefaultRetention(t, store)
		first := writeRecord(t, ds, 1)
		writeRecord(t, ds, 2)
		m := *first.Manifest
		m.Objects = append(m.Objects, ObjectRef{Path: "elsewhere/x", SizeBytes: 7})
		rewriteManifest(t, store, "datasets/events/snapshots/"+string(first.ID)+"/manifest.json", &m)

		if _, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}}); err != nil {
			t.Fatal(err)
		}
		ts, err := newDefaultTombstones(t, ds).lookup(t.Context(), first.ID)
		if err != nil {
			t.Fatalf("lookup = %v, want the tombstone", err)
		}
		if !slices.Equal(ts.Objects, m.Objects) {
			t.Errorf("inventory = %v, want the manifest's Objects[] %v", ts.Objects, m.Objects)
		}
	})

	t.Run("existing for the same snapshot resumes", func(t *testing.T) {
		mem := NewMemory()
		ds := newDefaultRetention(t, mem)
		first := writeRecord(t, ds, 1)
		writeRecord(t, ds, 2)
		putTombstone(t, mem, first.ID, newTombstone(first.ID, first.Manifest))

		if _, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}}); err != nil {
			t.Fatal(err)
		}
		assertGone(t, mem, ds, first)
	})
	t.Run("existing for another snapshot fails", func(t *testing.T) {
		mem := NewMemory()
		ds := newDefaultRetention(t, mem)
		first := writeRecord(t, ds, 1)
		writeRecord(t, ds, 2)
		putTombstone(t, mem, first.ID, newTombstone("123", first.Manifest))

		report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}})
		if err == nil {
			t.Fatal("Expire succeeded over a tombstone recording another snapshot")
		}
		if len(report.Expired) != 0 {
			t.Errorf("Expired = %v, want none", report.Expired)
		}
		assertPresent(t, ds, first)
	})

	// A CAS from "" replaces a zero-length tombstone, so a run records it
	// while the manifest remains; a dry run and a real run agree.
	t.Run("zero length is replaced", func(t *testing.T) {
		for _, dryRun := range []bool{true, false} {
			t.Run(fmt.Sprintf("dry=%v", dryRun), func(t *testing.T) {
				mem := NewMemory()
				ds := newDefaultRetention(t, mem)
				first := writeRecord(t, ds, 1)
				writeRecord(t, ds, 2)
				if err := mem.Put(t.Context(), "datasets/events/expired/"+string(first.ID), strings.NewReader("")); err != nil {
					t.Fatal(err)
				}
				if _, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}, DryRun: dryRun}); err != nil {
					t.Errorf("Expire = %v, want success", err)
				}
			})
		}
	})

	t.Run("concurrent one is accepted", func(t *testing.T) {
		mem := NewMemory()
		rs := &racingStore{hookStore: &hookStore{Store: mem}}
		ds := newDefaultRetention(t, rs)
		first := writeRecord(t, ds, 1)
		writeRecord(t, ds, 2)

		report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}})
		if err != nil || !rs.raced {
			t.Fatalf("Expire = %v (raced %v), want the concurrent tombstone accepted", err, rs.raced)
		}
		if !slices.Equal(report.Expired, []SnapshotID{first.ID}) {
			t.Errorf("Expired = %v, want [%s]", report.Expired, first.ID)
		}
		assertGone(t, mem, ds, first)
	})

	t.Run("concurrent one of another inventory is refused", func(t *testing.T) {
		mem := NewMemory()
		rs := &racingStore{hookStore: &hookStore{Store: mem}}
		ds := newDefaultRetention(t, rs)
		first := writeRecord(t, ds, 1)
		writeRecord(t, ds, 2)
		rival, err := json.Marshal(foreignTombstone(first.ID, []ObjectRef{{Path: "datasets/events/snapshots/" + string(first.ID) + "/data/old", SizeBytes: 1}}))
		if err != nil {
			t.Fatal(err)
		}
		rs.rival = string(rival)

		if _, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}}); err == nil || !rs.raced {
			t.Fatalf("Expire = %v (raced %v), want the rival tombstone refused", err, rs.raced)
		}
		assertPresent(t, ds, first)
	})

	t.Run("ID not in the generated form never reaches a path", func(t *testing.T) {
		mem := NewMemory()
		ds := newDefaultRetention(t, mem)
		writeRecord(t, ds, 1)
		victim := "victim"
		if err := mem.Put(t.Context(), victim, strings.NewReader(`{"snapshot_id":"../../../victim","objects":[]}`)); err != nil {
			t.Fatal(err)
		}
		report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{"../../../victim"}})
		if err != nil || len(report.Expired) != 0 {
			t.Errorf("Expire = %+v, %v; want nothing selected", report, err)
		}
		if ok, _ := mem.Exists(t.Context(), victim); !ok {
			t.Error("an object outside the dataset was deleted")
		}
	})
}

// TestExpire_InvalidManifest covers manifests that decode but break the
// manifest invariants: nothing is recorded or deleted from them.
func TestExpire_InvalidManifest(t *testing.T) {
	t.Parallel()
	for name, corrupt := range map[string]func(*Manifest){
		"zero created at":  func(m *Manifest) { m.CreatedAt = time.Time{} },
		"negative size":    func(m *Manifest) { m.Objects[0].SizeBytes = -1 },
		"another snapshot": func(m *Manifest) { m.SnapshotID = "1" },
		"another dataset":  func(m *Manifest) { m.DatasetID = "other" },
	} {
		t.Run(name, func(t *testing.T) {
			mem := NewMemory()
			ds := newDefaultRetention(t, mem)
			first := writeRecord(t, ds, 1)
			writeRecord(t, ds, 2)
			m := *first.Manifest
			m.Objects = slices.Clone(m.Objects)
			corrupt(&m)
			rewriteManifest(t, mem, "datasets/events/snapshots/"+string(first.ID)+"/manifest.json", &m)

			if _, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}}); err == nil {
				t.Fatal("Expire expired a snapshot from an invalid manifest")
			}
			if ok, _ := mem.Exists(t.Context(), "datasets/events/expired/"+string(first.ID)); ok {
				t.Error("a tombstone was recorded from an invalid manifest")
			}
		})
	}
}

// TestExpire_CorruptTombstone covers tombstones no manifest can stand in
// for: each fails the run rather than steering a delete.
func TestExpire_CorruptTombstone(t *testing.T) {
	t.Parallel()
	t.Run("zero length with no manifest left", func(t *testing.T) {
		for _, dryRun := range []bool{true, false} {
			mem := NewMemory()
			ds := newDefaultRetention(t, &hookStore{Store: mem})
			writeRecord(t, ds, 1)
			// Nothing is left to record a tombstone from, so the placeholder
			// cannot be replaced and is not an absent tombstone.
			gone := idAt(time.Now().Add(-time.Hour))
			if err := mem.Put(t.Context(), "datasets/events/expired/"+string(gone), strings.NewReader("")); err != nil {
				t.Fatal(err)
			}
			if _, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{gone}, DryRun: dryRun}); !errors.Is(err, errEmptyTombstone) {
				t.Errorf("Expire(dry=%v) = %v, want errEmptyTombstone", dryRun, err)
			}
		}
	})

	t.Run("a corrupt one does not expire a legacy snapshot", func(t *testing.T) {
		mem := NewMemory()
		ds := newHiveRetention(t, mem)
		legacy := writeRun(t, ds, "a", "x")
		writeRun(t, ds, "b", "x")
		// Written before canonical manifests: only partition copies exist.
		for _, k := range storeKeys(t, mem) {
			if strings.Contains(k, string(legacy.ID)) && strings.HasSuffix(k, "manifest.json") && !strings.Contains(k, "partitions/") {
				if err := mem.Delete(t.Context(), k); err != nil {
					t.Fatal(err)
				}
			}
		}
		if err := mem.Put(t.Context(), "datasets/events/expired/"+string(legacy.ID), strings.NewReader("{}")); err != nil {
			t.Fatal(err)
		}

		_, err := newHiveRetention(t, mem).Snapshot(t.Context(), legacy.ID)
		if err == nil || errors.Is(err, ErrSnapshotExpired) {
			t.Errorf("Snapshot = %v, want the corrupt tombstone surfaced, not an expiry", err)
		}
	})

	t.Run("no commit instant", func(t *testing.T) {
		mem := NewMemory()
		ds := newDefaultRetention(t, mem)
		writeRecord(t, ds, 1)
		gone := idAt(time.Now().Add(-time.Hour))
		body := `{"snapshot_id":"` + string(gone) + `","objects":[]}`
		if err := mem.Put(t.Context(), "datasets/events/expired/"+string(gone), strings.NewReader(body)); err != nil {
			t.Fatal(err)
		}
		_, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{gone}})
		if err == nil || !strings.Contains(err.Error(), "commit instant") {
			t.Errorf("Expire = %v, want the tombstone refused for its missing commit instant", err)
		}
	})

	t.Run("invalid inventory", func(t *testing.T) {
		for name, inv := range map[string]string{
			"no inventory":      ``,
			"empty object path": `,"objects":[{"path":"","size_bytes":1}]`,
			"empty legacy path": `,"files":[{"path":"","size_bytes":1}]`,
			"negative size":     `,"objects":[{"path":"datasets/events/snapshots/x/data/f","size_bytes":-1}]`,
		} {
			t.Run(name, func(t *testing.T) {
				mem := NewMemory()
				ds := newDefaultRetention(t, mem)
				writeRecord(t, ds, 1)
				// No manifest is left to compare against: only validation stands
				// between this inventory and the deletes.
				gone := idAt(time.Now().Add(-time.Hour))
				body := `{"snapshot_id":"` + string(gone) + `","manifest_created_at":"2026-01-01T00:00:00Z"` + inv + `}`
				if err := mem.Put(t.Context(), "datasets/events/expired/"+string(gone), strings.NewReader(body)); err != nil {
					t.Fatal(err)
				}
				for _, dryRun := range []bool{true, false} {
					_, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{gone}, DryRun: dryRun})
					if err == nil || !strings.Contains(err.Error(), "inventory") {
						t.Errorf("Expire(dry=%v) = %v, want the invalid inventory refused", dryRun, err)
					}
				}
			})
		}
	})
}

// A tombstone left by an earlier snapshot with the same ID never steers
// deletes of a later one.
func TestExpire_ReusedID(t *testing.T) {
	t.Parallel()
	t.Run("same files with another commit instant is refused", func(t *testing.T) {
		mem := NewMemory()
		ds := newDefaultRetention(t, mem)
		first := writeRecord(t, ds, 1)
		writeRecord(t, ds, 2)
		// An earlier snapshot with the same ID listed the very same files;
		// only its commit instant tells it apart.
		earlier := *first.Manifest
		earlier.CreatedAt = earlier.CreatedAt.Add(-time.Hour)
		putTombstone(t, mem, first.ID, newTombstone(first.ID, &earlier))

		assertExpireRefusesTombstone(t, ds, first)
	})

	t.Run("a fresh expiry checks every manifest copy", func(t *testing.T) {
		mem := NewMemory()
		ds := newHiveRetention(t, mem)
		run := writeRun(t, ds, "a", "x", "y")
		writeRun(t, ds, "b", "x")
		// No tombstone yet; one partition copy is another snapshot's.
		stray := "datasets/events/partitions/run_id=a/event_type=y/segments/" + string(run.ID) + "/manifest.json"
		other := *run.Manifest
		other.CreatedAt = other.CreatedAt.Add(-time.Hour)
		rewriteManifest(t, mem, stray, &other)

		if _, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{run.ID}}); err == nil {
			t.Fatal("Expire recorded a tombstone a manifest copy contradicts")
		}
		tombstoned, _ := mem.Exists(t.Context(), "datasets/events/expired/"+string(run.ID))
		kept, _ := mem.Exists(t.Context(), stray)
		if tombstoned || !kept {
			t.Errorf("tombstone written %v, stray copy kept %v; want neither change", tombstoned, kept)
		}
	})

	t.Run("tombstone of another inventory is refused", func(t *testing.T) {
		mem := NewMemory()
		ds := newDefaultRetention(t, mem)
		first := writeRecord(t, ds, 1)
		writeRecord(t, ds, 2)
		// An earlier snapshot with the same ID, expired long ago, left this.
		putTombstone(t, mem, first.ID, foreignTombstone(first.ID, []ObjectRef{{Path: "datasets/events/snapshots/" + string(first.ID) + "/data/old", SizeBytes: 1}}))

		assertExpireRefusesTombstone(t, ds, first)
	})

	t.Run("recorded tombstone must match every manifest copy", func(t *testing.T) {
		mem := NewMemory()
		ds := newHiveRetention(t, mem)
		run := writeRun(t, ds, "a", "x", "y")
		writeRun(t, ds, "b", "x")
		// The recorded tombstone matches the canonical copy, but a partition copy
		// left by an earlier snapshot with the same ID lists other objects.
		putTombstone(t, mem, run.ID, newTombstone(run.ID, run.Manifest))
		stray := "datasets/events/partitions/run_id=a/event_type=y/segments/" + string(run.ID) + "/manifest.json"
		other := *run.Manifest
		other.Objects = []ObjectRef{{Path: "datasets/events/partitions/run_id=a/event_type=y/segments/" + string(run.ID) + "/data/old", SizeBytes: 1}}
		rewriteManifest(t, mem, stray, &other)

		for _, dryRun := range []bool{true, false} {
			if _, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{run.ID}, DryRun: dryRun}); err == nil {
				t.Errorf("Expire(dry=%v) trusted a tombstone that a manifest copy contradicts", dryRun)
			}
		}
		assertPresent(t, ds, run)
	})

	t.Run("copy reappearing at a derived path is checked", func(t *testing.T) {
		mem := NewMemory()
		hs := &hookStore{Store: mem}
		ds := newHiveRetention(t, hs)
		writeRun(t, ds, "b", "x")
		reused := idAt(time.Now().Add(-time.Hour))
		dataDir := "datasets/events/partitions/run_id=a/event_type=x/segments/" + string(reused)
		putTombstone(t, mem, reused, foreignTombstone(reused, []ObjectRef{{Path: dataDir + "/data/old", SizeBytes: 1}}))

		// After selection saw only the tombstone, a snapshot reusing the ID
		// writes a partition copy where the old inventory's copy was.
		copyPath := dataDir + "/manifest.json"
		hs.onGet = func(p string) {
			if !strings.Contains(p, "/expired/") {
				return
			}
			hs.onGet = nil
			m := Manifest{SnapshotID: reused, Objects: []ObjectRef{{Path: dataDir + "/data/new", SizeBytes: 2}}}
			rewriteManifest(t, mem, copyPath, &m)
		}
		if _, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{reused}}); err == nil {
			t.Fatal("Expire trusted an old tombstone against a newer partition copy")
		}
		if ok, _ := mem.Exists(t.Context(), copyPath); !ok {
			t.Error("the newer snapshot's partition copy was deleted")
		}
	})

	t.Run("manifest reappearing for a tombstone is checked", func(t *testing.T) {
		mem := NewMemory()
		hs := &hookStore{Store: mem}
		ds := newDefaultRetention(t, hs)
		writeRecord(t, ds, 1)
		reused := idAt(time.Now().Add(-time.Hour))
		putTombstone(t, mem, reused, foreignTombstone(reused, []ObjectRef{{Path: "datasets/events/snapshots/" + string(reused) + "/data/old", SizeBytes: 1}}))

		// After selection sees only the tombstone, a new snapshot reuses the ID.
		manifest := "datasets/events/snapshots/" + string(reused) + "/manifest.json"
		hs.onGet = func(p string) {
			if !strings.Contains(p, "/expired/") {
				return
			}
			hs.onGet = nil
			m := Manifest{SnapshotID: reused, Objects: []ObjectRef{{Path: "datasets/events/snapshots/" + string(reused) + "/data/new", SizeBytes: 2}}}
			rewriteManifest(t, mem, manifest, &m)
		}
		if _, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{reused}}); err == nil {
			t.Fatal("Expire used an old tombstone against a newer manifest")
		}
		if ok, _ := mem.Exists(t.Context(), manifest); !ok {
			t.Error("the newer snapshot's manifest was deleted")
		}
	})
}

func TestExpire_Resumption(t *testing.T) {
	t.Parallel()
	t.Run("from a tombstone with no manifest left", func(t *testing.T) {
		mem := NewMemory()
		hs := &hookStore{Store: mem}
		ds := newHiveRetention(t, hs)
		run := writeRun(t, ds, "a", "x", "y")
		writeRun(t, ds, "b", "x")

		// Every manifest is deleted, then the second data delete fails.
		injected := errors.New("injected")
		deletes := 0
		hs.onDelete = func(p string) error {
			if !strings.Contains(p, "/data/") {
				return nil
			}
			if deletes++; deletes == 2 {
				return injected
			}
			return nil
		}
		first, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{run.ID}})
		if !errors.Is(err, injected) {
			t.Fatalf("Expire = %v, want the injected error", err)
		}
		hs.onDelete = nil

		// The same request selects the snapshot by its tombstone and finishes,
		// once, however often the ID is named.
		second, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{run.ID, run.ID}})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(second.Expired, []SnapshotID{run.ID}) {
			t.Errorf("rerun Expired = %v, want [%s]", second.Expired, run.ID)
		}
		// Each run counts only what it deleted; together, the whole snapshot.
		if first.Objects != 1 || second.Objects != 1 || first.Bytes+second.Bytes != totalBytes(run.Objects) {
			t.Errorf("Objects %d+%d, Bytes %d+%d; want 1+1 and %d bytes in total",
				first.Objects, second.Objects, first.Bytes, second.Bytes, totalBytes(run.Objects))
		}
		assertGone(t, mem, ds, run)

		// Once finished, the snapshot is no longer selected.
		third, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{run.ID}})
		if err != nil || third.Objects != 0 {
			t.Errorf("third run = %+v, %v; want nothing left to count", third, err)
		}
	})

	t.Run("interrupted after the canonical delete is not resurrected", func(t *testing.T) {
		mem := NewMemory()
		hs := &hookStore{Store: mem}
		ds := newHiveRetention(t, hs)
		run := writeRun(t, ds, "a", "x")
		writeRun(t, ds, "b", "x")

		failPartitionManifest := errors.New("injected")
		hs.onDelete = func(p string) error {
			if strings.Contains(p, "partitions/") && strings.HasSuffix(p, "/reference") {
				return failPartitionManifest
			}
			return nil
		}
		report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{run.ID}})
		if !errors.Is(err, failPartitionManifest) {
			t.Fatalf("Expire = %v, want the injected error", err)
		}
		if !slices.Equal(report.Expired, []SnapshotID{run.ID}) {
			t.Errorf("Expired = %v: the canonical manifest is gone, so the snapshot is expired", report.Expired)
		}
		// A partition manifest survives, but Snapshot must not find it by scan.
		if _, err := ds.Snapshot(t.Context(), run.ID); !errors.Is(err, ErrSnapshotExpired) {
			t.Errorf("Snapshot = %v, want ErrSnapshotExpired", err)
		}

		// Rerunning the same request completes the expiry.
		hs.onDelete = nil
		if _, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{run.ID}}); err != nil {
			t.Fatal(err)
		}
		assertGone(t, mem, ds, run)
	})
}

func TestExpire_PathSafety(t *testing.T) {
	t.Parallel()
	t.Run("traversal in an ObjectRef deletes nothing outside", func(t *testing.T) {
		store := NewMemory()
		ds := newHiveRetention(t, store)
		run := writeRun(t, ds, "a", "x")
		writeRun(t, ds, "b", "x")

		victim := "datasets/other/partitions/x/segments/" + string(run.ID) + "/manifest.json"
		if err := store.Put(t.Context(), victim, strings.NewReader("{}")); err != nil {
			t.Fatal(err)
		}
		m := *run.Manifest
		escape := "datasets/events/partitions/run_id=a/../../../other/partitions/x/segments/" + string(run.ID) + "/data/f"
		m.Objects = append(m.Objects, ObjectRef{Path: escape})
		rewriteCopies(t, store, run.ID, &m)

		report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{run.ID}})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Contains(report.Skipped, escape) {
			t.Errorf("Skipped = %v, want the traversal path", report.Skipped)
		}
		if ok, _ := store.Exists(t.Context(), victim); !ok {
			t.Error("a manifest outside the dataset was deleted")
		}
	})

	t.Run("a snapshot left unexpired reports no skipped paths", func(t *testing.T) {
		mem := NewMemory()
		hs := &hookStore{Store: mem}
		ds := newDefaultRetention(t, hs)
		first := writeRecord(t, ds, 1)
		second := writeRecord(t, ds, 2)
		writeRecord(t, ds, 3)
		m := *second.Manifest
		m.Objects = append(slices.Clone(m.Objects), ObjectRef{Path: "elsewhere/x", SizeBytes: 1})
		rewriteManifest(t, mem, "datasets/events/snapshots/"+string(second.ID)+"/manifest.json", &m)

		// A commit starts once the first snapshot is gone, so the second's
		// recheck stops the run before it is expired.
		startCommitOnDataDelete(t, hs, mem, first.ID)
		report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID, second.ID}})
		if !errors.Is(err, ErrHeadUncommitted) {
			t.Fatalf("Expire = %v, want ErrHeadUncommitted", err)
		}
		if len(report.Skipped) != 0 {
			t.Errorf("Skipped = %v, want none: the snapshot naming them was not expired", report.Skipped)
		}
	})

	t.Run("a failed expiry reports no skipped paths", func(t *testing.T) {
		mem := NewMemory()
		hs := &hookStore{Store: mem}
		ds := newDefaultRetention(t, hs)
		first := writeRecord(t, ds, 1)
		writeRecord(t, ds, 2)
		m := *first.Manifest
		m.Objects = append(slices.Clone(m.Objects), ObjectRef{Path: "elsewhere/x", SizeBytes: 1})
		rewriteCopies(t, mem, first.ID, &m)
		canonical := "datasets/events/snapshots/" + string(first.ID) + "/manifest.json"
		failure := errors.New("delete failed")
		hs.onDelete = func(p string) error {
			if p == canonical {
				return failure
			}
			return nil
		}

		report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}})
		if !errors.Is(err, failure) {
			t.Fatalf("Expire = %v, want the delete failure", err)
		}
		if len(report.Expired) != 0 || len(report.Skipped) != 0 {
			t.Errorf("report = %+v, want nothing expired or skipped", report)
		}
	})

	t.Run("a path listed twice is counted once", func(t *testing.T) {
		mem := NewMemory()
		ds := newDefaultRetention(t, mem)
		first := writeRecord(t, ds, 1)
		writeRecord(t, ds, 2)
		m := *first.Manifest
		m.Objects = append(slices.Clone(m.Objects), m.Objects...)
		rewriteCopies(t, mem, first.ID, &m)

		for _, dryRun := range []bool{true, false} {
			report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}, DryRun: dryRun})
			if err != nil {
				t.Fatal(err)
			}
			if report.Objects != len(first.Objects) || report.Bytes != totalBytes(first.Objects) {
				t.Errorf("dry=%v: Objects/Bytes = %d/%d, want %d/%d", dryRun, report.Objects, report.Bytes, len(first.Objects), totalBytes(first.Objects))
			}
		}
	})

	t.Run("foreign ObjectRef is skipped", func(t *testing.T) {
		store := NewMemory()
		ds := newDefaultRetention(t, store)
		first := writeRecord(t, ds, 1)
		writeRecord(t, ds, 2)

		foreign := []string{
			"datasets/other/snapshots/" + string(first.ID) + "/data/x.jsonl", // another dataset
			"datasets/events/snapshots/123/data/x.jsonl",                     // another snapshot
			"datasets/events/snapshots/" + string(first.ID) + "/data/../x",   // not canonical
			"elsewhere/x.jsonl", // not a data path
			"datasets/events/snapshots/" + string(first.ID) + `/data/x\y`, // no store accepts it
		}
		stored := []string{
			"datasets/other/snapshots/" + string(first.ID) + "/data/x.jsonl",
			"datasets/events/snapshots/123/data/x.jsonl",
			"datasets/events/snapshots/" + string(first.ID) + "/x", // target that ../x would resolve to
			"elsewhere/x.jsonl",
		}
		m := *first.Manifest
		for _, p := range foreign {
			m.Objects = append(m.Objects, ObjectRef{Path: p, SizeBytes: 1})
		}
		for _, p := range stored {
			if err := store.Put(t.Context(), p, strings.NewReader("keep")); err != nil {
				t.Fatal(err)
			}
		}
		rewriteManifest(t, store, "datasets/events/snapshots/"+string(first.ID)+"/manifest.json", &m)

		report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(report.Skipped, foreign) {
			t.Errorf("Skipped = %v, want %v", report.Skipped, foreign)
		}
		if report.Objects != len(first.Objects) {
			t.Errorf("Objects = %d, want %d (foreign paths are not counted)", report.Objects, len(first.Objects))
		}
		for _, p := range stored {
			if ok, _ := store.Exists(t.Context(), p); !ok {
				t.Errorf("foreign object deleted: %s", p)
			}
		}
	})
}

func TestSnapshot_IDNotInGeneratedForm_IsNotExpired(t *testing.T) {
	t.Parallel()
	ds := newDefaultRetention(t, NewMemory())
	writeRecord(t, ds, 1)
	// "../latest" would resolve to the pointer if it reached a store path.
	_, err := ds.Snapshot(t.Context(), "../latest")
	if errors.Is(err, ErrSnapshotExpired) || !errors.Is(err, ErrNotFound) {
		t.Errorf("Snapshot(../latest) = %v, want ErrNotFound only", err)
	}
}

// -----------------------------------------------------------------------------
// Enumeration tolerates deletion
// -----------------------------------------------------------------------------

func TestEnumeration_ToleratesDeletion(t *testing.T) {
	t.Parallel()
	t.Run("listings skip a manifest deleted after listing", func(t *testing.T) {
		mem := NewMemory()
		hs := &hookStore{Store: mem}
		ds := newHiveRetention(t, hs)
		gone := writeRun(t, ds, "a", "x")
		kept := writeRun(t, ds, "b", "x")
		canonicalGone := "datasets/events/segments/" + string(gone.ID) + "/manifest.json"
		refGone := "datasets/events/partitions/run_id=a/event_type=x/segments/" + string(gone.ID) + "/reference"
		restore := func() {
			rewriteManifest(t, mem, canonicalGone, gone.Manifest)
		}
		vanish := func() {
			restore()
			hs.onList = func(_ string, keys []string) {
				if slices.Contains(keys, canonicalGone) || slices.Contains(keys, refGone) {
					errs.IgnoreError(mem.Delete(t.Context(), canonicalGone))
				}
			}
		}

		vanish()
		snaps, err := ds.Snapshots(t.Context())
		if err != nil || len(snaps) != 1 || snaps[0].ID != kept.ID {
			t.Errorf("Snapshots = %v, %v; want only %s", snaps, err, kept.ID)
		}

		vanish()
		loaded := collect(t, ds, PartitionPath{}, ManifestListOptions{})
		if len(loaded) != 1 || loaded[0].Ref.ID != kept.ID {
			t.Errorf("Manifests = %v; want only %s", refsOf(loaded), kept.ID)
		}

		// When a canonical-only snapshot's manifest vanishes between List and Get,
		// ListPartitions skips it without failing.
		if err := mem.Delete(t.Context(), refGone); err != nil {
			t.Fatal(err)
		}
		rewriteManifest(t, mem, canonicalGone, gone.Manifest)
		hs.onList = func(_ string, keys []string) {
			if slices.Contains(keys, canonicalGone) {
				errs.IgnoreError(mem.Delete(t.Context(), canonicalGone))
			}
		}
		parts, err := ds.ListPartitions(t.Context(), PartitionListOptions{})
		if err != nil || len(parts) != 1 || parts[0].String() != "run_id=b/event_type=x" {
			t.Errorf("ListPartitions = %v, %v; want only run_id=b/event_type=x", parts, err)
		}
	})
}

// TestLatestScan covers the pointer-less Latest scan: it tolerates
// deletion during the scan and never serves an expired snapshot.
func TestLatestScan(t *testing.T) {
	t.Parallel()
	t.Run("falls back to another copy of a snapshot", func(t *testing.T) {
		mem := NewMemory()
		hs := &hookStore{Store: mem}
		ds := newHiveRetention(t, hs)
		writeRun(t, ds, "a", "x")
		newest := writeRun(t, ds, "b", "x", "y")
		if err := mem.Delete(t.Context(), "datasets/events/latest"); err != nil {
			t.Fatal(err)
		}
		// Add a legacy partition manifest copy so pointer-less scan has two manifest.json copies.
		legacyCopy := *newest.Manifest
		legacyCopy.FormatVersion = "1.2.0"
		legacyCopy.PublicationProtocol = ""
		legacyCopy.PartitionIndex = ""
		rewriteManifest(t, mem, "datasets/events/partitions/run_id=b/event_type=x/segments/"+string(newest.ID)+"/manifest.json", &legacyCopy)
		var copies []string
		for _, k := range storeKeys(t, mem) {
			if strings.Contains(k, string(newest.ID)) && strings.HasSuffix(k, "manifest.json") {
				copies = append(copies, k)
			}
		}
		slices.Sort(copies)
		vanishOnList(t, hs, copies[0]) // the copy the scan would load first

		ds = newHiveRetention(t, hs)
		latest, err := ds.Latest(t.Context())
		if err != nil || latest.ID != newest.ID {
			t.Errorf("Latest = %v, %v; want %s from a surviving copy", latest, err, newest.ID)
		}
	})

	t.Run("passes over an expired leftover", func(t *testing.T) {
		mem := NewMemory()
		ds := newHiveRetention(t, mem)
		live := writeRun(t, ds, "a", "x")
		gone := writeRun(t, ds, "b", "x")
		legacyize(t, mem, live, gone)
		// An interrupted expiry of the newest snapshot left a partition copy.
		putTombstone(t, mem, gone.ID, newTombstone(gone.ID, gone.Manifest))
		for _, k := range storeKeys(t, mem) {
			if strings.Contains(k, string(gone.ID)) && strings.HasSuffix(k, "manifest.json") && !strings.Contains(k, "partitions/") {
				if err := mem.Delete(t.Context(), k); err != nil {
					t.Fatal(err)
				}
			}
		}

		latest, err := newHiveRetention(t, mem).Latest(t.Context())
		if err != nil || latest.ID != live.ID {
			t.Errorf("Latest = %v, %v; want %s, not the expired leftover", latest, err, live.ID)
		}
	})

	t.Run("skips a manifest deleted after listing", func(t *testing.T) {
		mem := NewMemory()
		hs := &hookStore{Store: mem}
		ds := newDefaultRetention(t, hs)
		older := writeRecord(t, ds, 1)
		newest := writeRecord(t, ds, 2)
		if err := mem.Delete(t.Context(), "datasets/events/latest"); err != nil {
			t.Fatal(err)
		}
		vanishOnList(t, hs, "datasets/events/snapshots/"+string(newest.ID)+"/manifest.json")

		ds = newDefaultRetention(t, hs)
		latest, err := ds.Latest(t.Context())
		if err != nil || latest.ID != older.ID {
			t.Errorf("Latest = %v, %v; want %s (the newest vanished mid-scan)", latest, err, older.ID)
		}

		vanishOnList(t, hs, "datasets/events/snapshots/"+string(older.ID)+"/manifest.json")
		if err := mem.Delete(t.Context(), "datasets/events/latest"); err != nil {
			t.Fatal(err)
		}
		ds = newDefaultRetention(t, hs)
		if _, err := ds.Latest(t.Context()); !errors.Is(err, ErrNoSnapshots) {
			t.Errorf("Latest = %v, want ErrNoSnapshots when every manifest vanished", err)
		}
	})
}

func startCommitOnDataDelete(t *testing.T, hs *hookStore, mem Store, id SnapshotID) {
	t.Helper()
	hs.onDelete = func(p string) error {
		if strings.Contains(p, string(id)+"/data/") {
			setPointer(t, mem, string(idAt(time.Now())))
		}
		return nil
	}
}

func assertExpireRefusesTombstone(t *testing.T, ds *Records[D], snap *Snapshot) {
	t.Helper()
	for _, dryRun := range []bool{true, false} {
		if _, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{snap.ID}, DryRun: dryRun}); err == nil {
			t.Errorf("Expire(dry=%v) accepted mismatched tombstone", dryRun)
		}
	}
	assertPresent(t, ds, snap)
}

// reuseStore replaces a snapshot's canonical manifest with another snapshot
// under the same ID at one moment of an expiry: after the plan reads the
// recorded tombstone (onLookup), or just before the expiry writes its own
// tombstone, when it also records a rival's matching tombstone (onCAS).
type reuseStore struct {
	Store
	tombPath, canonical string
	// replaced is the path that the reuse rewrites, the canonical one when empty.
	replaced            string
	other               *Manifest
	rival               []byte
	onLookup, onCAS     bool
	canonicalRead, done bool
}

func (s *reuseStore) Get(ctx context.Context, p string) (io.ReadCloser, error) {
	if p == s.canonical {
		s.canonicalRead = true
	}
	if s.onLookup && !s.done && s.canonicalRead && p == s.tombPath {
		s.done = true
		if err := s.replace(ctx); err != nil {
			return nil, err
		}
	}
	return s.Store.Get(ctx, p)
}

func (s *reuseStore) CompareAndSwap(ctx context.Context, p, expected, replacement string) error {
	cw := s.Store.(ConditionalWriter)
	if s.onCAS && !s.done && p == s.tombPath {
		s.done = true
		if err := s.race(ctx, cw); err != nil {
			return err
		}
	}
	return cw.CompareAndSwap(ctx, p, expected, replacement)
}

// race records the rival's tombstone, then reuses the ID.
func (s *reuseStore) race(ctx context.Context, cw ConditionalWriter) error {
	if err := cw.CompareAndSwap(ctx, s.tombPath, "", string(s.rival)); err != nil {
		return err
	}
	return s.replace(ctx)
}

func (s *reuseStore) replace(ctx context.Context) error {
	data, err := json.Marshal(s.other)
	if err != nil {
		return err
	}
	p := cmp.Or(s.replaced, s.canonical)
	if err := s.Delete(ctx, p); err != nil {
		return err
	}
	return s.Put(ctx, p, bytes.NewReader(data))
}

// A copy that the plan loaded is never trusted once another run's tombstone
// stands: after the plan reads a recorded tombstone, or when a rival's
// matching tombstone wins the create, expiry reads every copy again, refuses
// the snapshot that reused the ID, and leaves its manifest in place.
func TestExpire_RereadsCopiesUnderAnotherTombstone(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name            string
		recorded, onCAS bool
	}{
		{"a recorded tombstone", true, false},
		{"a rival tombstone that wins the create", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := NewMemory()
			setup := newDefaultRetention(t, mem)
			first := writeRecord(t, setup, 1)
			writeRecord(t, setup, 2) // the head
			mine := newTombstone(first.ID, first.Manifest)
			rival, err := json.Marshal(mine)
			if err != nil {
				t.Fatal(err)
			}
			if tc.recorded {
				putTombstone(t, mem, first.ID, mine)
			}
			other := *first.Manifest
			other.CreatedAt = other.CreatedAt.Add(-time.Hour)
			store := &reuseStore{
				Store:     mem,
				tombPath:  "datasets/events/expired/" + string(first.ID),
				canonical: "datasets/events/snapshots/" + string(first.ID) + "/manifest.json",
				other:     &other, rival: rival,
				onLookup: tc.recorded, onCAS: tc.onCAS,
			}
			ds := newDefaultRetention(t, store)

			if _, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}}); err == nil {
				t.Fatal("Expire deleted under a tombstone the manifest at its path contradicts")
			}
			if !store.done {
				t.Fatal("the reuse never happened")
			}
			got, err := ds.Snapshot(t.Context(), first.ID)
			if err != nil {
				t.Fatalf("Snapshot of the reusing manifest: %v", err)
			}
			if !got.CreatedAt.Equal(other.CreatedAt) {
				t.Errorf("manifest at the path = %v, want the reusing snapshot's", got.CreatedAt)
			}
			kept, err := mem.Exists(t.Context(), store.canonical)
			if err != nil {
				t.Fatalf("Exists %s: %v", store.canonical, err)
			}
			if !kept {
				t.Error("expiry deleted the manifest of the snapshot that reused the ID")
			}
		})
	}
}

// A rival tombstone that wins the create while a partition copy is
// replaced also stops the expiry before it deletes any copy, the canonical
// one included.
func TestExpire_RereadsPartitionCopiesUnderARivalTombstone(t *testing.T) {
	t.Parallel()
	mem := NewMemory()
	setup := newHiveRetention(t, mem)
	run := writeRun(t, setup, "a", "x", "y")
	writeRun(t, setup, "b", "x") // the head
	rival, err := json.Marshal(newTombstone(run.ID, run.Manifest))
	if err != nil {
		t.Fatal(err)
	}
	other := *run.Manifest
	other.CreatedAt = other.CreatedAt.Add(-time.Hour)
	copyPath := "datasets/events/partitions/run_id=a/event_type=y/segments/" + string(run.ID) + "/manifest.json"
	store := &reuseStore{
		Store:     mem,
		tombPath:  "datasets/events/expired/" + string(run.ID),
		canonical: "datasets/events/segments/" + string(run.ID) + "/manifest.json",
		replaced:  copyPath,
		other:     &other, rival: rival, onCAS: true,
	}
	ds := newHiveRetention(t, store)

	if _, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{run.ID}}); err == nil {
		t.Fatal("Expire deleted under a tombstone that a partition copy contradicts")
	}
	if !store.done {
		t.Fatal("the reuse never happened")
	}
	unchanged := "datasets/events/partitions/run_id=a/event_type=x/segments/" + string(run.ID) + "/reference"
	for _, p := range []string{store.canonical, unchanged, copyPath} {
		kept, err := mem.Exists(t.Context(), p)
		if err != nil {
			t.Fatalf("Exists %s: %v", p, err)
		}
		if !kept {
			t.Errorf("expiry deleted %s", p)
		}
	}
}

// expiryReads expires n snapshots of one run, dry or live, and counts the
// reads of latest.
func expiryReads(t *testing.T, n int, dryRun bool) (latest int) {
	t.Helper()
	store := testutil.NewFaultStore(NewMemory())
	ds := newHiveRetention(t, store)
	for range n {
		writeRun(t, ds, "a", "x")
	}
	writeRun(t, ds, "b", "x") // the head
	store.Reset()
	report, err := ds.Expire(t.Context(), ExpireRequest{Partition: "run_id=a", DryRun: dryRun})
	if err != nil || len(report.Expired) != n {
		t.Fatalf("Expire(dry run %t) = %+v, %v; want %d expired", dryRun, report, err, n)
	}
	for _, p := range store.GetCalls() {
		if strings.HasSuffix(p, "/latest") {
			latest++
		}
	}
	return latest
}

// A dry run keeps the head that the call observed, so its reads of latest do
// not grow with its candidates, while a live run rechecks the head before
// each candidate's step 1 (CONTRACT_RETENTION.md §Dry Run and
// Accounting).
func TestExpire_DryRunReusesObservations(t *testing.T) {
	t.Parallel()
	oneLatest := expiryReads(t, 1, true)
	manyLatest := expiryReads(t, 4, true)
	if oneLatest != 1 || manyLatest != 1 {
		t.Errorf("dry run read latest %d times for 1 candidate and %d for 4; want once each", oneLatest, manyLatest)
	}
	liveOne := expiryReads(t, 1, false)
	liveMany := expiryReads(t, 4, false)
	if liveOne != 2 || liveMany != 5 {
		t.Errorf("live run read latest %d times for 1 candidate and %d for 4; want 2 and 5, one initial read and one per candidate", liveOne, liveMany)
	}

	// A preview that selects the head retains it on the same single read.
	store := testutil.NewFaultStore(NewMemory())
	ds := newHiveRetention(t, store)
	writeRun(t, ds, "a", "x")
	head := writeRun(t, ds, "b", "x")
	store.Reset()
	report, err := ds.Expire(t.Context(), ExpireRequest{Partition: "run_id=b", DryRun: true})
	if err != nil || report.RetainedHead != head.ID {
		t.Fatalf("Expire = %+v, %v; want %s retained", report, err, head.ID)
	}
	reads := 0
	for _, p := range store.GetCalls() {
		if strings.HasSuffix(p, "/latest") {
			reads++
		}
	}
	if reads != 1 {
		t.Errorf("preview of the head read latest %d times, want once", reads)
	}
}

// A tombstone that cannot be read fails a dry run where it fails a live
// run, and neither reports the snapshot expired: a read error is not an
// absent tombstone, whatever a listing of the tombstones shows.
func TestExpire_UnreadableTombstonePathFailsAPreview(t *testing.T) {
	t.Parallel()
	for _, dryRun := range []bool{true, false} {
		t.Run(fmt.Sprintf("dry run %t", dryRun), func(t *testing.T) {
			store := testutil.NewFaultStore(NewMemory())
			ds := newDefaultRetention(t, store)
			first := writeRecord(t, ds, 1)
			writeRecord(t, ds, 2) // the head
			store.SetGetError(errProbe, "/expired/"+string(first.ID))
			report, err := ds.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}, DryRun: dryRun})
			if !errors.Is(err, errProbe) || len(report.Expired) != 0 {
				t.Fatalf("Expire = %+v, %v; want the tombstone read's error and nothing expired", report, err)
			}
		})
	}
}
