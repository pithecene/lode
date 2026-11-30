package lode

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pithecene/lode/internal/errs"
	"github.com/pithecene/lode/internal/partref"
	"github.com/pithecene/lode/internal/testutil"
)

type callBudgetStore struct {
	Store
	gets        atomic.Int64
	existsCalls atomic.Int64
	lists       atomic.Int64
	listKeys    atomic.Int64
	expiredList atomic.Int64
}

func (s *callBudgetStore) reset() {
	s.gets.Store(0)
	s.existsCalls.Store(0)
	s.lists.Store(0)
	s.listKeys.Store(0)
	s.expiredList.Store(0)
}

func (s *callBudgetStore) Get(ctx context.Context, p string) (io.ReadCloser, error) {
	s.gets.Add(1)
	return s.Store.Get(ctx, p)
}

func (s *callBudgetStore) Exists(ctx context.Context, p string) (bool, error) {
	s.existsCalls.Add(1)
	return s.Store.Exists(ctx, p)
}

func (s *callBudgetStore) List(ctx context.Context, prefix string) ([]string, error) {
	s.lists.Add(1)
	if strings.Contains(prefix, "/expired/") {
		s.expiredList.Add(1)
	}
	keys, err := s.Store.List(ctx, prefix)
	s.listKeys.Add(int64(len(keys)))
	return keys, err
}

type refReplayStore struct {
	Store
	prePopulateRef bool
	corruptRef     bool
	refPuts        int
}

func (s *refReplayStore) Put(ctx context.Context, p string, r io.Reader) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if strings.HasSuffix(p, "/reference") {
		s.refPuts++
		if s.prePopulateRef && s.refPuts == 1 {
			payload := data
			if s.corruptRef {
				payload = []byte(`{"schema_name":"lode-partition-ref","format_version":"1.0.0","snapshot_id":"other"}`)
			}
			if putErr := s.Store.Put(ctx, p, bytes.NewReader(payload)); putErr != nil {
				return putErr
			}
			return ErrPathExists
		}
	}
	return s.Store.Put(ctx, p, bytes.NewReader(data))
}

func TestIndexFirst_ReferenceRetryAndIdempotency(t *testing.T) {
	t.Parallel()

	t.Run("byte-identical reference survives lost Put response", func(t *testing.T) {
		rs := &refReplayStore{Store: NewMemory(), prePopulateRef: true}
		ds := openOn(t, rs, jsonl, hive("day"))
		snap, err := ds.Write(t.Context(), R(D{"day": "2026-11-28", "v": 1}), nil)
		if err != nil {
			t.Fatalf("Write after byte-identical ErrPathExists = %v, want nil", err)
		}
		refKey := "datasets/events/partitions/day=2026-11-28/segments/" + string(snap.ID) + "/reference"
		raw := readObject(t, rs.Store, refKey)
		if _, err := partref.DecodeReference([]byte(raw), "events", string(snap.ID), "day=2026-11-28"); err != nil {
			t.Fatalf("DecodeReference = %v", err)
		}
	})

	t.Run("divergent existing reference fails with ErrPathExists", func(t *testing.T) {
		rs := &refReplayStore{Store: NewMemory(), prePopulateRef: true, corruptRef: true}
		ds := openOn(t, rs, jsonl, hive("day"))
		if _, err := ds.Write(t.Context(), R(D{"day": "2026-11-28", "v": 1}), nil); !errors.Is(err, ErrPathExists) {
			t.Fatalf("Write with divergent reference = %v, want ErrPathExists", err)
		}
	})

	t.Run("CAS conflict retry reuses pre-staged reference without rewriting", func(t *testing.T) {
		base := NewMemory()
		seed, err := tryWrite(t, base, jsonl, R(D{"day": "d1"}), hive("day"))
		if err != nil {
			t.Fatal(err)
		}
		rs := &refReplayStore{Store: base}
		racer := &beforePointerCAS{Store: rs}
		loser := openOn(t, racer, jsonl, hive("day"), WithRetry(2), WithRetryBaseDelay(time.Millisecond))
		racer.hook = func() {
			if _, wErr := tryWrite(t, base, jsonl, R(D{"day": "d2"}), hive("day")); wErr != nil {
				t.Error(wErr)
			}
		}
		snap, err := loser.Write(t.Context(), R(D{"day": "d1"}), nil)
		if err != nil {
			t.Fatalf("loser.Write = %v", err)
		}
		if rs.refPuts != 1 {
			t.Fatalf("refPuts = %d, want 1 pre-CAS reference write across CAS retry", rs.refPuts)
		}
		got := refsOf(collect(t, loser, partitionPath(t, "day=d1"), ManifestListOptions{RequireComplete: true}))
		hasSeed := slices.ContainsFunc(got, func(r ManifestRef) bool { return r.ID == seed.ID })
		hasSnap := slices.ContainsFunc(got, func(r ManifestRef) bool { return r.ID == snap.ID })
		if len(got) != 2 || !hasSeed || !hasSnap {
			t.Fatalf("Manifests(day=d1) = %v, want {%s, %s}", got, seed.ID, snap.ID)
		}
	})
}

func TestIndexFirst_BidirectionalOwnershipValidation(t *testing.T) {
	t.Parallel()
	store := NewMemory()
	ds := openOn(t, store, jsonl, hive("day"))
	snap, err := ds.Write(t.Context(), R(D{"day": "2026-11-28"}), nil)
	if err != nil {
		t.Fatal(err)
	}
	bogusRef, err := partref.EncodeReference("events", string(snap.ID), "day=2026-11-29")
	if err != nil {
		t.Fatal(err)
	}
	forgedKey := "datasets/events/partitions/day=2026-11-29/segments/" + string(snap.ID) + "/reference"
	if err := store.Put(t.Context(), forgedKey, bytes.NewReader(bogusRef)); err != nil {
		t.Fatal(err)
	}

	var iterErr error
	for _, mErr := range ds.Manifests(t.Context(), partitionPath(t, "day=2026-11-29"), ManifestListOptions{}) {
		if mErr != nil {
			iterErr = mErr
			break
		}
	}
	if !errors.Is(iterErr, ErrManifestInvalid) {
		t.Fatalf("Manifests on forged foreign-partition reference = %v, want ErrManifestInvalid", iterErr)
	}
}

func TestIndexFirst_CompletenessAndRequireComplete(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	store := NewMemory()
	ds := openOn(t, store, jsonl, hive("day"))
	snap, err := ds.Write(ctx, R(D{"day": "d1"}), nil)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := ds.IndexComplete(ctx); err != nil || !ok {
		t.Fatalf("new 1.3.0 Hive dataset IndexComplete(ctx) = %t, %v; want true, nil", ok, err)
	}
	view, err := OpenReadOnly(Use(store)).Records(ctx, "events", jsonl)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := view.IndexComplete(ctx); err != nil || !ok {
		t.Fatalf("view on 1.3.0 Hive dataset IndexComplete(ctx) = %t, %v; want true, nil", ok, err)
	}
	if got := collect(t, view, partitionPath(t, "day=d1"), ManifestListOptions{RequireComplete: true}); len(got) != 1 || got[0].Ref.ID != snap.ID {
		t.Fatalf("Manifests(day=d1, RequireComplete) = %v, want [%s]", refsOf(got), snap.ID)
	}
	if empty := collect(t, view, partitionPath(t, "day=missing"), ManifestListOptions{RequireComplete: true}); len(empty) != 0 {
		t.Fatalf("Manifests(day=missing, RequireComplete) = %v, want empty", refsOf(empty))
	}

	// Downgrade dataset to an unmigrated 1.2.0 Hive dataset.
	canonical := "datasets/events/segments/" + string(snap.ID) + "/manifest.json"
	m := readManifest(t, store, canonical)
	m.FormatVersion = "1.2.0"
	m.PublicationProtocol = ""
	m.PartitionIndex = ""
	writeManifestAt(t, store, canonical, m)
	writeManifestAt(t, store, "datasets/events/partitions/day=d1/segments/"+string(snap.ID)+"/manifest.json", m)
	for _, del := range []string{
		"datasets/events/partitions/day=d1/segments/" + string(snap.ID) + "/reference",
		"datasets/events/index-complete.json",
	} {
		if err := store.Delete(ctx, del); err != nil {
			t.Fatal(err)
		}
	}

	legacyView, err := OpenReadOnly(Use(store)).Records(ctx, "events", jsonl)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := legacyView.IndexComplete(ctx); err != nil || ok {
		t.Fatalf("unmigrated 1.2.0 view IndexComplete(ctx) = %t, %v; want false, nil", ok, err)
	}
	var reqErr error
	for _, mErr := range legacyView.Manifests(ctx, partitionPath(t, "day=d1"), ManifestListOptions{RequireComplete: true}) {
		if mErr != nil {
			reqErr = mErr
			break
		}
	}
	if !errors.Is(reqErr, ErrIndexIncomplete) {
		t.Fatalf("unmigrated Manifests(RequireComplete) = %v, want ErrIndexIncomplete", reqErr)
	}
	if all := collect(t, legacyView, PartitionPath{}, ManifestListOptions{RequireComplete: true}); len(all) != 1 {
		t.Fatalf("unfiltered Manifests(RequireComplete) = %d, want 1", len(all))
	}
}

func TestIndexFirst_SweepHoldsRecoverablePendingAndFencesOrphans(t *testing.T) {
	t.Parallel()

	t.Run("recoverable staged pending head is held by Sweep and completed by next writer", func(t *testing.T) {
		store := NewMemory()
		ds := openOn(t, store, jsonl, hive("day"))
		first, err := ds.Write(t.Context(), R(D{"day": "d1", "n": 1}), nil)
		if err != nil {
			t.Fatal(err)
		}
		faulty := testutil.NewFaultStore(store)
		faulty.SetPutError(errors.New("injected: canonical manifest Put lost"), "/manifest.json")
		if _, err := tryWrite(t, faulty, jsonl, R(D{"day": "d2", "n": 2}), hive("day")); err == nil {
			t.Fatal("expected pending commit failure")
		}
		testutil.AwaitClockPast(t, string(first.ID))

		sweeper := openOn(t, store, jsonl, hive("day"))
		rep, err := sweeper.Sweep(t.Context(), SweepRequest{Grace: time.Nanosecond})
		if err != nil {
			t.Fatalf("Sweep with staged pending head = %v", err)
		}
		if rep.Orphans != 0 || rep.Objects != 0 {
			t.Fatalf("Sweep reclaimed recoverable pending head objects: %+v", rep)
		}

		next, err := sweeper.Write(t.Context(), R(D{"day": "d3", "n": 3}), nil)
		if err != nil {
			t.Fatalf("next Write completing pending head = %v", err)
		}
		d2 := collect(t, sweeper, partitionPath(t, "day=d2"), ManifestListOptions{RequireComplete: true})
		if len(d2) != 1 || d2[0].Ref.ID != next.ParentSnapshotID {
			t.Fatalf("Manifests(day=d2) = %v, want completed parent %s", refsOf(d2), next.ParentSnapshotID)
		}
		rows, err := sweeper.Read(t.Context(), next.ParentSnapshotID)
		if err != nil || len(rows) != 1 || rows[0]["day"] != "d2" {
			t.Fatalf("Read(completed pending parent) = %v, %v", rows, err)
		}
	})

	t.Run("unrecoverable orphan data and reference are fenced with aborted marker and reclaimed", func(t *testing.T) {
		store := NewMemory()
		ds := openOn(t, store, jsonl, hive("day"))
		if _, err := ds.Write(t.Context(), R(D{"day": "d1"}), nil); err != nil {
			t.Fatal(err)
		}
		orphanID := idAt(time.Now().Add(-time.Hour))
		orphanData := "datasets/events/partitions/day=d9/segments/" + string(orphanID) + "/data/data"
		orphanRef := "datasets/events/partitions/day=d9/segments/" + string(orphanID) + "/reference"
		refBytes, err := partref.EncodeReference("events", string(orphanID), "day=d9")
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(t.Context(), orphanData, strings.NewReader(`{"day":"d9"}`+"\n")); err != nil {
			t.Fatal(err)
		}
		if err := store.Put(t.Context(), orphanRef, bytes.NewReader(refBytes)); err != nil {
			t.Fatal(err)
		}

		rep, err := ds.Sweep(t.Context(), SweepRequest{Grace: time.Minute})
		if err != nil {
			t.Fatalf("Sweep = %v", err)
		}
		if rep.Orphans != 1 || exists(t, store, orphanData) || exists(t, store, orphanRef) {
			t.Fatalf("Sweep report = %+v, data=%v ref=%v; want orphan data and reference deleted", rep, exists(t, store, orphanData), exists(t, store, orphanRef))
		}
		if !exists(t, store, "datasets/events/aborted/"+string(orphanID)+".json") {
			t.Fatal("expected aborted/<id>.json fence written before orphan reclamation")
		}
	})
}

func TestIndexFirst_InitialMarkerRecoveryAndMissingDataset(t *testing.T) {
	t.Parallel()

	t.Run("RequireComplete on nonexistent or uncommitted-first dataset returns ErrNotFound", func(t *testing.T) {
		store := NewMemory()
		ds := openOn(t, store, jsonl, hive("day"))
		var missingErr error
		for _, mErr := range ds.Manifests(t.Context(), partitionPath(t, "day=d1"), ManifestListOptions{RequireComplete: true}) {
			if mErr != nil {
				missingErr = mErr
				break
			}
		}
		if !errors.Is(missingErr, ErrNotFound) {
			t.Fatalf("nonexistent dataset Manifests(RequireComplete) = %v, want ErrNotFound", missingErr)
		}

		faulty := testutil.NewFaultStore(store)
		faulty.SetPutError(errors.New("injected: first manifest lost"), "/manifest.json")
		if _, err := tryWrite(t, faulty, jsonl, R(D{"day": "d1"}), hive("day")); err == nil {
			t.Fatal("expected pending first commit error")
		}
		var pendingErr error
		for _, mErr := range ds.Manifests(t.Context(), partitionPath(t, "day=d1"), ManifestListOptions{RequireComplete: true}) {
			if mErr != nil {
				pendingErr = mErr
				break
			}
		}
		if !errors.Is(pendingErr, ErrNotFound) {
			t.Fatalf("pending-first dataset Manifests(RequireComplete) = %v, want ErrNotFound", pendingErr)
		}
	})

	t.Run("interrupted initial canonical publication recovers index-complete marker on next write", func(t *testing.T) {
		store := NewMemory()
		faulty := testutil.NewFaultStore(store)
		faulty.SetPutError(errors.New("injected: initial manifest lost"), "/manifest.json")
		if _, err := tryWrite(t, faulty, jsonl, R(D{"day": "d1", "n": 1}), hive("day")); err == nil {
			t.Fatal("expected initial canonical manifest failure")
		}

		second, err := tryWrite(t, store, jsonl, R(D{"day": "d2", "n": 2}), hive("day"))
		if err != nil {
			t.Fatalf("second Write = %v", err)
		}
		view, err := OpenReadOnly(Use(store)).Records(t.Context(), "events", jsonl, WithLayout(Hive("day")))
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := view.IndexComplete(t.Context()); err != nil || !ok {
			t.Fatalf("IndexComplete after initial recovery = %t, %v; want true, nil", ok, err)
		}
		d1 := collect(t, view, partitionPath(t, "day=d1"), ManifestListOptions{RequireComplete: true})
		d2 := collect(t, view, partitionPath(t, "day=d2"), ManifestListOptions{RequireComplete: true})
		if len(d1) != 1 || d1[0].Ref.ID != second.ParentSnapshotID || len(d2) != 1 || d2[0].Ref.ID != second.ID {
			t.Fatalf("recovered partitions d1=%v d2=%v", refsOf(d1), refsOf(d2))
		}
	})

	t.Run("interrupted initial index-complete marker Put is restored on next write", func(t *testing.T) {
		store := NewMemory()
		faulty := testutil.NewFaultStore(store)
		faulty.SetPutError(errors.New("injected: marker Put lost"), "index-complete.json")
		if _, err := tryWrite(t, faulty, jsonl, R(D{"day": "d1", "n": 1}), hive("day")); err == nil {
			t.Fatal("expected initial marker Put failure")
		}
		if exists(t, store, "datasets/events/index-complete.json") {
			t.Fatal("marker should be absent before recovery")
		}

		if _, err := tryWrite(t, store, jsonl, R(D{"day": "d2", "n": 2}), hive("day")); err != nil {
			t.Fatalf("second Write restoring marker = %v", err)
		}
		view, err := OpenReadOnly(Use(store)).Records(t.Context(), "events", jsonl, WithLayout(Hive("day")))
		if err != nil {
			t.Fatal(err)
		}
		if ok, err := view.IndexComplete(t.Context()); err != nil || !ok {
			t.Fatalf("IndexComplete after marker restoration = %t, %v; want true, nil", ok, err)
		}
	})
}

func seedSelectiveBudgetFixture(t *testing.T, meter *callBudgetStore, layout Layout) (*Records[D], []SnapshotID) {
	t.Helper()
	ctx := t.Context()
	ds, err := Open(Use(meter)).Records(ctx, "quarry", jsonl, WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}
	var toExpire []SnapshotID
	for i := range 200 {
		day := fmt.Sprintf("2026-10-%02d", (i%28)+1)
		run := fmt.Sprintf("r-bg-%04d", i)
		snap, wErr := ds.Write(ctx, R(
			D{"source": "web", "category": "events", "day": day, "run_id": run, "seq": i},
			D{"source": "web", "category": "metrics", "day": day, "run_id": run, "seq": i},
		), nil)
		if wErr != nil {
			t.Fatal(wErr)
		}
		if i < 50 {
			toExpire = append(toExpire, snap.ID)
		}
	}
	if _, err := ds.Expire(ctx, ExpireRequest{IDs: toExpire}); err != nil {
		t.Fatal(err)
	}

	targetIDs := writeTargetRunCommits(ctx, t, ds, "r-tail")
	return ds, targetIDs
}

func writeTargetRunCommits(ctx context.Context, tb testing.TB, ds *Records[D], tailRun string) []SnapshotID {
	tb.Helper()
	var targetIDs []SnapshotID
	for seq := range 5 {
		snap, wErr := ds.Write(ctx, R(
			D{"source": "web", "category": "events", "day": "2026-11-28", "run_id": "r-target", "seq": seq},
		), nil)
		if wErr != nil {
			tb.Fatal(wErr)
		}
		targetIDs = append(targetIDs, snap.ID)
	}
	if _, err := ds.Write(ctx, R(
		D{"source": "web", "category": "events", "day": "2026-11-28", "run_id": tailRun, "seq": 99},
	), nil); err != nil {
		tb.Fatal(err)
	}
	return targetIDs
}

func assertSelectiveTargetRead(t *testing.T, view *RecordView[D], meter *callBudgetStore) {
	t.Helper()
	meter.reset()
	targetPart := partitionPath(t, "source=web/category=events/day=2026-11-28/run_id=r-target")
	readCount := 0
	for loaded, mErr := range view.Manifests(t.Context(), targetPart, ManifestListOptions{Prefetch: 8, RequireComplete: true}) {
		if mErr != nil {
			t.Fatal(mErr)
		}
		for _, obj := range loaded.Manifest.Objects {
			rc, oErr := view.OpenDecompressed(t.Context(), loaded.Manifest, obj)
			if oErr != nil {
				t.Fatal(oErr)
			}
			rows, dErr := jsonl.Decode(rc)
			errs.DiscardClose(rc)
			if dErr != nil {
				t.Fatal(dErr)
			}
			readCount += len(rows)
		}
	}
	if readCount != 5 {
		t.Fatalf("readCount = %d, want 5", readCount)
	}
	if meter.lists.Load() != 1 || meter.expiredList.Load() != 0 || meter.listKeys.Load() != 10 {
		t.Fatalf("selective Lists=%d ExpiredLists=%d ListKeys=%d, want 1, 0, 10",
			meter.lists.Load(), meter.expiredList.Load(), meter.listKeys.Load())
	}
	if meter.gets.Load() != 11 {
		t.Fatalf("selective Gets=%d, want 11 (1 latest + 5 manifests + 5 data objects)", meter.gets.Load())
	}
}

func TestIndexFirst_SelectiveRequestBudgets(t *testing.T) {
	t.Parallel()

	meter := &callBudgetStore{Store: NewMemory()}
	layout := Hive("source", "category", "day", "run_id")
	ds, targetIDs := seedSelectiveBudgetFixture(t, meter, layout)

	view, err := OpenReadOnly(Use(meter)).Records(t.Context(), "quarry", jsonl, WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}

	assertSelectiveTargetRead(t, view, meter)

	meter.reset()
	emptyPart := partitionPath(t, "source=web/category=events/day=2026-11-28/run_id=r-nonexistent")
	emptyItems := collect(t, view, emptyPart, ManifestListOptions{RequireComplete: true})
	if len(emptyItems) != 0 || meter.lists.Load() != 1 || meter.listKeys.Load() != 0 || meter.gets.Load() > 2 {
		t.Fatalf("empty partition items=%d Lists=%d Keys=%d Gets=%d",
			len(emptyItems), meter.lists.Load(), meter.listKeys.Load(), meter.gets.Load())
	}

	meter.reset()
	absent := idAt(time.Now().Add(-24 * time.Hour))
	if _, sErr := view.Snapshot(t.Context(), absent); !errors.Is(sErr, ErrNotFound) {
		t.Fatalf("Snapshot(absent) = %v, want ErrNotFound", sErr)
	}
	if _, aErr := OpenReadOnly(Use(meter)).Records(t.Context(), "quarry", jsonl, WithLayout(layout), WithAnchor(absent)); !errors.Is(aErr, ErrNotFound) {
		t.Fatalf("WithAnchor(absent) = %v, want ErrNotFound", aErr)
	}
	if meter.lists.Load() != 0 {
		t.Fatalf("Snapshot/WithAnchor miss Lists = %d, want 0", meter.lists.Load())
	}

	meter.reset()
	expRep, err := ds.Expire(t.Context(), ExpireRequest{IDs: targetIDs})
	if err != nil || len(expRep.Expired) != 5 {
		t.Fatalf("Expire(IDs) = %+v, %v", expRep, err)
	}
	if meter.lists.Load() != 0 {
		t.Fatalf("Expire(IDs) Lists = %d, want 0", meter.lists.Load())
	}

	meter.reset()
	snaps, err := view.Snapshots(t.Context())
	if err != nil || len(snaps) != 151 {
		t.Fatalf("Snapshots() len=%d err=%v, want 151, nil", len(snaps), err)
	}
	if meter.lists.Load() != 1 || meter.expiredList.Load() != 0 || meter.listKeys.Load() != 151 {
		t.Fatalf("Snapshots() Lists=%d ExpiredLists=%d ListKeys=%d, want 1, 0, and 151 keys",
			meter.lists.Load(), meter.expiredList.Load(), meter.listKeys.Load())
	}
}

func awaitStagedIDPastClock(t *testing.T, stagedKey string) {
	t.Helper()
	const marker = "/staged/"
	if _, after, ok := strings.Cut(stagedKey, marker); ok {
		if id, _, hasSlash := strings.Cut(after, "/"); hasSlash {
			testutil.AwaitClockPast(t, id)
		}
	}
}

func TestIndexFirst_DekkerOrphanSweepAndSubMinuteWriterRace(t *testing.T) {
	t.Parallel()

	t.Run("sweep before stage fences sub-minute writer before CAS", func(t *testing.T) {
		mem := NewMemory()
		base := openOn(t, mem, jsonl, hive("day"))
		sweeper := openOn(t, mem, jsonl, hive("day"))
		first, err := base.Write(t.Context(), R(D{"day": "d1", "n": 1}), nil)
		if err != nil {
			t.Fatal(err)
		}

		faulty := testutil.NewFaultStore(mem)
		paused := false
		faulty.SetBeforePut(func(p string) {
			if !paused && strings.Contains(p, "/staged/") {
				paused = true
				awaitStagedIDPastClock(t, p)
				rep, sErr := sweeper.Sweep(t.Context(), SweepRequest{Grace: time.Nanosecond})
				if sErr != nil || rep.Orphans != 1 {
					t.Errorf("Sweep(Grace=1ns) = %+v, %v; want 1 orphan reclaimed", rep, sErr)
				}
			}
		})

		racer := openOn(t, faulty, jsonl, hive("day"))
		if _, wErr := racer.Write(t.Context(), R(D{"day": "d2", "n": 2}), nil); wErr == nil {
			t.Fatal("expected writer fenced by sub-minute Sweep to abort before CAS")
		}
		latest, lErr := base.Latest(t.Context())
		if lErr != nil || latest.ID != first.ID {
			t.Fatalf("Latest after aborted write = %v, %v; want %s", latest, lErr, first.ID)
		}
		d2 := collect(t, base, partitionPath(t, "day=d2"), ManifestListOptions{RequireComplete: true})
		if len(d2) != 0 {
			t.Fatalf("Manifests(day=d2) = %v, want empty", refsOf(d2))
		}
	})

	t.Run("sweep after stage spares in-flight writer objects within commit lease", func(t *testing.T) {
		mem := NewMemory()
		base := openOn(t, mem, jsonl, hive("day"))
		sweeper := openOn(t, mem, jsonl, hive("day"))
		if _, err := base.Write(t.Context(), R(D{"day": "d1", "n": 1}), nil); err != nil {
			t.Fatal(err)
		}

		faulty := testutil.NewFaultStore(mem)
		swept := false
		faulty.SetAfterPut(func(p string, err error) {
			if err == nil && !swept && strings.Contains(p, "/staged/") {
				swept = true
				awaitStagedIDPastClock(t, p)
				rep, sErr := sweeper.Sweep(t.Context(), SweepRequest{Grace: time.Nanosecond})
				if sErr != nil || rep.Orphans != 0 {
					t.Errorf("Sweep(Grace=1ns) after stage = %+v, %v; want 0 orphans deleted", rep, sErr)
				}
			}
		})

		racer := openOn(t, faulty, jsonl, hive("day"))
		snap, wErr := racer.Write(t.Context(), R(D{"day": "d2", "n": 2}), nil)
		if wErr != nil {
			t.Fatalf("in-flight staged write failed: %v", wErr)
		}
		rows, rErr := base.Read(t.Context(), snap.ID)
		if rErr != nil || len(rows) != 1 || rows[0]["day"] != "d2" {
			t.Fatalf("Read(committed racer) = %v, %v; want intact d2 row", rows, rErr)
		}
	})
}

func appendSyntheticLegacyHiveCommit(
	t *testing.T,
	mem Store,
	prevID SnapshotID,
	offset time.Duration,
	day string,
	n int,
	formatVer string,
	canonical bool,
) SnapshotID {
	t.Helper()
	ctx := t.Context()
	id := idAt(time.Now().Add(offset))
	dataKey := fmt.Sprintf("datasets/events/partitions/day=%s/segments/%s/data/data", day, id)
	payload := fmt.Sprintf(`{"day":%q,"n":%d}`+"\n", day, n)
	if err := mem.Put(ctx, dataKey, strings.NewReader(payload)); err != nil {
		t.Fatal(err)
	}
	keysField := ""
	if formatVer != "1.0.0" {
		keysField = `,"partition_keys":["day"]`
	}
	manifestJSON := fmt.Sprintf(`{"schema_name":"lode-manifest","format_version":%q,"dataset_id":"events","snapshot_id":%q,"parent_snapshot_id":%q,"created_at":"2026-11-29T00:00:00Z","metadata":{},"objects":[{"path":%q,"size_bytes":%d}],"row_count":1,"codec":"jsonl","compressor":"noop","partitioner":"hive"%s}`,
		formatVer, id, prevID, dataKey, len(payload), keysField)
	manifestKey := "datasets/events/segments/" + string(id) + "/manifest.json"
	if !canonical {
		manifestKey = fmt.Sprintf("datasets/events/partitions/day=%s/segments/%s/manifest.json", day, id)
	}
	if err := mem.Put(ctx, manifestKey, strings.NewReader(manifestJSON)); err != nil {
		t.Fatal(err)
	}
	if err := mem.CompareAndSwap(ctx, "datasets/events/latest", string(prevID), string(id)); err != nil {
		t.Fatal(err)
	}
	return id
}

func TestIndexFirst_LegacyRegressionFailsClosed(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	mem := NewMemory()
	ds := openOn(t, mem, jsonl, hive("day"))
	first, err := ds.Write(ctx, R(D{"day": "d1", "n": 1}), nil)
	if err != nil {
		t.Fatal(err)
	}

	openView, err := OpenReadOnly(Use(mem)).Records(ctx, "events", jsonl, WithLayout(Hive("day")))
	if err != nil {
		t.Fatal(err)
	}

	// Simulate an unstopped legacy v0.18.7 writer appending a format 1.2.0
	// snapshot without partition references or partition_index="complete".
	legacyID := appendSyntheticLegacyHiveCommit(t, mem, first.ID, time.Second, "d2", 2, "1.2.0", true)

	var openViewErr error
	for _, mErr := range openView.Manifests(ctx, partitionPath(t, "day=d2"), ManifestListOptions{RequireComplete: true}) {
		if mErr != nil {
			openViewErr = mErr
			break
		}
	}
	if !errors.Is(openViewErr, ErrIndexIncomplete) {
		t.Fatalf("already-open view Manifests(RequireComplete) after legacy regression = %v, want ErrIndexIncomplete", openViewErr)
	}
	complete, cErr := openView.IndexComplete(ctx)
	if cErr != nil || complete {
		t.Fatalf("IndexComplete after legacy regression = %t, %v; want false, nil", complete, cErr)
	}

	freshView, err := OpenReadOnly(Use(mem)).Records(ctx, "events", jsonl, WithLayout(Hive("day")))
	if err != nil {
		t.Fatal(err)
	}
	var freshErr error
	for _, mErr := range freshView.Manifests(ctx, partitionPath(t, "day=d2"), ManifestListOptions{RequireComplete: true}) {
		if mErr != nil {
			freshErr = mErr
			break
		}
	}
	if !errors.Is(freshErr, ErrIndexIncomplete) {
		t.Fatalf("fresh view Manifests(RequireComplete) after legacy regression = %v, want ErrIndexIncomplete", freshErr)
	}

	if _, wErr := ds.Write(ctx, R(D{"day": "d3", "n": 3}), nil); !errors.Is(wErr, ErrSettingsMismatch) {
		t.Fatalf("modern writer appending onto regressed 1.2.0 head = %v, want ErrSettingsMismatch", wErr)
	}

	// Simulate a rogue format 1.0.0 pre-canonical snapshot (partition manifest
	// only) and verify Snapshot(id) falls back instead of failing open via
	// HasCanonicalAll.
	rogue10ID := appendSyntheticLegacyHiveCommit(t, mem, legacyID, 2*time.Second, "d4", 4, "1.0.0", false)
	loadedRogue, sErr := openView.Snapshot(ctx, rogue10ID)
	if sErr != nil || loadedRogue.ID != rogue10ID {
		t.Fatalf("Snapshot(rogue pre-canonical 1.0.0) = %v, %v; want %s", loadedRogue, sErr, rogue10ID)
	}
}
