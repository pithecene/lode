package lode

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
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
		if _, err := tryWrite(t, base, jsonl, R(D{"day": "d1"}), hive("day")); err != nil {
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
		got := collect(t, loser, partitionPath(t, "day=d1"), ManifestListOptions{RequireComplete: true})
		if len(got) != 2 || got[1].Ref.ID != snap.ID {
			t.Fatalf("Manifests(day=d1) = %v, want 2 snapshots ending in %s", refsOf(got), snap.ID)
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
	ctx := t.Context()

	t.Run("recoverable staged pending head is held by Sweep and completed by next writer", func(t *testing.T) {
		store := NewMemory()
		ds := openOn(t, store, jsonl, hive("day"))
		first, err := ds.Write(ctx, R(D{"day": "d1", "n": 1}), nil)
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
		rep, err := sweeper.Sweep(ctx, SweepRequest{Grace: time.Nanosecond})
		if err != nil {
			t.Fatalf("Sweep with staged pending head = %v", err)
		}
		if rep.Orphans != 0 || rep.Objects != 0 {
			t.Fatalf("Sweep reclaimed recoverable pending head objects: %+v", rep)
		}

		next, err := sweeper.Write(ctx, R(D{"day": "d3", "n": 3}), nil)
		if err != nil {
			t.Fatalf("next Write completing pending head = %v", err)
		}
		d2 := collect(t, sweeper, partitionPath(t, "day=d2"), ManifestListOptions{RequireComplete: true})
		if len(d2) != 1 || d2[0].Ref.ID != next.ParentSnapshotID {
			t.Fatalf("Manifests(day=d2) = %v, want completed parent %s", refsOf(d2), next.ParentSnapshotID)
		}
		rows, err := sweeper.Read(ctx, next.ParentSnapshotID)
		if err != nil || len(rows) != 1 || rows[0]["day"] != "d2" {
			t.Fatalf("Read(completed pending parent) = %v, %v", rows, err)
		}
	})

	t.Run("unrecoverable orphan data and reference are fenced with aborted marker and reclaimed", func(t *testing.T) {
		store := NewMemory()
		ds := openOn(t, store, jsonl, hive("day"))
		if _, err := ds.Write(ctx, R(D{"day": "d1"}), nil); err != nil {
			t.Fatal(err)
		}
		orphanID := idAt(time.Now().Add(-time.Hour))
		orphanData := "datasets/events/partitions/day=d9/segments/" + string(orphanID) + "/data/data"
		orphanRef := "datasets/events/partitions/day=d9/segments/" + string(orphanID) + "/reference"
		refBytes, err := partref.EncodeReference("events", string(orphanID), "day=d9")
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Put(ctx, orphanData, strings.NewReader(`{"day":"d9"}`+"\n")); err != nil {
			t.Fatal(err)
		}
		if err := store.Put(ctx, orphanRef, bytes.NewReader(refBytes)); err != nil {
			t.Fatal(err)
		}

		rep, err := ds.Sweep(ctx, SweepRequest{Grace: time.Minute})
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

func TestIndexFirst_SelectiveRequestBudgets(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	mem := NewMemory()
	meter := &callBudgetStore{Store: mem}
	layout := Hive("source", "category", "day", "run_id")
	ds, err := Open(Use(meter)).Records(ctx, "quarry", jsonl, WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}

	// Populate 200 background runs across days + 50 expired runs (tombstones).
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

	// Write 5 committed snapshots for one target run.
	var targetIDs []SnapshotID
	for seq := range 5 {
		snap, wErr := ds.Write(ctx, R(
			D{"source": "web", "category": "events", "day": "2026-11-28", "run_id": "r-target", "seq": seq},
		), nil)
		if wErr != nil {
			t.Fatal(wErr)
		}
		targetIDs = append(targetIDs, snap.ID)
	}
	// Keep head ahead of targetIDs so targetIDs can also be expired later.
	if _, err := ds.Write(ctx, R(
		D{"source": "web", "category": "events", "day": "2026-11-28", "run_id": "r-tail", "seq": 99},
	), nil); err != nil {
		t.Fatal(err)
	}

	view, err := OpenReadOnly(Use(meter)).Records(ctx, "quarry", jsonl, WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}

	// 1. Selective retrieval of the 5-event run: O(k) calls, 0 expired/ List!
	meter.reset()
	targetPart := partitionPath(t, "source=web/category=events/day=2026-11-28/run_id=r-target")
	readCount := 0
	for loaded, mErr := range view.Manifests(ctx, targetPart, ManifestListOptions{Prefetch: 8, RequireComplete: true}) {
		if mErr != nil {
			t.Fatal(mErr)
		}
		for _, obj := range loaded.Manifest.Objects {
			rc, oErr := view.OpenDecompressed(ctx, loaded.Manifest, obj)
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

	// 2. Empty partition on existing dataset: 1 List (0 keys), 0 manifest Gets, 0 items, nil error.
	meter.reset()
	emptyPart := partitionPath(t, "source=web/category=events/day=2026-11-28/run_id=r-nonexistent")
	emptyItems := collect(t, view, emptyPart, ManifestListOptions{RequireComplete: true})
	if len(emptyItems) != 0 || meter.lists.Load() != 1 || meter.listKeys.Load() != 0 || meter.gets.Load() > 2 {
		t.Fatalf("empty partition items=%d Lists=%d Keys=%d Gets=%d",
			len(emptyItems), meter.lists.Load(), meter.listKeys.Load(), meter.gets.Load())
	}

	// 3. Snapshot(absentID) and WithAnchor(absentID): 0 List calls!
	meter.reset()
	absent := idAt(time.Now().Add(-24 * time.Hour))
	if _, sErr := view.Snapshot(ctx, absent); !errors.Is(sErr, ErrNotFound) {
		t.Fatalf("Snapshot(absent) = %v, want ErrNotFound", sErr)
	}
	if _, aErr := OpenReadOnly(Use(meter)).Records(ctx, "quarry", jsonl, WithLayout(layout), WithAnchor(absent)); !errors.Is(aErr, ErrNotFound) {
		t.Fatalf("WithAnchor(absent) = %v, want ErrNotFound", aErr)
	}
	if meter.lists.Load() != 0 {
		t.Fatalf("Snapshot/WithAnchor miss Lists = %d, want 0", meter.lists.Load())
	}

	// 4. Explicit-ID Expire: 0 List calls!
	meter.reset()
	expRep, err := ds.Expire(ctx, ExpireRequest{IDs: targetIDs})
	if err != nil || len(expRep.Expired) != 5 {
		t.Fatalf("Expire(IDs) = %+v, %v", expRep, err)
	}
	if meter.lists.Load() != 0 {
		t.Fatalf("Expire(IDs) Lists = %d, want 0", meter.lists.Load())
	}

	// 5. Snapshots() lists canonical segments/ only (1 List, 151 live keys, 0 expired/ List).
	meter.reset()
	snaps, err := view.Snapshots(ctx)
	if err != nil || len(snaps) != 151 {
		t.Fatalf("Snapshots() len=%d err=%v, want 151, nil", len(snaps), err)
	}
	if meter.lists.Load() != 1 || meter.expiredList.Load() != 0 || meter.listKeys.Load() != 151 {
		t.Fatalf("Snapshots() Lists=%d ExpiredLists=%d ListKeys=%d, want 1, 0, and 151 keys",
			meter.lists.Load(), meter.expiredList.Load(), meter.listKeys.Load())
	}
}
